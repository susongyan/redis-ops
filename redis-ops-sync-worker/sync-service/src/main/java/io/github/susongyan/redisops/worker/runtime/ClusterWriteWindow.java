package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan.PlannedCommand;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.LongFunction;

/**
 * One source's ordered, uncheckpointed replayable writes (ADR-075). Only the source applier touches the
 * deque. The task's shared connections complete individual node groups in their wire order.
 * Each confirmed prefix belongs to one source and may cover multiple reads from its inbox.
 */
final class ClusterWriteWindow implements TargetBatchApplier.ProgressiveBatch {
    @FunctionalInterface
    interface Feed {
        List<PlannedCommand> more(int room, BooleanSupplier stopWaiting);

        /** Already available work only. Never hold a ready cursor waiting for input or pacing. */
        default List<PlannedCommand> poll(int room) {
            return List.of();
        }
    }

    record Submission(RedisEndpoint endpoint, int slot, List<PlannedCommand> commands) {
    }

    @FunctionalInterface
    interface Sender {
        CompletableFuture<Void> submit(RedisEndpoint endpoint, int slot, List<PlannedCommand> commands);

        default List<CompletableFuture<Void>> submitAll(List<Submission> groups) {
            return groups.stream().map(g -> submit(g.endpoint(), g.slot(), g.commands())).toList();
        }

        default void prepare(RedisEndpoint endpoint, int slot) throws IOException {
        }
    }

    private static final class Entry {
        PlannedCommand command;
        long end;
        int span = 1;
        Delivery delivery;
        int groupIndex;

        Entry(PlannedCommand command) {
            this.command = command;
            end = command.sourceEndOffset();
        }
    }

    private record Delivery(RedisEndpoint node, CompletableFuture<Void> result) {
    }

    private final ClusterTargetRouter router;
    private final Sender sender;
    private final PlannedCommand.ReplayFamily family;
    private final IntSupplier pipeline;
    private final LongFunction<TargetCheckpoint> checkpoint;
    private final Feed feed;
    private final Runnable wake;
    private final io.micrometer.core.instrument.Timer cursorTime;
    private final Deque<Entry> entries = new ArrayDeque<>();
    private final Map<RedisEndpoint, Integer> retained = new HashMap<>();
    private int largest;
    private int pending;
    private volatile boolean completed;
    private volatile boolean failed;
    private TargetCheckpoint contiguous;
    private boolean barrier;
    private boolean dispatchNeeded = true;

    ClusterWriteWindow(ClusterTargetRouter router, Sender sender, IntSupplier pipeline,
            LongFunction<TargetCheckpoint> checkpoint, Feed feed, Runnable wake, List<PlannedCommand> first,
            io.micrometer.core.instrument.Timer cursorTime) {
        this.router = router;
        this.sender = sender;
        this.family = first.getFirst().replayFamily();
        if (family == PlannedCommand.ReplayFamily.NONE)
            throw new IllegalArgumentException("write cannot be replayed across source batches");
        this.pipeline = pipeline;
        this.checkpoint = checkpoint;
        this.feed = feed;
        this.wake = wake;
        this.cursorTime = cursorTime;
        append(first);
    }

    boolean drained() {
        return entries.isEmpty();
    }

    TargetCheckpoint firstCheckpoint() {
        return checkpoint.apply(entries.getFirst().end);
    }

    /** Release only after the cursor was written or its lost reply was resolved. */
    int confirmed(TargetCheckpoint written) {
        if (contiguous == null || written.appliedOffset() != contiguous.appliedOffset())
            throw new SyncBlockedException("BLOCKED_RESERVED_NAMESPACE", "unexpected incremental window checkpoint");
        int before = pending;
        while (!entries.isEmpty() && entries.getFirst().end <= written.appliedOffset())
            pending -= entries.removeFirst().span;
        contiguous = null;
        return before - pending;
    }

    private List<Entry> append(List<PlannedCommand> commands) {
        var added = new ArrayList<Entry>(commands.size());
        for (var command : commands) {
            if (command.replayFamily() != family || (!entries.isEmpty()
                    && entries.getLast().end >= command.sourceEndOffset()))
                throw new IllegalArgumentException("expected ordered replayable writes");
            var entry = new Entry(command);
            entries.addLast(entry);
            pending++;
            added.add(entry);
        }
        return added;
    }

    /** Do not release the apply permit while an uncheckpointed suffix is still writing. */
    boolean awaitSubmitted() {
        boolean submitted = false;
        for (var entry : entries) {
            if (entry.delivery != null) {
                submitted = true;
                await(entry.delivery.result());
            }
        }
        return submitted;
    }

    @Override
    public void prepareRetry(LeaseGuard lease) throws IOException {
        var seen = new HashSet<RedisEndpoint>();
        for (var entry : entries) {
            if (entry.delivery != null)
                continue;
            var node = router.targetForSlot(entry.command.slot());
            if (seen.add(node)) {
                lease.assertValid();
                sender.prepare(node, entry.command.slot());
            }
        }
    }

    @Override
    public int pendingCommands() {
        return pending;
    }

    @Override
    public TargetCommandSession.ControlState readControlState(LeaseGuard lease) throws IOException {
        return router.readWindowState(lease);
    }

    @Override
    public void writeCursor(TargetCheckpoint next, LeaseGuard lease) throws IOException {
        long started = System.nanoTime();
        try {
            router.writeWindowCursor(next, lease);
        } finally {
            cursorTime.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
        }
    }

    @Override
    public TargetCheckpoint contiguousCheckpoint() {
        return contiguous;
    }

    @Override
    public void send(TargetFence fence, LeaseGuard lease) throws IOException {
        lease.assertValid();
        if (dispatchNeeded) {
            dispatch(entries);
            dispatchNeeded = false;
        }
        var head = entries.getFirst().delivery.result();
        while (!barrier && !head.isDone() && !failed) {
            if (completed)
                compact();
            int size = pipeline.getAsInt();
            // At most one extra inbox read can queue behind a full target. Its writer
            // can use the very first credit returned by the reader, before group completion.
            if (largest > size)
                break;
            int room = largest == size ? size : size - largest;
            var more = feed.more(room, () -> head.isDone() || failed);
            if (more.isEmpty()) {
                // No look-ahead across a transaction, mixed batch, pause or a pacing wait.
                barrier = !head.isDone() && !failed;
                break;
            }
            var tail = append(more);
            // No new submissions behind a known gap. The unsent tail will be grouped on retry.
            if (!failed)
                dispatch(tail);
        }

        // When prefetch stops, a blocked head must not pin other masters' successful Values.
        // Completion publishes the flag before waking this applier, including while it parks.
        while (!head.isDone() && retained.size() > 1) {
            if (Thread.currentThread().isInterrupted())
                throw new CancellationException("interrupted waiting for target write replies");
            if (completed)
                compact();
            else
                LockSupport.park(this);
        }
        await(head);
        lease.assertValid();
        if (head.isCompletedExceptionally())
            settleFailure();
        compact();
        contiguous = checkpoint.apply(entries.getFirst().end);
        // Freeze the exact prefix before overlapping the metadata round trip with the next
        // send. A lost cursor reply must never cause this tail to be sent a second time.
        if (!barrier && !failed && entries.size() == 1) {
            var next = feed.poll(pipeline.getAsInt());
            if (!next.isEmpty())
                dispatch(append(next));
        }
    }

    /**
     * Only the applier mutates entries. A later success on an unresolved node or slot may
     * need ordered replay after reconnect. Other successes need just their last offset and count.
     */
    private void compact() {
        completed = false;
        retained.clear();
        largest = 0;
        var uncertainSlots = new BitSet();
        Entry run = null;
        for (int left = entries.size(); left > 0; left--) {
            var entry = entries.removeFirst();
            if (entry.command != null) {
                var delivery = entry.delivery;
                if (delivery == null || !delivery.result().isDone() || delivery.result().isCompletedExceptionally()
                        || retained.containsKey(delivery.node()) || uncertainSlots.get(entry.command.slot())) {
                    uncertainSlots.set(entry.command.slot());
                    if (delivery != null)
                        retain(delivery.node(), 1);
                    entries.addLast(entry);
                    run = null;
                    continue;
                }
                entry.command = null;
            }
            if (run != null) {
                run.end = entry.end;
                run.span += entry.span;
            } else {
                run = entry;
                entries.addLast(entry);
            }
        }
    }

    private void retain(RedisEndpoint node, int count) {
        largest = Math.max(largest, retained.merge(node, count, Integer::sum));
    }

    private void dispatch(Collection<Entry> candidates) {
        Thread applier = Thread.currentThread();
        var groups = new LinkedHashMap<RedisEndpoint, List<Entry>>();
        for (var entry : candidates) {
            if (entry.delivery == null)
                groups.computeIfAbsent(router.targetForSlot(entry.command.slot()), ignored -> new ArrayList<>())
                        .add(entry);
        }
        var submissions = groups.entrySet().stream().map(group -> {
            var commands = group.getValue().stream().map(e -> e.command).toList();
            return new Submission(group.getKey(), commands.getFirst().slot(), commands);
        }).toList();
        var results = sender.submitAll(submissions);
        int next = 0;
        for (var group : groups.entrySet()) {
            var reply = results.get(next++);
            var delivery = new Delivery(group.getKey(), reply);
            retain(group.getKey(), group.getValue().size());
            int index = 0;
            for (var entry : group.getValue()) {
                entry.delivery = delivery;
                entry.groupIndex = index++;
            }
            reply.whenComplete((ignored, failure) -> {
                if (failure != null)
                    failed = true;
                completed = true;
                wake.run();
                LockSupport.unpark(applier);
            });
        }
    }

    /**
     * Settle the old generation before refreshing the topology. If a later group for the same
     * node crossed a reconnect, replay it after the failed one to preserve last-write order.
     */
    private void settleFailure() throws IOException {
        Set<RedisEndpoint> replay = new HashSet<>();
        BitSet replaySlots = new BitSet();
        Throwable selected = null;
        int index = 0;
        for (var entry : entries) {
            if (entry.command == null) {
                index += entry.span;
                continue;
            }
            var delivery = entry.delivery;
            if (delivery != null) {
                await(delivery.result());
                if (delivery.result().isCompletedExceptionally()) {
                    Throwable failure = delivery.result().isCancelled()
                            ? new CancellationException("target channel closed")
                            : delivery.result().exceptionNow();
                    if (failure instanceof TargetCommandRejectedException rejected) {
                        failure = rejected.atIndex(index - entry.groupIndex + rejected.index())
                                .onNode(delivery.node().address());
                    }
                    if (selected == null || priority(failure) > priority(selected))
                        selected = failure;
                    replay.add(delivery.node());
                }
                // An anchor reconnect may have refreshed the slot map between these groups.
                if (replay.contains(delivery.node()) || replaySlots.get(entry.command.slot())) {
                    replaySlots.set(entry.command.slot());
                    entry.delivery = null;
                }
            }
            index++;
        }
        failed = false;
        dispatchNeeded = true;
        barrier = true;
        if (selected instanceof TargetCommandRejectedException refused) {
            if (refused.errorClass() == TargetErrorClass.TRANSIENT)
                router.refreshTopology();
            throw refused;
        }
        if (selected instanceof IOException error)
            throw error;
        if (selected instanceof RuntimeException error)
            throw error;
        if (selected instanceof Error error)
            throw error;
        throw new IllegalStateException("target write group failed", selected);
    }

    private static int priority(Throwable error) {
        if (error instanceof TargetCommandRejectedException rejection)
            return rejection.errorClass() == TargetErrorClass.PERMANENT ? 3 : 2;
        return error instanceof IOException || error instanceof RespProtocolException ? 1 : 4;
    }

    private static void await(CompletableFuture<Void> result) {
        try {
            result.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CancellationException("interrupted waiting for target write replies");
        } catch (ExecutionException | CancellationException ignored) {
            // The owner chooses the most important failure after all submitted groups settle.
        }
    }
}
