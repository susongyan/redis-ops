package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan.PlannedCommand;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.LongFunction;

/**
 * One source's ordered, uncheckpointed replayable writes (ADR-075). Only the source applier touches the
 * deque. The task's shared connections complete individual node groups in their wire order.
 * Every WATCH belongs to this source and covers one or more actual reads from its inbox.
 */
final class ClusterWriteWindow implements TargetBatchApplier.ProgressiveBatch {
    @FunctionalInterface
    interface Feed {
        List<PlannedCommand> more(int room, BooleanSupplier stopWaiting);
    }

    @FunctionalInterface
    interface Sender {
        CompletableFuture<Void> submit(RedisEndpoint endpoint, int slot, List<PlannedCommand> commands);

        default void prepare(RedisEndpoint endpoint, int slot) throws IOException {
        }
    }

    private static final class Entry {
        final PlannedCommand command;
        Delivery delivery;
        int groupIndex;

        Entry(PlannedCommand command) {
            this.command = command;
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
        return checkpoint.apply(entries.getFirst().command.sourceEndOffset());
    }

    /** Release only after the cursor was written or its lost reply was resolved. */
    int confirmed(TargetCheckpoint written) {
        if (contiguous == null || written.appliedOffset() != contiguous.appliedOffset())
            throw new SyncBlockedException("BLOCKED_RESERVED_NAMESPACE", "unexpected incremental window checkpoint");
        int before = entries.size();
        while (!entries.isEmpty() && entries.getFirst().command.sourceEndOffset() <= written.appliedOffset())
            entries.removeFirst();
        contiguous = null;
        return before - entries.size();
    }

    private List<Entry> append(List<PlannedCommand> commands) {
        var added = new ArrayList<Entry>(commands.size());
        for (var command : commands) {
            if (command.replayFamily() != family || (!entries.isEmpty()
                    && entries.getLast().command.sourceEndOffset() >= command.sourceEndOffset()))
                throw new IllegalArgumentException("expected ordered replayable writes");
            var entry = new Entry(command);
            entries.addLast(entry);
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
        return entries.size();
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
            int room = pipeline.getAsInt() - entries.size();
            if (room <= 0)
                break;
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

        // The first outstanding reply, not the slowest master, gates the next cursor.
        await(head);
        lease.assertValid();
        if (head.isCompletedExceptionally())
            settleFailure();
        long offset = entries.getFirst().command.sourceEndOffset();
        for (var entry : entries) {
            if (entry.delivery == null || !entry.delivery.result().isDone()
                    || entry.delivery.result().isCompletedExceptionally())
                break;
            offset = entry.command.sourceEndOffset();
        }
        contiguous = checkpoint.apply(offset);
    }

    private void dispatch(Collection<Entry> candidates) {
        var groups = new LinkedHashMap<RedisEndpoint, List<Entry>>();
        for (var entry : candidates) {
            if (entry.delivery == null)
                groups.computeIfAbsent(router.targetForSlot(entry.command.slot()), ignored -> new ArrayList<>())
                        .add(entry);
        }
        for (var group : groups.entrySet()) {
            var commands = group.getValue().stream().map(e -> e.command).toList();
            var reply = sender.submit(group.getKey(), commands.getFirst().slot(), commands);
            var delivery = new Delivery(group.getKey(), reply);
            int index = 0;
            for (var entry : group.getValue()) {
                entry.delivery = delivery;
                entry.groupIndex = index++;
            }
            reply.whenComplete((ignored, failure) -> {
                if (failure != null)
                    failed = true;
                wake.run();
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
