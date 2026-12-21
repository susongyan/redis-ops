package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

/**
 * The handover from a source channel's reader to its applier (ADR-049). The reader never waits for the
 * applier: a command that fits the queue is announced in it, and one that does not is left to the spool
 * alone, which holds every command anyway. A reader blocked on the queue used to back the backlog up into
 * the source's replica buffer, and a source that overflowed dropped the link: a full resync for what is a
 * slow target.
 * <p>
 * Two states. In {@code QUEUED} the applier takes the queue's head, as it did from a blocking queue. The
 * first command that does not fit takes the channel to {@code OVERFLOW}: the queue is dropped in the same
 * critical section, and from then on the applier reads the spool, from the offset it has applied up to the
 * last command that is not in the queue. The reader puts the channel back into {@code QUEUED} once the
 * applier has applied that far; until then everything stays in the spool, a transaction's commands with
 * it.
 * <p>
 * What keeps the stream whole:
 * <ul>
 * <li>Commands are announced only in {@code QUEUED}, by the reader's one hand, and leave the queue only at
 * its head or by the one {@link #overflowLocked()}: the queue is always a contiguous stretch of the stream,
 * and the applier is handed commands in the stream's order whichever side they come from.
 * <li>The spool is read from {@code max(applied, handed)} only, so nothing is handed twice. A read that
 * comes back empty over a range the reader did publish is a hole in the spool: the channel is failed, not
 * left to skip it.
 * <li>{@code received} moves under the lock, behind the announcement, so whether everything received was
 * handed is decided on one consistent view.
 * </ul>
 */
final class IncrementalInbox {
    static final int DEFAULT_CAPACITY = 10_000;
    static final long DEFAULT_BUDGET_BYTES = 32L * 1024 * 1024;
    /** Segment bytes handed out by one read of the spool, as in the replay after a full sync. */
    static final long REPLAY_BATCH_BYTES = 1024 * 1024;

    enum State {
        QUEUED, OVERFLOW
    }

    private final EncryptedSpool spool;
    private final AtomicLong received;
    private final LongSupplier applied;
    private final int capacity;
    private final long budgetBytes;
    private final long replayBatchBytes;
    private final LongSupplier nanoTime;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    /** Announcements of commands the applier has not taken: a contiguous stretch of the stream. */
    private final ArrayDeque<ReplicationCommand> queue = new ArrayDeque<>();
    /** Guarded by {@link #lock}. */
    private State state = State.QUEUED;
    private long reservedBytes;
    /**
     * End offset of the last command that is not in the queue: dropped from it, or published behind it.
     * Guarded by {@link #lock}.
     */
    private long spoolTail = -1;
    /** End offset of the last command handed to the applier. Guarded by {@link #lock}. */
    private long handedThrough = -1;
    /** End offset of the last command read past from the spool. Guarded by {@link #lock}. */
    private long replayedThrough = -1;
    private volatile int overflowEnters;
    private volatile int resumes;
    /** Whether the stream, as far as published, stands inside a MULTI. */
    private volatile boolean insideTransaction;
    /** The applier's place in the spool; moved by the applier only, without the lock. */
    private final EncryptedSpool.ReplayCursor cursor = new EncryptedSpool.ReplayCursor();
    private final TransitionReporter reporter;

    IncrementalInbox(EncryptedSpool spool, AtomicLong received, LongSupplier applied, LongConsumer overflowed,
            LongConsumer resumed, Consumer<String> events) {
        this(spool, received, applied, REPLAY_BATCH_BYTES, overflowed, resumed, events);
    }

    IncrementalInbox(EncryptedSpool spool, AtomicLong received, LongSupplier applied, long replayBatchBytes,
            LongConsumer overflowed, LongConsumer resumed, Consumer<String> events) {
        this(spool, received, applied, DEFAULT_CAPACITY, DEFAULT_BUDGET_BYTES, replayBatchBytes,
                System::nanoTime, overflowed, resumed, events);
    }

    IncrementalInbox(EncryptedSpool spool, AtomicLong received, LongSupplier applied, int capacity,
            long budgetBytes, long replayBatchBytes, LongSupplier nanoTime, LongConsumer overflowed,
            LongConsumer resumed, Consumer<String> events) {
        if (capacity < 1 || budgetBytes < 1 || replayBatchBytes < 1)
            throw new IllegalArgumentException("invalid incremental inbox limits");
        this.spool = spool;
        this.received = received;
        this.applied = applied;
        this.capacity = capacity;
        this.budgetBytes = budgetBytes;
        this.replayBatchBytes = replayBatchBytes;
        this.nanoTime = nanoTime;
        this.reporter = new TransitionReporter(this, overflowed, resumed, events, nanoTime);
    }

    /**
     * The reader's side. Puts the command on disk, then announces it where it fits: in the queue, or
     * nowhere, since the applier in {@code OVERFLOW} reads the spool on its own. Never waits for the
     * applier.
     */
    void publish(ReplicationCommand command) throws IOException {
        // Before the lock: a failed append leaves nothing to take back, and the applier's turns with the
        // lock stay short. Every published command is on disk by the time spoolTail or the queue names it.
        spool.append(command);
        lock.lock();
        try {
            if (state == State.OVERFLOW && applied.getAsLong() >= spoolTail) {
                // Everything the spool held for the applier is applied: the queue can carry again.
                state = State.QUEUED;
                resumes++;
            }
            long permits = permits(command);
            if (state == State.QUEUED && queue.size() < capacity && reservedBytes + permits <= budgetBytes) {
                reservedBytes += permits;
                queue.addLast(command);
            } else {
                if (state == State.QUEUED)
                    overflowLocked();
                spoolTail = command.endOffset();
            }
            trackTransaction(command);
            received.set(command.endOffset());
            changed.signal();
        } finally {
            lock.unlock();
        }
    }

    /** The queue is given up in one critical section, so its commands are handed by the spool alone after it. */
    private void overflowLocked() {
        state = State.OVERFLOW;
        overflowEnters++;
        ReplicationCommand command;
        while ((command = queue.pollFirst()) != null) {
            reservedBytes -= permits(command);
            spoolTail = command.endOffset();
        }
        changed.signal();
    }

    private void trackTransaction(ReplicationCommand command) {
        // The reader's finishing check reads this: in OVERFLOW the queue is empty while a MULTI and its
        // commands may still lie in the spool, not yet seen by the applier's assembler.
        switch (command.name()) {
            case "MULTI" -> insideTransaction = true;
            case "EXEC", "DISCARD" -> insideTransaction = false;
            default -> {
            }
        }
    }

    /**
     * What a command takes of the budget, on the queue and off it: its encoded bytes, and a command
     * larger than the whole budget all of it, so it passes alone once the queue is empty - the rule of
     * the byte budget this inbox replaces.
     */
    private long permits(ReplicationCommand command) {
        return Math.min(command.encodedBytes(), budgetBytes);
    }

    /**
     * The applier's side: the next commands of the stream in order, at most {@code maxCommands}. An empty
     * list when {@code timeoutNanos} passed without anything to hand out.
     *
     * @throws SyncBlockedException
     *             the spool lacks a command the reader published: what lies in that hole cannot be applied
     *             after what follows it
     */
    List<ReplicationCommand> next(int maxCommands, long timeoutNanos) throws InterruptedException, IOException {
        if (maxCommands < 1)
            throw new IllegalArgumentException("an incremental batch has at least one command");
        long deadline = nanoTime.getAsLong() + timeoutNanos;
        lock.lockInterruptibly();
        try {
            while (true) {
                if (state == State.OVERFLOW) {
                    if (spoolTail > replayedThrough) {
                        long after = Math.max(applied.getAsLong(), handedThrough);
                        long through = spoolTail;
                        // Read without the lock: the reader goes on publishing meanwhile.
                        lock.unlock();
                        List<ReplicationCommand> batch;
                        try {
                            batch = replay(after, through, maxCommands);
                        } finally {
                            lock.lock();
                        }
                        if (!batch.isEmpty()) {
                            handedThrough = batch.get(batch.size() - 1).endOffset();
                            return batch;
                        }
                        replayedThrough = through;
                        if (after < through)
                            throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC",
                                    "the sync spool is missing the commands between offsets " + after + " and "
                                            + through);
                        // Nothing new behind the cursor. The reader may have published while the lock was
                        // off, its signal finding nobody waiting yet: look again before waiting.
                        continue;
                    }
                } else if (!queue.isEmpty()) {
                    return takeLocked(maxCommands);
                }
                long remaining = deadline - nanoTime.getAsLong();
                if (remaining <= 0)
                    return List.of();
                changed.awaitNanos(remaining);
            }
        } finally {
            lock.unlock();
        }
    }

    private List<ReplicationCommand> takeLocked(int maxCommands) {
        List<ReplicationCommand> batch = new ArrayList<>(Math.min(maxCommands, queue.size()));
        long batchBytes = 0;
        while (batch.size() < maxCommands && !queue.isEmpty()) {
            ReplicationCommand next = queue.peekFirst();
            long nextBytes = next.encodedBytes();
            if (!batch.isEmpty() && batchBytes + nextBytes > replayBatchBytes)
                break;
            queue.pollFirst();
            reservedBytes -= permits(next);
            batch.add(next);
            batchBytes += nextBytes;
        }
        handedThrough = batch.get(batch.size() - 1).endOffset();
        return batch;
    }

    private List<ReplicationCommand> replay(long after, long through, int maxCommands) throws IOException {
        List<ReplicationCommand> batch = new ArrayList<>(Math.min(maxCommands, 1024));
        spool.replayCommands(cursor, after, through, maxCommands, replayBatchBytes, batch::add);
        return batch;
    }

    /** No command is waiting in the queue. In {@code OVERFLOW} that is so by construction, backlog or not. */
    boolean isEmpty() {
        lock.lock();
        try {
            return queue.isEmpty();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Everything received was handed out, and nothing waits in the queue. The applier's finishing check
     * goes by this, not by {@link #isEmpty()}: what only the spool holds has to be read before the stream
     * may be declared at its end.
     */
    boolean drained() {
        lock.lock();
        try {
            return queue.isEmpty() && Math.max(handedThrough, applied.getAsLong()) >= received.get();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Replication bytes received and not applied yet: the offset gap, which counts bytes of the stream
     * and not commands.
     */
    long gap() {
        return Math.max(0, received.get() - applied.getAsLong());
    }

    State state() {
        lock.lock();
        try {
            return state;
        } finally {
            lock.unlock();
        }
    }

    /** Whether the stream, as far as published, stands inside a MULTI. */
    boolean insideTransaction() {
        return insideTransaction;
    }

    int overflowEnters() {
        return overflowEnters;
    }

    int resumes() {
        return resumes;
    }

    /**
     * Counts and reports the transitions since the last call. Called by the applier's thread only: an
     * event is a database write, and the reader must not make any.
     */
    void reportTransitions() {
        reporter.report();
    }

    /**
     * Each transition is counted once, and told of in a task event at most once a minute per kind: a
     * source whose rate hovers around the applier's overflows every few seconds.
     */
    private static final class TransitionReporter {
        private static final long EVENT_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);

        private final IncrementalInbox inbox;
        private final LongConsumer overflowed;
        private final LongConsumer resumed;
        private final Consumer<String> events;
        private final LongSupplier nanoTime;
        private int reportedOverflows;
        private int reportedResumes;
        private long lastOverflowEventNanos;
        private long lastResumeEventNanos;

        private TransitionReporter(IncrementalInbox inbox, LongConsumer overflowed, LongConsumer resumed,
                Consumer<String> events, LongSupplier nanoTime) {
            this.inbox = inbox;
            this.overflowed = overflowed;
            this.resumed = resumed;
            this.events = events;
            this.nanoTime = nanoTime;
            // No event is written yet: the first transition writes one whenever it comes.
            lastOverflowEventNanos = nanoTime.getAsLong() - EVENT_INTERVAL_NANOS;
            lastResumeEventNanos = lastOverflowEventNanos;
        }

        private void report() {
            int overflows = inbox.overflowEnters;
            int total = inbox.resumes;
            int newOverflows = overflows - reportedOverflows;
            int newResumes = total - reportedResumes;
            if (newOverflows <= 0 && newResumes <= 0)
                return;
            reportedOverflows = overflows;
            reportedResumes = total;
            if (newOverflows > 0) {
                overflowed.accept(newOverflows);
                if (due(lastOverflowEventNanos)) {
                    lastOverflowEventNanos = nanoTime.getAsLong();
                    events.accept("INCREMENTAL_OVERFLOW gapBytes=" + inbox.gap());
                }
            }
            if (newResumes > 0) {
                resumed.accept(newResumes);
                if (due(lastResumeEventNanos)) {
                    lastResumeEventNanos = nanoTime.getAsLong();
                    events.accept("INCREMENTAL_RESUMED gapBytes=" + inbox.gap());
                }
            }
        }

        private boolean due(long lastEventNanos) {
            return nanoTime.getAsLong() - lastEventNanos >= EVENT_INTERVAL_NANOS;
        }
    }
}
