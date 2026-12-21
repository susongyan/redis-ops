package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RelativeExpiryRewriter;
import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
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
 * <p>
 * The reader also notes, under the same lock, when the stream stood at an offset: the receive-time index
 * (ADR-053), a small ring of samples by end offset that the applier looks a command's time up in, from the
 * queue and from the spool alike. That is what turns relative TTLs into absolute ones. A command that
 * carries a relative TTL is noted exactly; any other is noted at most four times a second, which is what
 * bounds how late a decimated sample can be. Only what the applier has not written is kept, so that the
 * ring holds the unapplied stretch of the stream: nearly nothing when caught up. The index is written to
 * a sidecar of the spool's directory every few seconds and at {@link #close()}, and read back by the next
 * process over the directory, so that a replay after a restart keeps its absolute TTLs.
 */
final class IncrementalInbox {
    static final int DEFAULT_CAPACITY = 10_000;
    static final long DEFAULT_BUDGET_BYTES = 32L * 1024 * 1024;
    /** Segment bytes handed out by one read of the spool, as in the replay after a full sync. */
    static final long REPLAY_BATCH_BYTES = 1024 * 1024;
    /**
     * Receive-time samples kept (ADR-053): 32,768 of them, half a MiB per channel. A full ring is
     * decimated, the newer of every pair kept, so it always holds the newest stretch of the stream.
     */
    static final int CLOCK_SAMPLES = 32_768;
    /**
     * How long a stream may go between two notes of a command that carries no relative TTL (ADR-053):
     * those are noted at most four times a second, which bounds how late a decimated note can be,
     * whatever the stream.
     */
    static final long CLOCK_TICK_NANOS = TimeUnit.MILLISECONDS.toNanos(250);
    /** The index goes to its sidecar at most this often while the reader goes on (ADR-053). */
    static final long SNAPSHOT_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(5);
    /** The sidecar the index is kept in across a restart, in the spool's epoch directory. */
    static final String RECEIVE_TIMES_FILE = EncryptedSpool.SIDECAR_PREFIX + "bin";
    private static final long FAILURE_REPORT_NANOS = TimeUnit.MINUTES.toNanos(1);
    private static final Logger log = LoggerFactory.getLogger(IncrementalInbox.class);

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
    private final LongSupplier epochMillis;
    private final BooleanSupplier clocked;
    private final LongSupplier sourceMinusLocal;
    private final LongConsumer journalFailed;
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
    /**
     * When the stream stood at an end offset (ADR-053): a ring of at most {@link #CLOCK_SAMPLES}
     * pairs, the oldest at {@code clockHead}, rising in offset. Guarded by {@link #lock}.
     */
    private final long[] sampleOffsets = new long[CLOCK_SAMPLES];
    private final long[] sampleMillis = new long[CLOCK_SAMPLES];
    private int clockHead;
    private int clockCount;
    private long lastSampleNanos;
    /** Whether notes were taken since the index was last written, or read, as a whole. Guarded by {@link #lock}. */
    private boolean notesUnwritten;
    private volatile long lastSnapshotNanos;
    private volatile long lastFailureReportNanos;
    /** Set by {@link #close()}; the reader then notes nothing more and writes no more. */
    private volatile boolean closed;
    /**
     * Commands handed to the applier so far, from the queue and from the spool alike: the ops of the
     * rates the reporter tells of. The applier's thread only, moved without the lock, like the cursor.
     */
    private long handedOps;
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

    /**
     * With the receive-time index on (ADR-053). {@code clocked} says whether to note at all, read at
     * every publish; {@code sourceMinusLocal} is the source's clock minus the local one, or
     * {@link SourceOffsetWatermark#NO_READING} until the reader has read it; {@code journalFailed}
     * counts a sidecar that could not be written or trusted.
     */
    IncrementalInbox(EncryptedSpool spool, AtomicLong received, LongSupplier applied, long replayBatchBytes,
            BooleanSupplier clocked, LongSupplier sourceMinusLocal, LongConsumer overflowed,
            LongConsumer resumed, Consumer<String> events, LongConsumer journalFailed) {
        this(spool, received, applied, DEFAULT_CAPACITY, DEFAULT_BUDGET_BYTES, replayBatchBytes,
                System::nanoTime, System::currentTimeMillis, overflowed, resumed, events, clocked,
                sourceMinusLocal, journalFailed);
    }

    IncrementalInbox(EncryptedSpool spool, AtomicLong received, LongSupplier applied, int capacity,
            long budgetBytes, long replayBatchBytes, LongSupplier nanoTime, LongConsumer overflowed,
            LongConsumer resumed, Consumer<String> events) {
        this(spool, received, applied, capacity, budgetBytes, replayBatchBytes, nanoTime,
                System::currentTimeMillis, overflowed, resumed, events);
    }

    IncrementalInbox(EncryptedSpool spool, AtomicLong received, LongSupplier applied, int capacity,
            long budgetBytes, long replayBatchBytes, LongSupplier nanoTime, LongSupplier epochMillis,
            LongConsumer overflowed, LongConsumer resumed, Consumer<String> events) {
        this(spool, received, applied, capacity, budgetBytes, replayBatchBytes, nanoTime, epochMillis,
                overflowed, resumed, events, () -> true, () -> SourceOffsetWatermark.NO_READING,
                count -> {
                });
    }

    IncrementalInbox(EncryptedSpool spool, AtomicLong received, LongSupplier applied, int capacity,
            long budgetBytes, long replayBatchBytes, LongSupplier nanoTime, LongSupplier epochMillis,
            LongConsumer overflowed, LongConsumer resumed, Consumer<String> events, BooleanSupplier clocked,
            LongSupplier sourceMinusLocal, LongConsumer journalFailed) {
        if (capacity < 1 || budgetBytes < 1 || replayBatchBytes < 1)
            throw new IllegalArgumentException("invalid incremental inbox limits");
        this.spool = spool;
        this.received = received;
        this.applied = applied;
        this.capacity = capacity;
        this.budgetBytes = budgetBytes;
        this.replayBatchBytes = replayBatchBytes;
        this.nanoTime = nanoTime;
        this.epochMillis = epochMillis;
        this.clocked = clocked;
        this.sourceMinusLocal = sourceMinusLocal;
        this.journalFailed = journalFailed;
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
        // The index's predicate reads the command's own arrays and allocates nothing (ADR-053); whether
        // to note at all is read here, as the switch may be turned while the task runs.
        boolean noting = clocked.getAsBoolean();
        boolean exact = noting && RelativeExpiryRewriter.carriesRelativeTtl(command);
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
            if (noting && !closed)
                sampleLocked(command, exact);
            changed.signal();
        } finally {
            lock.unlock();
        }
        if (noting)
            snapshotIfDue();
    }

    /**
     * Notes the source's clock as the stream stood at {@code command}'s end offset (ADR-053). A
     * command that carries a relative TTL, {@code exact}, is noted always; any other is noted when the
     * last note is {@link #CLOCK_TICK_NANOS} old or more. The stream coming back from an earlier
     * offset clears the ring: nothing of the old stream is looked up. Reader's thread, under the lock,
     * after the command counts as received, so a note is never taken before the command it names was
     * whole.
     */
    private void sampleLocked(ReplicationCommand command, boolean exact) {
        long endOffset = command.endOffset();
        long now = nanoTime.getAsLong();
        if (clockCount > 0) {
            int newest = (clockHead + clockCount - 1) % CLOCK_SAMPLES;
            if (endOffset < sampleOffsets[newest]) {
                // Another source, from further back: nothing of the old stream is looked up.
                clockHead = 0;
                clockCount = 0;
            } else if (endOffset == sampleOffsets[newest]) {
                return;
            } else if (!exact && now - lastSampleNanos < CLOCK_TICK_NANOS) {
                return;
            }
        }
        lastSampleNanos = now;
        // Only what the applier has not written is looked up: the notes behind it go first.
        trimLocked(applied.getAsLong());
        if (clockCount == CLOCK_SAMPLES)
            decimateLocked();
        int index = (clockHead + clockCount) % CLOCK_SAMPLES;
        sampleOffsets[index] = endOffset;
        sampleMillis[index] = noteLocked();
        clockCount++;
        notesUnwritten = true;
    }

    /** Drops the notes up to and including {@code appliedThrough}: no command there is looked up again. */
    private void trimLocked(long appliedThrough) {
        while (clockCount > 0 && sampleOffsets[clockHead] <= appliedThrough) {
            clockHead = (clockHead + 1) % CLOCK_SAMPLES;
            clockCount--;
        }
    }

    /**
     * The ring is full: every other note goes, the newer of each pair stays. Each note kept now stands
     * for twice the stream it did, so the index stays a late bound, one decimation coarser.
     */
    private void decimateLocked() {
        int kept = CLOCK_SAMPLES / 2;
        for (int i = 0; i < kept; i++) {
            int from = (clockHead + 2 * i + 1) % CLOCK_SAMPLES;
            int to = (clockHead + i) % CLOCK_SAMPLES;
            sampleOffsets[to] = sampleOffsets[from];
            sampleMillis[to] = sampleMillis[from];
        }
        clockCount = kept;
    }

    /**
     * What is noted of the source's clock: its time now when the reader's last reading of it is at
     * hand, which is good for as long as either clock is; else the local time, negated less two, to be
     * dated by whichever reading is at hand when it is looked up. {@code -1} is never a noted time.
     */
    private long noteLocked() {
        long local = epochMillis.getAsLong();
        long reading = sourceMinusLocal.getAsLong();
        return reading == SourceOffsetWatermark.NO_READING ? -(local + 2) : local + reading;
    }

    /**
     * The source's wall clock when the command ending at {@code endOffset} was received, in
     * milliseconds since the epoch (ADR-053); {@code -1} when nothing is known of it. A late bound:
     * the note of the first sample taken at or after the command, and the source's clock now for a
     * command newer than every note. Older than the oldest note kept there is nothing — a replay
     * from before this process received anything, unless the process before left its index.
     */
    long sourceTimeMillis(long endOffset) {
        lock.lock();
        try {
            if (clockCount == 0)
                return -1;
            int newest = (clockHead + clockCount - 1) % CLOCK_SAMPLES;
            if (endOffset > sampleOffsets[newest])
                return sourceNowLocked();
            if (endOffset < sampleOffsets[clockHead])
                return -1;
            // The first note at or after the command.
            int low = 0;
            int high = clockCount - 1;
            while (low < high) {
                int middle = (low + high) >>> 1;
                if (sampleOffsets[(clockHead + middle) % CLOCK_SAMPLES] >= endOffset)
                    high = middle;
                else
                    low = middle + 1;
            }
            long noted = sampleMillis[(clockHead + low) % CLOCK_SAMPLES];
            if (noted >= 0)
                return noted;
            long reading = sourceMinusLocal.getAsLong();
            return reading == SourceOffsetWatermark.NO_READING ? -1 : -(noted + 2) + reading;
        } finally {
            lock.unlock();
        }
    }

    /** The source's clock now; {@code -1} before its difference to the local one was read. */
    private long sourceNowLocked() {
        long reading = sourceMinusLocal.getAsLong();
        return reading == SourceOffsetWatermark.NO_READING ? -1 : epochMillis.getAsLong() + reading;
    }

    /**
     * Writes the index to its sidecar when {@link #SNAPSHOT_INTERVAL_NANOS} passed since the last
     * write and notes were taken since. Reader's thread, after the lock: half a MiB at most, left to
     * the page cache — the last seconds before a crash are cut from the spool as well. A failure costs
     * the index of a restart, nothing else.
     */
    private void snapshotIfDue() {
        if (closed)
            return;
        long now = nanoTime.getAsLong();
        if (now - lastSnapshotNanos < SNAPSHOT_INTERVAL_NANOS)
            return;
        byte[] snapshot;
        lock.lock();
        try {
            if (closed || !notesUnwritten || now - lastSnapshotNanos < SNAPSHOT_INTERVAL_NANOS)
                return;
            snapshot = ReceiveTimeJournal.encode(sampleOffsets, sampleMillis, clockHead, clockCount);
            notesUnwritten = false;
            lastSnapshotNanos = now;
        } finally {
            lock.unlock();
        }
        write(snapshot, false);
    }

    /**
     * The last write of the index, pinned: what the reader noted up to the end survives the restart.
     * Idempotent, from any thread, never throws; a publish after it notes nothing and writes nothing.
     * Called before the spool is closed, which zeroes the key the sidecar is sealed with.
     */
    void close() {
        byte[] snapshot = null;
        lock.lock();
        try {
            if (closed)
                return;
            closed = true;
            if (notesUnwritten) {
                snapshot = ReceiveTimeJournal.encode(sampleOffsets, sampleMillis, clockHead, clockCount);
                notesUnwritten = false;
            }
        } finally {
            lock.unlock();
        }
        if (snapshot != null)
            write(snapshot, true);
    }

    /**
     * What the process before left in the sidecar, as far as the spool holds durably: beyond that the
     * source sends the stream again, and a note ahead of what it resends would clear the ring.
     * Whatever cannot be trusted there is had as nothing.
     */
    void load() {
        if (spool.directory() == null)
            return;
        byte[] plain;
        try {
            plain = spool.readSidecar(RECEIVE_TIMES_FILE);
        } catch (IOException | RuntimeException failure) {
            journalUnusable(failure);
            return;
        }
        if (plain == null)
            return;
        long[] entries = ReceiveTimeJournal.decode(plain, CLOCK_SAMPLES);
        if (entries == null) {
            journalUnusable(new IOException(RECEIVE_TIMES_FILE + " is not a receive-time index"));
            return;
        }
        long durableEnd = spool.durableEndOffset();
        lock.lock();
        try {
            clockHead = 0;
            clockCount = 0;
            for (int i = 0; i < entries.length; i += 2) {
                if (durableEnd >= 0 && entries[i] > durableEnd)
                    break;
                sampleOffsets[clockCount] = entries[i];
                sampleMillis[clockCount] = entries[i + 1];
                clockCount++;
            }
            notesUnwritten = false;
        } finally {
            lock.unlock();
        }
    }

    private void write(byte[] snapshot, boolean durable) {
        try {
            spool.writeSidecar(RECEIVE_TIMES_FILE, snapshot, durable);
        } catch (IOException | RuntimeException failure) {
            journalUnusable(failure);
        }
    }

    /** Counted always, told of at most once a minute: never the task's failure. */
    private void journalUnusable(Throwable failure) {
        journalFailed.accept(1);
        long now = nanoTime.getAsLong();
        if (now - lastFailureReportNanos >= FAILURE_REPORT_NANOS) {
            lastFailureReportNanos = now;
            log.warn("The receive-time index of the sync spool {} is not kept: {}", spool.directory(),
                    failure.toString());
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
                            handedOps += batch.size();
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
        handedOps += batch.size();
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
     *
     * @param rateLimitOps
     *            the task's ops/s limit as it stands; nothing is limited when it is not positive
     * @param bandwidthLimitBytesPerSecond
     *            the task's bytes/s limit as it stands; nothing is limited when it is not positive
     */
    void reportTransitions(long rateLimitOps, long bandwidthLimitBytesPerSecond) {
        reporter.report(rateLimitOps, bandwidthLimitBytesPerSecond);
    }

    /**
     * Each transition is counted once, and told of in a task event at most once a minute per kind: a
     * source whose rate hovers around the applier's overflows every few seconds. The event names the
     * task's limits and the channel's rates over the last second, bytes in MiB: the limits pace the
     * whole task (ADR-049), so an applier held at one of them is told from a target slow on its own
     * by the numbers, without the metric series at hand.
     */
    private static final class TransitionReporter {
        private static final long EVENT_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);
        private static final long RATE_WINDOW_NANOS = TimeUnit.SECONDS.toNanos(1);
        private static final long SAMPLE_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(200);
        private static final long NANOS_PER_SECOND = TimeUnit.SECONDS.toNanos(1);
        private static final double MIB = 1024d * 1024;

        private final IncrementalInbox inbox;
        private final LongConsumer overflowed;
        private final LongConsumer resumed;
        private final Consumer<String> events;
        private final LongSupplier nanoTime;
        private int reportedOverflows;
        private int reportedResumes;
        private long lastOverflowEventNanos;
        private long lastResumeEventNanos;
        /** Progress as sampled on the way: {nanoTime, received bytes, applied bytes, handed commands}. */
        private final ArrayDeque<long[]> samples = new ArrayDeque<>();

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

        private void report(long rateLimitOps, long bandwidthLimitBytesPerSecond) {
            long now = nanoTime.getAsLong();
            sample(now);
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
                if (due(lastOverflowEventNanos, now)) {
                    lastOverflowEventNanos = now;
                    events.accept("INCREMENTAL_OVERFLOW " + detail(now, rateLimitOps, bandwidthLimitBytesPerSecond));
                }
            }
            if (newResumes > 0) {
                resumed.accept(newResumes);
                if (due(lastResumeEventNanos, now)) {
                    lastResumeEventNanos = now;
                    events.accept("INCREMENTAL_RESUMED " + detail(now, rateLimitOps, bandwidthLimitBytesPerSecond));
                }
            }
        }

        /**
         * At most one sample per {@link #SAMPLE_INTERVAL_NANOS}: the applier comes round with every
         * batch.
         */
        private void sample(long now) {
            long[] newest = samples.peekLast();
            if (newest != null && now - newest[0] < SAMPLE_INTERVAL_NANOS)
                return;
            long[] sample = {now, inbox.received.get(), inbox.applied.getAsLong(), inbox.handedOps};
            samples.addLast(sample);
            // Two windows back at most: one to measure a window against, and one to spare.
            while (samples.size() > 2 && now - samples.peekFirst()[0] > 2 * RATE_WINDOW_NANOS)
                samples.pollFirst();
        }

        private String detail(long now, long rateLimitOps, long bandwidthLimitBytesPerSecond) {
            // Measured to the newest sample, from the oldest one inside the window before it; from the
            // one before that, should the applier have stood still for longer than the window.
            long[] newest = samples.peekLast();
            long[] base = newest;
            for (long[] sample : samples) {
                if (sample == newest)
                    break;
                base = sample;
                if (now - sample[0] <= RATE_WINDOW_NANOS)
                    break;
            }
            long elapsed = Math.max(1, newest[0] - base[0]);
            double perSecond = (double) NANOS_PER_SECOND / elapsed;
            // Bytes in MiB to one decimal, the unit the limits and the gaps are read in; ops as they are.
            return "gapMiB=" + mib(inbox.gap()) + " rateLimitOps=" + rateLimitOps
                    + " bandwidthLimitMiBPerSecond=" + mib(bandwidthLimitBytesPerSecond)
                    + " sourceMiBPerSecond=" + mib((newest[1] - base[1]) * perSecond)
                    + " targetOpsPerSecond=" + (newest[3] - base[3]) * NANOS_PER_SECOND / elapsed
                    + " targetMiBPerSecond=" + mib((newest[2] - base[2]) * perSecond);
        }

        private static String mib(double bytes) {
            return String.format(Locale.ROOT, "%.1f", bytes / MIB);
        }

        private boolean due(long lastEventNanos, long now) {
            return now - lastEventNanos >= EVENT_INTERVAL_NANOS;
        }
    }
}
