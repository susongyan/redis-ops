package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RelativeExpiryRewriter;
import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

/**
 * The handover from a source channel's reader to its applier (ADR-054). The reader never waits for the
 * applier: it puts every command on disk and moves {@code received} to where the stream stands, and the
 * applier reads its batches from the spool, from the offset it has applied up to there. One path,
 * whether the applier is behind by a command or by an hour's backlog.
 * <p>
 * What keeps the stream whole:
 * <ul>
 * <li>Every published command is on disk before it counts as received, and {@code received} moves under
 * the lock: wherever it stands, the spool holds the stream up to it.
 * <li>The spool is read from {@code max(applied, handed)} only, so nothing is handed twice: not while
 * the applier holds a unit it has not committed, not behind a reader that ran ahead. A read that comes
 * back empty over a range the reader did publish is a hole in the spool: the channel is failed, not
 * left to skip it.
 * <li>Whether anything is to hand is decided under the lock the reader signals under, so a command
 * published while the applier's lock was off for a read is handed on its next turn, without a wait.
 * </ul>
 * <p>
 * The reader also notes, under the same lock, when the stream stood at an offset: the receive-time index
 * (ADR-053), a small ring of samples by end offset that the applier looks a command's time up in. That
 * is what turns relative TTLs into absolute ones. A command that carries a relative TTL is noted
 * exactly; any other is noted at most four times a second, which is what bounds how late a decimated
 * sample can be. Only what the applier has not written is kept, so that the ring holds the unapplied
 * stretch of the stream: nearly nothing when caught up. The index is written to a sidecar of the
 * spool's directory every few seconds and at {@link #close()}, and read back by the next process over
 * the directory, so that a replay after a restart keeps its absolute TTLs.
 */
final class IncrementalInbox {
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

    private final EncryptedSpool spool;
    private final AtomicLong received;
    private final LongSupplier applied;
    private final long replayBatchBytes;
    private final LongSupplier nanoTime;
    private final LongSupplier epochMillis;
    private final BooleanSupplier clocked;
    private final LongSupplier sourceMinusLocal;
    private final LongConsumer journalFailed;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    /** End offset of the last command handed to the applier. Guarded by {@link #lock}. */
    private long handedThrough = -1;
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
    /** Whether the stream, as far as published, stands inside a MULTI. */
    private volatile boolean insideTransaction;
    /** The applier's place in the spool; moved by the applier only, without the lock. */
    private final EncryptedSpool.ReplayCursor cursor = new EncryptedSpool.ReplayCursor();

    /** With the receive-time index off: a command's time is never known, and relative TTLs stay relative. */
    IncrementalInbox(EncryptedSpool spool, AtomicLong received, LongSupplier applied) {
        this(spool, received, applied, REPLAY_BATCH_BYTES, () -> false, () -> SourceOffsetWatermark.NO_READING,
                count -> {
                }, System::nanoTime, System::currentTimeMillis);
    }

    /** With the receive-time index off; {@code replayBatchBytes} bounds one read of the spool. */
    IncrementalInbox(EncryptedSpool spool, AtomicLong received, LongSupplier applied, long replayBatchBytes) {
        this(spool, received, applied, replayBatchBytes, () -> false, () -> SourceOffsetWatermark.NO_READING,
                count -> {
                }, System::nanoTime, System::currentTimeMillis);
    }

    /**
     * With the receive-time index on (ADR-053). {@code clocked} says whether to note at all, read at
     * every publish; {@code sourceMinusLocal} is the source's clock minus the local one, or
     * {@link SourceOffsetWatermark#NO_READING} until the reader has read it; {@code journalFailed}
     * counts a sidecar that could not be written or trusted.
     */
    IncrementalInbox(EncryptedSpool spool, AtomicLong received, LongSupplier applied, long replayBatchBytes,
            BooleanSupplier clocked, LongSupplier sourceMinusLocal, LongConsumer journalFailed) {
        this(spool, received, applied, replayBatchBytes, clocked, sourceMinusLocal, journalFailed,
                System::nanoTime, System::currentTimeMillis);
    }

    IncrementalInbox(EncryptedSpool spool, AtomicLong received, LongSupplier applied, long replayBatchBytes,
            BooleanSupplier clocked, LongSupplier sourceMinusLocal, LongConsumer journalFailed,
            LongSupplier nanoTime, LongSupplier epochMillis) {
        if (replayBatchBytes < 1)
            throw new IllegalArgumentException("invalid incremental inbox limits");
        this.spool = spool;
        this.received = received;
        this.applied = applied;
        this.replayBatchBytes = replayBatchBytes;
        this.nanoTime = nanoTime;
        this.epochMillis = epochMillis;
        this.clocked = clocked;
        this.sourceMinusLocal = sourceMinusLocal;
        this.journalFailed = journalFailed;
    }

    /**
     * The reader's side. Puts the command on disk, then counts it received. Never waits for the
     * applier.
     */
    void publish(ReplicationCommand command) throws IOException {
        // Before the lock: a failed append leaves nothing to take back, and the applier's turns with the
        // lock stay short. Every command is on disk by the time received names it.
        spool.append(command);
        // The index's predicate reads the command's own arrays and allocates nothing (ADR-053); whether
        // to note at all is read here, as the switch may be turned while the task runs.
        boolean noting = clocked.getAsBoolean();
        boolean exact = noting && RelativeExpiryRewriter.carriesRelativeTtl(command);
        lock.lock();
        try {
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

    private void trackTransaction(ReplicationCommand command) {
        // The reader's finishing check reads this: a MULTI and its commands may still lie in the spool,
        // not yet seen by the applier's assembler.
        switch (command.name()) {
            case "MULTI" -> insideTransaction = true;
            case "EXEC", "DISCARD" -> insideTransaction = false;
            default -> {
            }
        }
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
                long after = Math.max(applied.getAsLong(), handedThrough);
                long through = received.get();
                if (after < through) {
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
                    // Every published command was on disk before it counted as received: a range the
                    // reader did publish and the spool does not hold is a hole, not a quiet moment.
                    throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC",
                            "the sync spool is missing the commands between offsets " + after + " and "
                                    + through);
                }
                // Caught up as far as received. Looked at under the lock the reader signals under: a
                // command published while the lock was off for the read above is seen here, on the
                // next turn, not waited out.
                long remaining = deadline - nanoTime.getAsLong();
                if (remaining <= 0)
                    return List.of();
                changed.awaitNanos(remaining);
            }
        } finally {
            lock.unlock();
        }
    }

    private List<ReplicationCommand> replay(long after, long through, int maxCommands) throws IOException {
        List<ReplicationCommand> batch = new ArrayList<>(Math.min(maxCommands, 1024));
        spool.replayCommands(cursor, after, through, maxCommands, replayBatchBytes, batch::add);
        return batch;
    }

    /**
     * Everything received was handed out, whether or not applied yet. The applier's finishing check
     * goes by this: what the spool holds and the applier has not read has to be read before the stream
     * may be declared at its end.
     */
    boolean drained() {
        lock.lock();
        try {
            return Math.max(handedThrough, applied.getAsLong()) >= received.get();
        } finally {
            lock.unlock();
        }
    }

    /** Whether the stream, as far as published, stands inside a MULTI. */
    boolean insideTransaction() {
        return insideTransaction;
    }
}
