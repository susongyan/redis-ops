package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RelativeExpiryRewriter;
import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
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
 * spool's directory behind each flush of the spool's fsync timer, every few seconds from the reader
 * besides, and pinned at {@link #close()}, and read back by the next process over the directory, so
 * that a replay after a restart keeps its absolute TTLs.
 * <p>
 * A process killed with -9 takes the notes of its last flush with it: the commands are on disk, their
 * notes are not, and the source does not send them again. That stretch of the stream, behind the
 * newest note the sidecar kept and up to what the spool holds durably, is dated at the next start by
 * the previous owner's last append instead — a late bound of one flush, where the source's clock now
 * used to be, a late bound of the whole downtime.
 * <p>
 * A MEMORY task leaves the disk behind once its applier has caught up (ADR-055): the applier switches
 * the inbox at a moment the stream stands outside a transaction, and the switch point is the offset
 * received up to then. Everything up to it was put on disk and is read from the spool as before;
 * everything after it is queued in memory, against the bytes the task's {@link MemoryInboxPool}
 * budgets, and handed out from there. The two sources meet at the switch point without a gap or a
 * repeat, and the inbox never goes back to the spool: when the pool is at its budget the reader stops
 * reading (the runner's side of it), it does not write to the disk again. The index keeps noting — a
 * command's time is looked up by offset whatever carried the command — but its sidecar is written
 * from the spool phase only, at {@link #close()} from either: what is on disk behind the switch
 * point and not applied yet is dated by it at the next start.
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
    /**
     * The least time between two writes of the index from the reader's thread (ADR-053). Behind the
     * spool's fsync timer there is none: each of its flushes is followed by whatever notes are new.
     */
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
    /**
     * Raised at every note: the sidecar is behind while it is ahead of {@link #writtenNotes}. Guarded by {@link #lock}.
     */
    private long notedVersion;
    /** The version the sidecar was last written with, whichever thread wrote it; it only goes up. */
    private volatile long writtenVersion;
    /**
     * The stretch of the stream the process before spooled beyond the newest note its index kept:
     * its commands are on disk, their notes are not, and the source sends nothing of it again, for it
     * resumes from the spool's durable end. From {@link #lostFrom} exclusive to
     * {@link #lostThrough} inclusive; dated by {@link #lostNoteTimeLocked()}. Empty at -1. Guarded by
     * {@link #lock}.
     */
    private long lostFrom = -1;
    private long lostThrough = -1;
    /**
     * The noted time of the newest sample the sidecar held, as the ring keeps it; nothing when {@link #lostFloorKept}
     * is false.
     */
    private boolean lostFloorKept;
    private long lostFloor;
    /** When the previous owner of the directory appended its last record (local milliseconds); -1 unknown. */
    private long lostAppendMillis = -1;
    private volatile long lastSnapshotNanos;
    private volatile long lastFailureReportNanos;
    /** Set by {@link #close()}; the reader then notes nothing more and writes no more. */
    private volatile boolean closed;
    /**
     * Held by every writer of the sidecar, the closing one included: the last write is never overtaken by an older one.
     */
    private final Object sidecarWrite = new Object();
    /** Whether the stream, as far as published, stands inside a MULTI. */
    private volatile boolean insideTransaction;
    /** The applier's place in the spool; moved by the applier only, without the lock. */
    private final EncryptedSpool.ReplayCursor cursor = new EncryptedSpool.ReplayCursor();
    /** Which side of the switch point commands are delivered from (ADR-055). */
    enum Phase {
        SPOOL, MEMORY
    }
    /** Read by the reader without the lock, to decide whether a command goes to disk. */
    private volatile Phase phase = Phase.SPOOL;
    /** The bytes of the queued commands, against the task's budget; null until {@link #enableMemoryPhase}. */
    private MemoryInboxPool pool;
    /** Below what backlog of bytes the applier may switch (ADR-055); set with the pool. */
    private long switchBytes;
    /**
     * End offset of the last command put on disk: the stream is read from the spool up to it and from
     * {@link #memory} behind it. -1 until the switch. Guarded by {@link #lock}.
     */
    private long splitOffset = -1;
    /** Received and not yet handed out commands of the memory phase, in stream order. Guarded by {@link #lock}. */
    private final ArrayDeque<ReplicationCommand> memory = new ArrayDeque<>();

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
        // Behind each flush of the spool's timer the index is written if notes are new: as fresh as
        // the records the flush made durable, and kept for an idle tail that no publish follows.
        spool.onTimerFlush(this::snapshotOnTimer);
    }

    /**
     * Lets the applier move this inbox from the spool to memory (ADR-055): {@code pool} is the task's,
     * shared by every channel of it, and the switch is made once the backlog behind the applier is
     * {@code switchBytes} or less. Before the first publish.
     */
    void enableMemoryPhase(MemoryInboxPool pool, long switchBytes) {
        if (switchBytes < 1)
            throw new IllegalArgumentException("invalid incremental inbox limits");
        this.pool = Objects.requireNonNull(pool, "memory inbox pool is required");
        this.switchBytes = switchBytes;
    }

    /**
     * The reader's side. Puts the command on disk while the spool phase lasts, then counts it
     * received; in the memory phase it is queued against the pool instead, under the lock. Never waits
     * for the applier.
     */
    void publish(ReplicationCommand command) throws IOException {
        // Before the lock: a failed append leaves nothing to take back, and the applier's turns with the
        // lock stay short. Every command is on disk by the time received names it - or, in the memory
        // phase, queued: the lock-time phase decides, so a switch between the two puts the command on
        // disk behind the switch point, where the spool is not read, and in the queue as well.
        boolean spooled = phase == Phase.SPOOL;
        if (spooled)
            spool.append(command);
        // The index's predicate reads the command's own arrays and allocates nothing (ADR-053); whether
        // to note at all is read here, as the switch may be turned while the task runs.
        boolean noting = clocked.getAsBoolean();
        boolean exact = noting && RelativeExpiryRewriter.carriesRelativeTtl(command);
        lock.lock();
        try {
            if (phase == Phase.MEMORY) {
                // What the record keeps on the heap (ADR-055): released when the applier is handed it.
                pool.add(MemoryInboxPool.retainedBytes(command));
                memory.addLast(command);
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
     * The applier's switch to the memory phase (ADR-055), made once the backlog behind it is
     * {@code switchBytes} or less and the stream stands outside a transaction: the switch point is
     * where received stands, so a MULTI is never split between the spool and the queue. Returns the
     * switch point, or -1 when nothing was switched: the inbox has no pool, or is in the memory phase
     * already, or the backlog is too large. Applier's thread.
     */
    long switchToMemory() {
        lock.lock();
        try {
            if (pool == null || phase != Phase.SPOOL || insideTransaction || lagBytesLocked() > switchBytes)
                return -1;
            splitOffset = received.get();
            phase = Phase.MEMORY;
            return splitOffset;
        } finally {
            lock.unlock();
        }
    }

    /**
     * The bytes received and not yet handed out or applied: the backlog the switch is decided on. A
     * command the applier was handed and has not applied, a MULTI in the making, counts as backlog
     * until it is.
     */
    long lagBytes() {
        lock.lock();
        try {
            return lagBytesLocked();
        } finally {
            lock.unlock();
        }
    }

    private long lagBytesLocked() {
        return received.get() - Math.max(applied.getAsLong(), handedThrough);
    }

    /** Whether the commands behind the switch point go to memory (ADR-055), read by either thread. */
    boolean inMemoryPhase() {
        return phase == Phase.MEMORY;
    }

    /** The split point of the memory phase (ADR-055), -1 while commands still go to the spool. */
    long splitOffset() {
        lock.lock();
        try {
            return splitOffset;
        } finally {
            lock.unlock();
        }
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
                // Another source, from further back: nothing of the old stream is looked up, and the
                // source sends the stretch the process before lost the notes of again, noted anew.
                clockHead = 0;
                clockCount = 0;
                lostFrom = -1;
                lostThrough = -1;
                lostFloorKept = false;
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
        notedVersion++;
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
     * the command's own note, else the first sample taken at or after it, and the source's clock now
     * for a command newer than every note. A command of the lost stretch — spooled by the process
     * before beyond the newest note its index kept — is dated by that owner's last append, whatever
     * the notes taken behind the restart say, for those are of a resend. Older than the oldest note
     * kept there is nothing — a replay from before this process received anything, unless the process
     * before left its index.
     */
    long sourceTimeMillis(long endOffset) {
        lock.lock();
        try {
            int low = -1;
            if (clockCount > 0 && endOffset >= sampleOffsets[clockHead]) {
                int newest = (clockHead + clockCount - 1) % CLOCK_SAMPLES;
                if (endOffset <= sampleOffsets[newest]) {
                    low = firstNoteAtOrAfterLocked(endOffset);
                    if (sampleOffsets[(clockHead + low) % CLOCK_SAMPLES] == endOffset)
                        return datedLocked(low);
                }
            }
            if (lostThrough >= 0 && endOffset > lostFrom && endOffset <= lostThrough)
                return lostNoteTimeLocked();
            if (low >= 0)
                return datedLocked(low);
            if (clockCount == 0 || endOffset <= sampleOffsets[clockHead])
                return -1;
            return sourceNowLocked();
        } finally {
            lock.unlock();
        }
    }

    /**
     * The first note at or after {@code endOffset}, which is neither behind the oldest nor ahead of the newest: 0 is
     * the oldest.
     */
    private int firstNoteAtOrAfterLocked(long endOffset) {
        int low = 0;
        int high = clockCount - 1;
        while (low < high) {
            int middle = (low + high) >>> 1;
            if (sampleOffsets[(clockHead + middle) % CLOCK_SAMPLES] >= endOffset)
                high = middle;
            else
                low = middle + 1;
        }
        return low;
    }

    /**
     * The source's clock as noted at ring position {@code low} (0 = the oldest): the source's own
     * time when the reader's reading of it was at hand, else the local time by the reading at hand
     * now; {@code -1} when there is none.
     */
    private long datedLocked(int low) {
        return datedValue(sampleMillis[(clockHead + low) % CLOCK_SAMPLES], sourceMinusLocal.getAsLong());
    }

    /** The source's clock now; {@code -1} before its difference to the local one was read. */
    private long sourceNowLocked() {
        long reading = sourceMinusLocal.getAsLong();
        return reading == SourceOffsetWatermark.NO_READING ? -1 : epochMillis.getAsLong() + reading;
    }

    /**
     * The source's clock for a command of the lost stretch: never later than the source's clock now,
     * never earlier than the newest note the index did keep, and in between, when the previous owner's
     * last append is known, the time of that append. The notes of the last flush went with their
     * process, and that append is within one flush of them: a late bound of one flush where the clock
     * now was, a late bound of the whole downtime. A command that ended an idle stream has its own
     * time to the kernel's clock. Without that time the clock now, as before this stretch was known
     * for what it is.
     */
    private long lostNoteTimeLocked() {
        long reading = sourceMinusLocal.getAsLong();
        if (reading == SourceOffsetWatermark.NO_READING)
            return -1;
        long now = epochMillis.getAsLong() + reading;
        long estimate = lostAppendMillis < 0 ? now : lostAppendMillis + reading;
        if (lostFloorKept)
            estimate = Math.max(estimate, datedValue(lostFloor, reading));
        return Math.min(estimate, now);
    }

    /** A noted value in the source's clock by a reading at hand; {@code -1} without one. */
    private static long datedValue(long noted, long reading) {
        if (noted >= 0)
            return noted;
        return reading == SourceOffsetWatermark.NO_READING ? -1 : -(noted + 2) + reading;
    }

    /**
     * Writes the index to its sidecar when {@code intervalNanos} passed since the last write and
     * notes were taken since the last that got there. From the reader's thread after a publish with
     * {@link #SNAPSHOT_INTERVAL_NANOS}; from the spool's fsync timer behind each of its flushes with
     * none, so that the index is as fresh as the records the flush made durable and the last notes
     * of an idle tail do not wait for a command that may not come. Half a MiB at most, left to the
     * page cache — the last moments before a power loss are cut from the spool as well, and what a
     * kill -9 loses of it is dated by the previous owner's last append at the next start. A failure
     * leaves the notes unwritten for the next turn, and costs the index of a restart if none comes.
     * Not in the memory phase (ADR-055): nothing new reaches the disk there, so there is nothing for
     * the timer's flushes or a publish to date.
     */
    private void snapshot(long intervalNanos) {
        if (closed)
            return;
        long now = nanoTime.getAsLong();
        if (now - lastSnapshotNanos < intervalNanos)
            return;
        long version;
        byte[] bytes;
        lock.lock();
        try {
            if (closed || phase != Phase.SPOOL || notedVersion == writtenVersion
                    || now - lastSnapshotNanos < intervalNanos)
                return;
            version = notedVersion;
            lastSnapshotNanos = now;
            bytes = ReceiveTimeJournal.encode(sampleOffsets, sampleMillis, clockHead, clockCount);
        } finally {
            lock.unlock();
        }
        write(bytes, false, version);
    }

    private void snapshotIfDue() {
        snapshot(SNAPSHOT_INTERVAL_NANOS);
    }

    /** Behind each flush of the spool's timer: whatever notes are new, whatever the interval. */
    private void snapshotOnTimer() {
        snapshot(0);
    }

    /**
     * The last write of the index, pinned: what the reader noted up to the end survives the restart.
     * Idempotent, from any thread, never throws; a publish after it notes nothing and writes nothing.
     * Waits for a write that began earlier to end, then writes what is still unwritten: the sidecar
     * is never left with an older index behind a newer one. Called before the spool is closed, which
     * zeroes the key the sidecar is sealed with. From the memory phase as well (ADR-055): what is on
     * disk behind the switch point and not applied yet is replayed by the next start, and dated by
     * this. The queue is dropped with it: its commands are the source's to send again.
     */
    void close() {
        synchronized (sidecarWrite) {
            byte[] bytes = null;
            long version = 0;
            lock.lock();
            try {
                if (closed)
                    return;
                closed = true;
                dropMemoryLocked();
                if (notedVersion != writtenVersion) {
                    version = notedVersion;
                    bytes = ReceiveTimeJournal.encode(sampleOffsets, sampleMillis, clockHead, clockCount);
                }
            } finally {
                lock.unlock();
            }
            if (bytes != null)
                write(bytes, true, version);
        }
    }

    /**
     * What the process before left in the sidecar, as far as the spool holds durably: beyond that the
     * source sends the stream again, and a note ahead of what it resends would clear the ring.
     * Whatever cannot be trusted there is had as nothing. Behind the newest note read back lies the
     * lost stretch, as far as the spool's durable end, whether or not there was an index to read.
     */
    void load() {
        if (spool.directory() == null)
            return;
        lock.lock();
        try {
            lostFrom = -1;
            lostThrough = spool.durableEndOffset();
            lostFloorKept = false;
            lostAppendMillis = spool.lastAppendMillis();
        } finally {
            lock.unlock();
        }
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
            writtenVersion = notedVersion;
            if (clockCount > 0) {
                lostFrom = sampleOffsets[clockCount - 1];
                lostFloorKept = true;
                lostFloor = sampleMillis[clockCount - 1];
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * One writer of the sidecar at a time, the closing included: a write that began earlier ends
     * before the closing decides what is still unwritten, and one that began before the closing
     * writes nothing behind it. A failure is had as nothing written — the notes stay unwritten for
     * the next turn — and counted, unless there is nobody left to keep them for: the spool closed
     * under the index, its key gone.
     */
    private void write(byte[] bytes, boolean durable, long version) {
        synchronized (sidecarWrite) {
            if (closed && !durable)
                return;
            // Another writer got this version there while this one waited: nothing new to say.
            if (!durable && version <= writtenVersion)
                return;
            try {
                spool.writeSidecar(RECEIVE_TIMES_FILE, bytes, durable);
            } catch (IOException | RuntimeException failure) {
                if (!durable && spool.isClosed())
                    return;
                journalUnusable(failure);
                return;
            }
            writtenVersion = Math.max(writtenVersion, version);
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

    /** The queue's commands back to the pool's budget: nobody will hand them out (ADR-055). */
    private void dropMemoryLocked() {
        ReplicationCommand queued;
        while ((queued = memory.pollFirst()) != null)
            pool.release(MemoryInboxPool.retainedBytes(queued));
    }

    /**
     * The applier's side: the next commands of the stream in order, at most {@code maxCommands}. An empty
     * list when {@code timeoutNanos} passed without anything to hand out. From the spool up to the
     * switch point, from the queue behind it (ADR-055); the batch that crosses the point is the spool's
     * alone, the queue's is taken up from the next turn.
     *
     * @throws SyncBlockedException
     *             the spool lacks a command the reader published, or the memory phase's queue does: what
     *             lies in that hole cannot be applied after what follows it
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
                    long split = splitOffset;
                    if (split < 0 || after < split) {
                        // Read without the lock: the reader goes on publishing meanwhile.
                        lock.unlock();
                        List<ReplicationCommand> batch;
                        try {
                            batch = replay(after, split < 0 ? through : split, maxCommands);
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
                    List<ReplicationCommand> batch = takeMemoryLocked(after, through, maxCommands);
                    if (!batch.isEmpty())
                        return batch;
                    // Every command behind the switch point was queued under the lock before it counted as
                    // received: a range the reader did publish and the queue does not hold is a hole too.
                    throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC",
                            "the memory buffer is missing the commands between offsets " + after + " and "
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

    /**
     * The queued commands with {@code after < endOffset <= through}, by the spool's batch rules: at most
     * {@code maxCommands}, {@link #replayBatchBytes} of them, a larger command alone. Each is released
     * from the pool as it is handed out: what the applier holds from here on is bounded by its own
     * limits, the budget bounds what waits for it. Under the lock, so the queue is never read while the
     * reader appends to it.
     */
    private List<ReplicationCommand> takeMemoryLocked(long after, long through, int maxCommands) {
        List<ReplicationCommand> batch = new ArrayList<>();
        long batchBytes = 0;
        while (!memory.isEmpty() && batch.size() < maxCommands) {
            ReplicationCommand head = memory.peekFirst();
            long recordBytes = Integer.BYTES + head.encodedBytes();
            if (head.endOffset() > through || batchBytes > 0 && batchBytes + recordBytes > replayBatchBytes)
                break;
            memory.pollFirst();
            pool.release(MemoryInboxPool.retainedBytes(head));
            batchBytes += recordBytes;
            batch.add(head);
        }
        if (!batch.isEmpty())
            handedThrough = batch.get(batch.size() - 1).endOffset();
        return batch;
    }

    private List<ReplicationCommand> replay(long after, long through, int maxCommands) throws IOException {
        List<ReplicationCommand> batch = new ArrayList<>(Math.min(maxCommands, 1024));
        spool.replayCommands(cursor, after, through, maxCommands, replayBatchBytes, batch::add);
        return batch;
    }

    /**
     * Everything received was handed out, whether or not applied yet. The applier's finishing check
     * goes by this: what the spool or the queue holds and the applier has not read has to be read
     * before the stream may be declared at its end.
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
