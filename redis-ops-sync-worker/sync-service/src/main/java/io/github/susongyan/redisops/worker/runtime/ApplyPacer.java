package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.micrometer.core.instrument.Timer;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

/**
 * Target-write pacing for one standalone destination or one target master, by command count and by encoded bytes. A
 * batch reserves a slice of a schedule and
 * sleeps once for it: the applier parks at most once per batch, so the configured rate is the rate the target sees.
 * Limiting each command on its own cost a park per command - about 57us of timer slack on the benchmark host, whatever
 * the allowance - which held a 50,000 ops/s task near 12,000 ops/s (ADR-049).
 * <p>
 * The schedule never runs behind: time nobody uses is not credit for a later burst. The limits are passed in on every
 * call, so a changed task row applies to the next batch. Long waits (e.g. a 128 MiB command under a low bandwidth
 * ceiling) slice into at most {@value #MAX_PARK_SLICE_NANOS} ns chunks so pause, shutdown drain, and live limit
 * increases respond within a slice (ADR-051).
 */
final class ApplyPacer {
    static final long MAX_PARK_SLICE_NANOS = TimeUnit.MILLISECONDS.toNanos(200);

    private final LongSupplier nanoTime;
    private final LongConsumer parker;
    private final Timer waitTimer;
    /** Start of the slice the next batch may take. Guarded by {@code this}. */
    private long nextFreeNanos = Long.MIN_VALUE;
    /** Last claimed slice, so {@link #limitsUpdated} can shorten an already-scheduled wait when limits rise. */
    private long lastSliceStartNanos = Long.MIN_VALUE;
    private long lastOperations;
    private long lastBytes;

    ApplyPacer() {
        this(System::nanoTime, LockSupport::parkNanos);
    }

    ApplyPacer(Timer waitTimer) {
        this(System::nanoTime, LockSupport::parkNanos, waitTimer);
    }

    ApplyPacer(LongSupplier nanoTime, LongConsumer parker) {
        this(nanoTime, parker, null);
    }

    ApplyPacer(LongSupplier nanoTime, LongConsumer parker, Timer waitTimer) {
        this.nanoTime = nanoTime;
        this.parker = parker;
        this.waitTimer = waitTimer;
    }

    /** Only time actual parks. A reservation can be shortened by interrupt or extended by scheduling. */
    private void park(long nanos) {
        if (waitTimer == null) {
            parker.accept(nanos);
            return;
        }
        long start = nanoTime.getAsLong();
        parker.accept(nanos);
        waitTimer.record(nanoTime.getAsLong() - start, TimeUnit.NANOSECONDS);
    }

    /**
     * Waits until this batch's slice of the schedule begins. A rate of zero or less leaves its unit unlimited; an
     * interrupt ends the wait and stays set, as it did when every command parked on its own.
     *
     * @param operations
     *            target commands this batch writes
     * @param bytes
     *            encoded source bytes behind them
     */
    void acquire(long operations, long bytes, long rateLimitOps, long bandwidthLimitBytesPerSecond) {
        long slice = Math.max(nanosFor(operations, rateLimitOps), nanosFor(bytes, bandwidthLimitBytesPerSecond));
        if (slice <= 0)
            return;
        long wait;
        synchronized (this) {
            long now = nanoTime.getAsLong();
            long start = Math.max(now, nextFreeNanos);
            lastSliceStartNanos = start;
            lastOperations = operations;
            lastBytes = bytes;
            nextFreeNanos = start + slice;
            wait = start - now;
        }
        if (wait > 0)
            park(wait);
    }

    /**
     * Sliceable, abort-aware variant of {@link #acquire(long, long, long, long)} (ADR-051). Parks in
     * slices of at most {@value #MAX_PARK_SLICE_NANOS} ns until the schedule opens, returning
     * {@code false} without claiming a new slice when {@code abortWait} turns true or the calling
     * thread is interrupted.
     */
    boolean acquire(long operations, long bytes, long rateLimitOps, long bandwidthLimitBytesPerSecond,
            BooleanSupplier abortWait) {
        return acquire(operations, bytes, rateLimitOps, bandwidthLimitBytesPerSecond, abortWait, true);
    }

    boolean acquire(long operations, long bytes, long rateLimitOps, long bandwidthLimitBytesPerSecond,
            BooleanSupplier abortWait, boolean mayWait) {
        long slice = Math.max(nanosFor(operations, rateLimitOps), nanosFor(bytes, bandwidthLimitBytesPerSecond));
        if (slice <= 0)
            return !abortWait.getAsBoolean() && !Thread.currentThread().isInterrupted();
        while (true) {
            if (abortWait.getAsBoolean() || Thread.currentThread().isInterrupted())
                return false;
            long wait;
            synchronized (this) {
                long now = nanoTime.getAsLong();
                if (now >= nextFreeNanos) {
                    lastSliceStartNanos = now;
                    lastOperations = operations;
                    lastBytes = bytes;
                    nextFreeNanos = now + slice;
                    return true;
                }
                wait = nextFreeNanos - now;
            }
            if (!mayWait)
                return false;
            park(Math.min(wait, MAX_PARK_SLICE_NANOS));
        }
    }

    /**
     * Recomputes the end of the most recently claimed slice when task limits are updated at runtime:
     * relaxing or disabling a limit pulls {@code nextFreeNanos} closer so a waiting applier wakes
     * within one park slice instead of sitting out the old debt.
     */
    void limitsUpdated(long rateLimitOps, long bandwidthLimitBytesPerSecond) {
        synchronized (this) {
            if (lastSliceStartNanos == Long.MIN_VALUE)
                return;
            long revisedSlice = Math.max(nanosFor(lastOperations, rateLimitOps),
                    nanosFor(lastBytes, bandwidthLimitBytesPerSecond));
            long revisedFree = revisedSlice <= 0 ? lastSliceStartNanos : lastSliceStartNanos + revisedSlice;
            if (revisedFree < nextFreeNanos)
                nextFreeNanos = revisedFree;
        }
    }

    // A target channel has one writer. Wait before gathering a flush so commands arriving
    // during the wait can share it. Charge from its start, counting socket time only once.
    void awaitSend(LeaseGuard guard) throws InterruptedException {
        while (true) {
            guard.assertValid();
            if (Thread.interrupted())
                throw new InterruptedException();
            long wait;
            synchronized (this) {
                long now = nanoTime.getAsLong();
                if (nextFreeNanos <= now)
                    return;
                wait = nextFreeNanos - now;
            }
            park(Math.min(wait, MAX_PARK_SLICE_NANOS));
        }
    }

    synchronized void sent(long start, long commands, long bytes, long opsLimit, long byteLimit) {
        lastSliceStartNanos = start;
        lastOperations = commands;
        lastBytes = bytes;
        nextFreeNanos = start + Math.max(nanosFor(commands, opsLimit), nanosFor(bytes, byteLimit));
    }

    /** Nanoseconds a batch of {@code units} takes at {@code perSecond}, rounded up; zero when the limit is off. */
    static long nanosFor(long units, long perSecond) {
        if (units <= 0 || perSecond <= 0)
            return 0;
        try {
            return Math.ceilDiv(Math.multiplyExact(units, 1_000_000_000L), perSecond);
        } catch (ArithmeticException tooLarge) {
            return (long) Math.ceil(1_000_000_000D * units / perSecond);
        }
    }

    /** Encoded source bytes behind a batch, at least one per command: what the bandwidth limit counts. */
    static long encodedBytes(List<ReplicationCommand> commands) {
        long bytes = 0;
        for (ReplicationCommand command : commands)
            bytes += encodedBytes(command);
        return bytes;
    }

    /** See {@link #encodedBytes(List)}. */
    static long encodedBytes(ReplicationCommand command) {
        return Math.max(1, command.endOffset() - command.startOffset() + 1);
    }
}
