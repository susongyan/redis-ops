package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import java.util.List;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

/**
 * Target-write pacing for one task, by command count and by encoded bytes. A batch reserves a slice of a schedule and
 * sleeps once for it: the applier parks at most once per batch, so the configured rate is the rate the target sees.
 * Limiting each command on its own cost a park per command - about 57us of timer slack on the benchmark host, whatever
 * the allowance - which held a 50,000 ops/s task near 12,000 ops/s (ADR-049).
 * <p>
 * The schedule never runs behind: time nobody uses is not credit for a later burst. The limits are passed in on every
 * call, so a changed task row applies to the next batch.
 */
final class ApplyPacer {
    private final LongSupplier nanoTime;
    private final LongConsumer parker;
    /** Start of the slice the next batch may take. Guarded by {@code this}. */
    private long nextFreeNanos = Long.MIN_VALUE;

    ApplyPacer() {
        this(System::nanoTime, LockSupport::parkNanos);
    }

    ApplyPacer(LongSupplier nanoTime, LongConsumer parker) {
        this.nanoTime = nanoTime;
        this.parker = parker;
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
            nextFreeNanos = start + slice;
            wait = start - now;
        }
        if (wait > 0)
            parker.accept(wait);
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
