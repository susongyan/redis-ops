package io.github.susongyan.redisops.worker.runtime;

import java.util.Locale;

/**
 * What the memory phase of a MEMORY task is held to (ADR-055): the bytes of received, unapplied
 * commands all its channels may hold together before the reader stops reading (per task), the
 * backlog below which a channel leaves the spool for the pool, and how long a stalled reader waits
 * before it drops the source link. Resolved once per worker; a task that is not a MEMORY task is
 * not given them.
 */
public record MemoryInboxSettings(long budgetBytes, long switchBytes, long parkMillis) {
    /** {@code sync.engine.memory-inbox-bytes} at 0: the automatic budget, a quarter of the maximum heap. */
    public static final long AUTO_BUDGET_BYTES = 0;
    public static final int AUTO_BUDGET_SHARE = 4;
    public static final long MIN_BUDGET_BYTES = 1024L * 1024;
    public static final long DEFAULT_SWITCH_BYTES = 32L * 1024 * 1024;
    public static final long MIN_PARK_MILLIS = 1000;
    public static final long DEFAULT_PARK_MILLIS = 30_000;

    public MemoryInboxSettings {
        if (budgetBytes < MIN_BUDGET_BYTES)
            throw new IllegalArgumentException(
                    "memoryInboxBytes must be at least " + MIN_BUDGET_BYTES + " when set, 0 for automatic");
        if (switchBytes < 1)
            throw new IllegalArgumentException("memoryInboxSwitchBytes must be positive");
        if (parkMillis < MIN_PARK_MILLIS)
            throw new IllegalArgumentException("memoryInboxParkMs must be at least " + MIN_PARK_MILLIS);
    }

    /** The settings behind the worker's configuration; a budget of {@link #AUTO_BUDGET_BYTES} is the automatic one. */
    public static MemoryInboxSettings resolve(long configuredBudgetBytes, long switchBytes, long parkMillis) {
        long budget = configuredBudgetBytes == AUTO_BUDGET_BYTES ? autoBudgetBytes() : configuredBudgetBytes;
        return new MemoryInboxSettings(budget, switchBytes, parkMillis);
    }

    /**
     * A quarter of {@link Runtime#maxMemory()} - the heap's ceiling as the collector sees it, so with
     * {@code -Xmx6g} about 1.5 GiB. Not more: the reader's decoding of one frame allocates about
     * three times its size, the full stage has its own queues, and large argument arrays are
     * reclaimed by a concurrent cycle only (ADR-055 §3).
     */
    public static long autoBudgetBytes() {
        return Runtime.getRuntime().maxMemory() / AUTO_BUDGET_SHARE;
    }

    public static MemoryInboxSettings defaults() {
        return resolve(AUTO_BUDGET_BYTES, DEFAULT_SWITCH_BYTES, DEFAULT_PARK_MILLIS);
    }

    /** Whole MiB, for the lines that tell a budget to an operator. */
    static String mib(long bytes) {
        return String.format(Locale.ROOT, "%.0f MiB", bytes / 1048576.0);
    }
}
