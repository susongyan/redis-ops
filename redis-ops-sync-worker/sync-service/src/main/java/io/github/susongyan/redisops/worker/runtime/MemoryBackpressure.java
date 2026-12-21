package io.github.susongyan.redisops.worker.runtime;

/**
 * What the reader of a memory-phase channel does before its next read (ADR-055), decided from the
 * pool and the stream's state. The decision only: the runner drops the link, makes it again, writes
 * the events and waits; this says which, and keeps the clock of how long the reader has found the
 * pool stalled. One per channel, its reader's thread only.
 * <p>
 * At the budget, outside a transaction, the reader stops reading: nothing it would take can be
 * applied until the applier has made room. The stall is counted from its first sight until the pool
 * is back at half the budget: the applier frees a batch at a time, and a reader that took that batch
 * straight back is as stalled as before - a pool kept at its budget by a rate-limited applier would
 * otherwise never drop the link, and the source would hold what it wrote for it. After the park
 * time of a stall the link is dropped - the source's backlog is not spent on a channel that cannot
 * take the commands - and made it again, from what was received, once the pool is half empty. Inside
 * a transaction it reads on whatever
 * the pool: the transaction's commands are applied as a whole, so what lies behind an open MULTI
 * gives no space back until its EXEC is read, and a link read from is acknowledged. While finishing
 * it goes on waiting and never drops the link; finishing with the link down is the end of the
 * reader: the rest of the stream is not wanted, and a link made again for a FINISH could meet a
 * source backlog that no longer reaches back, for nothing.
 */
final class MemoryBackpressure {
    /** What the reader does with the answer of {@link #step}. */
    enum Step {
        /** Read on: there is room (or the stall goes on above half), or the stream stands inside a transaction. */
        READ,
        /** The pool is at its budget, seen so for the first time: say so, then wait. */
        STALLED,
        /** Wait, the link up: the applier is to make room. */
        WAIT,
        /** At the budget for the park time: drop the link; the reader parks. */
        DROP_LINK,
        /** Parked, and the pool is half empty: make the link again, from what was received. */
        MAKE_LINK,
        /** Parked and finishing: the reader ends here. */
        END
    }

    private boolean stalled;
    private long stalledSinceNanos;

    /**
     * One turn of the reader before a read, or of its wait while parked. {@code now} is
     * {@link System#nanoTime()}, passed in so that the park time can be told without waiting it.
     */
    Step step(boolean parked, boolean finishing, boolean insideTransaction, boolean poolFull,
            boolean roomToResume, long now, long parkNanos) {
        if (parked)
            return finishing ? Step.END : roomToResume ? Step.MAKE_LINK : Step.WAIT;
        if (insideTransaction || roomToResume) {
            // Out of the upper half of the budget, or in a transaction that is read to its EXEC
            // whatever the pool: the stall is over, the next is counted from its own first sight.
            stalled = false;
            return Step.READ;
        }
        if (!poolFull)
            // Above half, below the budget: the reader takes what the applier freed, the stall goes on.
            return Step.READ;
        if (finishing)
            return Step.WAIT;
        if (!stalled) {
            stalled = true;
            stalledSinceNanos = now;
            return Step.STALLED;
        }
        if (now - stalledSinceNanos >= parkNanos) {
            // The next stall, behind the link made again, is counted from its own first sight.
            stalled = false;
            return Step.DROP_LINK;
        }
        return Step.WAIT;
    }
}
