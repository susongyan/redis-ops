package io.github.susongyan.redisops.worker.runtime;

/**
 * What the reader of a memory-phase channel does before its next read (ADR-055), decided from the
 * pool and the stream's state. The decision only: the runner drops the link, makes it again, writes
 * the events and waits; this says which, and keeps the clock of how long the reader has found the
 * pool at its budget. One per channel, its reader's thread only.
 * <p>
 * At the budget, outside a transaction, the reader stops reading: nothing it would take can be
 * applied until the applier has made room. After the park time of that it drops the link - the
 * source's backlog is not spent on a channel that cannot take the commands - and makes it again,
 * from what was received, once the pool is half empty. Inside a transaction it reads on whatever
 * the pool: the transaction's commands are applied as a whole, so what lies behind an open MULTI
 * gives no space back until its EXEC is read, and a link read from is acknowledged. While finishing
 * it goes on waiting and never drops the link; finishing with the link down is the end of the
 * reader: the rest of the stream is not wanted, and a link made again for a FINISH could meet a
 * source backlog that no longer reaches back, for nothing.
 */
final class MemoryBackpressure {
    /** What the reader does with the answer of {@link #step}. */
    enum Step {
        /** Read on: there is room, or the stream stands inside a transaction. */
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
        if (insideTransaction || !poolFull) {
            stalled = false;
            return Step.READ;
        }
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
