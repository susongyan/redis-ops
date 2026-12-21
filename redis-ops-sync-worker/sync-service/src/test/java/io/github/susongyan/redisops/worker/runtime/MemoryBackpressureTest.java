package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.runtime.MemoryBackpressure.Step;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The reader's decision before a read in the memory phase (ADR-055), told without waiting the park
 * time out: the clock is the test's.
 */
class MemoryBackpressureTest {
    private static final long PARK = TimeUnit.SECONDS.toNanos(30);
    private static final long T0 = TimeUnit.SECONDS.toNanos(1_000);

    @Test
    void readsOnWhileThereIsRoomOrInsideATransaction() {
        var backpressure = new MemoryBackpressure();
        assertEquals(Step.READ, backpressure.step(false, false, false, false, false, T0, PARK));
        assertEquals(Step.READ, backpressure.step(false, true, false, false, true, T0, PARK));
        // The pool is at its budget, but the stream stands in a MULTI: read on to its EXEC, whatever
        // the pool - the transaction's commands are applied as a whole, and give no space back before.
        assertEquals(Step.READ, backpressure.step(false, false, true, true, false, T0, PARK));
        assertEquals(Step.READ, backpressure.step(false, true, true, true, false, T0, PARK));
    }

    @Test
    void saysTheStallOnceWaitsOutTheParkTimeAndDropsTheLink() {
        var backpressure = new MemoryBackpressure();
        assertEquals(Step.STALLED, backpressure.step(false, false, false, true, false, T0, PARK));
        // Said once; then the reader waits, the link up, until the park time is over.
        assertEquals(Step.WAIT, backpressure.step(false, false, false, true, false, T0 + 1, PARK));
        assertEquals(Step.WAIT, backpressure.step(false, false, false, true, false, T0 + PARK - 1, PARK));
        assertEquals(Step.DROP_LINK, backpressure.step(false, false, false, true, false, T0 + PARK, PARK));
    }

    @Test
    void aReadAboveHalfDoesNotEndTheStall() {
        var backpressure = new MemoryBackpressure();
        assertEquals(Step.STALLED, backpressure.step(false, false, false, true, false, T0, PARK));
        // The applier freed a batch: the reader reads on, but a pool that stays above half is as
        // stalled as before - the clock of the stall goes on from its first sight, and the link is
        // dropped at the park time all the same (a rate-limited applier keeps a pool exactly so).
        assertEquals(Step.READ, backpressure.step(false, false, false, false, false, T0 + PARK / 4, PARK));
        assertEquals(Step.WAIT, backpressure.step(false, false, false, true, false, T0 + PARK / 2, PARK));
        assertEquals(Step.READ, backpressure.step(false, false, false, false, false, T0 + 3 * PARK / 4, PARK));
        assertEquals(Step.DROP_LINK, backpressure.step(false, false, false, true, false, T0 + PARK, PARK));
    }

    @Test
    void halfTheBudgetEndsTheStallAndTheNextIsCountedFromItsOwnFirstSight() {
        var backpressure = new MemoryBackpressure();
        assertEquals(Step.STALLED, backpressure.step(false, false, false, true, false, T0, PARK));
        // The applier made room down to half before the park time: the reader reads on, and the clock
        // starts over.
        assertEquals(Step.READ, backpressure.step(false, false, false, false, true, T0 + PARK / 2, PARK));
        assertEquals(Step.STALLED, backpressure.step(false, false, false, true, false, T0 + PARK, PARK));
        assertEquals(Step.WAIT, backpressure.step(false, false, false, true, false, T0 + PARK + PARK / 2, PARK));
        assertEquals(Step.DROP_LINK, backpressure.step(false, false, false, true, false, T0 + 2 * PARK, PARK));
    }

    @Test
    void aTransactionEndsTheStall() {
        var backpressure = new MemoryBackpressure();
        assertEquals(Step.STALLED, backpressure.step(false, false, false, true, false, T0, PARK));
        // The stream enters a MULTI: read on to its EXEC whatever the pool, and the stall is over.
        assertEquals(Step.READ, backpressure.step(false, false, true, true, false, T0 + PARK / 2, PARK));
        assertEquals(Step.STALLED, backpressure.step(false, false, false, true, false, T0 + PARK, PARK));
        assertEquals(Step.WAIT, backpressure.step(false, false, false, true, false, T0 + 3 * PARK / 2, PARK));
    }

    @Test
    void neverDropsTheLinkWhileFinishing() {
        var backpressure = new MemoryBackpressure();
        assertEquals(Step.STALLED, backpressure.step(false, false, false, true, false, T0, PARK));
        // FINISH with the reader stalled: the applier is draining what it was given, the link stays.
        for (long elapsed = 0; elapsed <= 10 * PARK; elapsed += PARK)
            assertEquals(Step.WAIT, backpressure.step(false, true, false, true, false, T0 + elapsed, PARK));
        assertEquals(Step.WAIT, backpressure.step(false, true, false, true, false, T0 + 100 * PARK, PARK));
        // Room made: the reader reads the rest of the stream on, for the FINISH to drain.
        assertEquals(Step.READ, backpressure.step(false, true, false, false, false, T0 + 101 * PARK, PARK));
    }

    @Test
    void aParkedReaderWaitsForHalfTheBudgetAndThenMakesTheLinkAgain() {
        var backpressure = new MemoryBackpressure();
        assertEquals(Step.STALLED, backpressure.step(false, false, false, true, false, T0, PARK));
        assertEquals(Step.DROP_LINK, backpressure.step(false, false, false, true, false, T0 + PARK, PARK));
        // Parked: nothing is read, whatever the pool or the stream says, until the pool is half empty.
        assertEquals(Step.WAIT, backpressure.step(true, false, false, true, false, T0 + 2 * PARK, PARK));
        assertEquals(Step.WAIT, backpressure.step(true, false, true, false, false, T0 + 2 * PARK, PARK));
        assertEquals(Step.MAKE_LINK, backpressure.step(true, false, false, false, true, T0 + 2 * PARK, PARK));
        // The link made again, and the pool fills anew: a stall of its own, from its own first sight.
        assertEquals(Step.READ, backpressure.step(false, false, false, false, true, T0 + 2 * PARK, PARK));
        assertEquals(Step.STALLED, backpressure.step(false, false, false, true, false, T0 + 3 * PARK, PARK));
        assertEquals(Step.WAIT, backpressure.step(false, false, false, true, false, T0 + 3 * PARK + PARK / 2, PARK));
    }

    @Test
    void aParkedReaderEndsWhenFinishing() {
        var backpressure = new MemoryBackpressure();
        // The rest of the stream is not wanted, and a link made again for a FINISH could meet a
        // source whose backlog no longer reaches back, for nothing.
        assertEquals(Step.END, backpressure.step(true, true, false, false, true, T0, PARK));
        assertEquals(Step.END, backpressure.step(true, true, false, true, false, T0, PARK));
    }
}
