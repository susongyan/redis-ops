package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link ApplyPacer}: the schedule is measured on a fake clock, nothing sleeps but the interrupt. */
class ApplyPacerTest {
    @Test
    void aMasterChargesTheSlowerDimensionOnceAndCountsSocketTime() throws Exception {
        var clock = new java.util.concurrent.atomic.AtomicLong();
        var guard = new LeaseGuard(java.time.Duration.ZERO);
        guard.grant(java.time.Duration.ofMinutes(1));
        var pacer = new ApplyPacer(clock::get, clock::addAndGet);
        pacer.sent(0, 100, 2000, 100, 1000);
        clock.set(500_000_000L);
        pacer.awaitSend(guard);
        assertEquals(2_000_000_000L, clock.get());
        pacer.sent(clock.get(), 100, 2000, 100, 0);
        pacer.awaitSend(guard);
        assertEquals(3_000_000_000L, clock.get());
        pacer.sent(clock.get(), 100, 2000, 0, 0);
        pacer.awaitSend(guard);
        assertEquals(3_000_000_000L, clock.get());
    }

    private static final long MILLI = 1_000_000L;
    private static final long MIB = 1024L * 1024;
    private static final long OFF = 0;

    /** A clock the parker moves: a wait costs exactly what was asked, so the schedule is read off the clock. */
    private static final class Clock {
        private final long origin = 88_000_000_000L;
        private final AtomicLong now = new AtomicLong(origin);
        private final List<Long> waits = new ArrayList<>();
        private final ApplyPacer pacer = new ApplyPacer(now::get, wait -> {
            waits.add(wait);
            now.addAndGet(wait);
        });

        long elapsed() {
            return now.get() - origin;
        }
    }

    @Test
    void pollingBeforeCursorWriteCannotWaitOrChargeAnUnavailableSlice() {
        var clock = new Clock();
        assertTrue(clock.pacer.acquire(1, MIB, OFF, MIB, () -> false, false));
        assertFalse(clock.pacer.acquire(1, MIB, OFF, MIB, () -> false, false));
        assertEquals(0, clock.elapsed());
        assertTrue(clock.pacer.acquire(1, MIB, OFF, MIB, () -> false));
        assertEquals(TimeUnit.SECONDS.toNanos(1), clock.elapsed());
    }

    @Test
    void measuredWaitCountsOnlyParksAndUsesElapsedTimeInsteadOfTheRequestedDelay() {
        var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        var timer = registry.timer("sync_apply_pacer_wait");
        var now = new AtomicLong();
        var pacer = new ApplyPacer(now::get, requested -> now.addAndGet(requested + MILLI), timer);
        assertTrue(pacer.acquire(1, MIB, OFF, 10 * MIB, () -> false));
        assertEquals(0, timer.count());
        assertFalse(pacer.acquire(1, MIB, OFF, 10 * MIB, () -> true));
        assertEquals(0, timer.count());
        now.addAndGet(20 * MILLI);
        assertTrue(pacer.acquire(1, MIB, OFF, 10 * MIB, () -> false));
        assertEquals(1, timer.count());
        assertEquals(81, timer.totalTime(TimeUnit.MILLISECONDS), 0.001);
        registry.close();
    }

    @Test
    void unlimitedRateNeverWaits() {
        Clock clock = new Clock();
        clock.pacer.acquire(1000, 132_000, OFF, OFF);
        clock.pacer.acquire(1000, 132_000, -1, -5);
        // Neither the command count nor the bytes are limited: the slice is zero whatever the batch.
        clock.pacer.acquire(0, Long.MAX_VALUE / 2, OFF, OFF);
        assertEquals(List.of(), clock.waits);
        assertEquals(0, clock.elapsed());
    }

    @Test
    void batchesOfAThousandAtFiftyThousandOpsWaitTwentyMillisecondsEach() {
        Clock clock = new Clock();
        for (int batch = 0; batch < 4; batch++)
            clock.pacer.acquire(1000, 132_000, 50_000, OFF);
        // The first batch starts at once; each of the next three waits for the one before to be paid for.
        assertEquals(List.of(20 * MILLI, 20 * MILLI, 20 * MILLI), clock.waits);
        assertEquals(60 * MILLI, clock.elapsed());
    }

    @Test
    void unevenBatchesAddUpToTheConfiguredRate() {
        Clock clock = new Clock();
        clock.pacer.acquire(1000, 0, 50_000, OFF);
        clock.pacer.acquire(500, 0, 50_000, OFF);
        clock.pacer.acquire(500, 0, 50_000, OFF);
        // 2,000 commands at 50,000 ops/s: the last batch starts 30ms in and ends 40ms in.
        assertEquals(List.of(20 * MILLI, 10 * MILLI), clock.waits);
        assertEquals(30 * MILLI, clock.elapsed());
    }

    @Test
    void theTighterLimitDecides() {
        Clock byBytes = new Clock();
        byBytes.pacer.acquire(1000, MIB, 1_000_000, 100 * MIB);
        byBytes.pacer.acquire(1000, MIB, 1_000_000, 100 * MIB);
        // 1 MiB at 100 MiB/s is 10ms; 1,000 ops at a million ops/s is 1ms.
        assertEquals(List.of(10 * MILLI), byBytes.waits);

        Clock byOps = new Clock();
        byOps.pacer.acquire(1000, MIB, 1000, 100 * MIB);
        byOps.pacer.acquire(1000, MIB, 1000, 100 * MIB);
        assertEquals(List.of(1000 * MILLI), byOps.waits);

        Clock noOps = new Clock();
        noOps.pacer.acquire(0, MIB, OFF, 100 * MIB);
        noOps.pacer.acquire(0, MIB, OFF, 100 * MIB);
        assertEquals(List.of(10 * MILLI), noOps.waits);
    }

    @Test
    void idleTimeIsNotCreditForABurst() {
        Clock clock = new Clock();
        clock.pacer.acquire(1000, 0, 50_000, OFF);
        clock.now.addAndGet(TimeUnit.SECONDS.toNanos(5));
        clock.pacer.acquire(1000, 0, 50_000, OFF);
        clock.pacer.acquire(1000, 0, 50_000, OFF);
        // Five idle seconds would be worth a quarter of a million commands to a bucket; the schedule lets one
        // batch through and then paces again.
        assertEquals(List.of(20 * MILLI), clock.waits);
    }

    @Test
    void slicesRoundUpAndSurviveAnOverflowingProduct() {
        assertEquals(1_500_000_000L, ApplyPacer.nanosFor(3, 2));
        assertEquals(333_333_334L, ApplyPacer.nanosFor(1, 3));
        assertEquals(0, ApplyPacer.nanosFor(0, 5));
        assertEquals(0, ApplyPacer.nanosFor(5, 0));
        assertEquals(0, ApplyPacer.nanosFor(5, -1));
        assertTrue(ApplyPacer.nanosFor(1L << 40, 3) > 0);
    }

    @Test
    void aChangedLimitAppliesToTheNextBatch() {
        Clock clock = new Clock();
        clock.pacer.acquire(1000, 0, 50_000, OFF);
        clock.pacer.acquire(1000, 0, 100_000, OFF);
        clock.pacer.acquire(1000, 0, 100_000, OFF);
        clock.pacer.acquire(1000, 0, OFF, OFF);
        // The rate is read per call: the task row changed between the first and the second batch.
        assertEquals(List.of(20 * MILLI, 10 * MILLI), clock.waits);
    }

    @Test
    void anInterruptEndsTheWaitAndStaysSet() throws Exception {
        ApplyPacer pacer = new ApplyPacer();
        pacer.acquire(1000, 0, 1000, OFF);
        CountDownLatch parking = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean();
        AtomicLong waitedNanos = new AtomicLong();
        Thread applier = new Thread(() -> {
            parking.countDown();
            long started = System.nanoTime();
            pacer.acquire(1000, 0, 1000, OFF);
            waitedNanos.set(System.nanoTime() - started);
            interrupted.set(Thread.currentThread().isInterrupted());
        });
        applier.start();
        assertTrue(parking.await(5, TimeUnit.SECONDS));
        Thread.sleep(100);
        applier.interrupt();
        applier.join(TimeUnit.SECONDS.toMillis(5));
        // A second's allowance, cut short by the interrupt; the flag is left for the caller.
        assertFalse(applier.isAlive());
        assertTrue(waitedNanos.get() < TimeUnit.MILLISECONDS.toNanos(500));
        assertTrue(interrupted.get());

        // Already interrupted: the next slot is still the best part of two seconds away and is not waited for.
        Thread.currentThread().interrupt();
        try {
            long started = System.nanoTime();
            pacer.acquire(1000, 0, 1000, OFF);
            assertTrue(System.nanoTime() - started < TimeUnit.MILLISECONDS.toNanos(500));
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            assertTrue(Thread.interrupted());
        }
    }

    @Test
    void bytesCountAtLeastOnePerCommand() {
        List<ReplicationCommand> commands = List.of(command(10, 14), command(20, 20), command(30, 100));
        assertEquals(5 + 1 + 71, ApplyPacer.encodedBytes(commands));
        assertEquals(5, ApplyPacer.encodedBytes(commands.get(0)));
        assertEquals(0, ApplyPacer.encodedBytes(List.of()));
    }

    @Test
    void abortableAcquireSlicesLongWaitAndAbortsWithoutClaimingNewDebt() {
        Clock clock = new Clock();
        // Batch 1: 128 MiB at 1 MiB/s -> schedules 128 seconds of debt.
        assertTrue(clock.pacer.acquire(1, 128 * MIB, OFF, MIB, () -> false));
        // Batch 2: abort turns true after the very first 200ms slice.
        AtomicBoolean abort = new AtomicBoolean(false);
        ApplyPacer slicedPacer = new ApplyPacer(clock.now::get, wait -> {
            clock.waits.add(wait);
            clock.now.addAndGet(wait);
            abort.set(true);
        });
        assertTrue(slicedPacer.acquire(1, 128 * MIB, OFF, MIB, () -> false));
        assertFalse(slicedPacer.acquire(1, 1024, OFF, MIB, abort::get));
        // Parked for exactly one slice (200ms), never the full 128 seconds.
        assertEquals(List.of(ApplyPacer.MAX_PARK_SLICE_NANOS), clock.waits);
    }

    @Test
    void limitsUpdatedShortensAndUnblocksInFlightLongWaitWithinOneSlice() throws Exception {
        // Fake clock test: relaxing 1 MiB/s -> 128 MiB/s trims 128s debt down to 1s; disabling unblocks immediately.
        AtomicLong now = new AtomicLong(10_000_000_000L);
        List<Long> waits = new ArrayList<>();
        ApplyPacer[] holder = new ApplyPacer[1];
        holder[0] = new ApplyPacer(now::get, wait -> {
            waits.add(wait);
            now.addAndGet(wait);
            if (waits.size() == 1)
                // Operator raises bandwidth from 1 MiB/s to 256 MiB/s (0.5s slice -> 300ms remaining after 200ms).
                holder[0].limitsUpdated(OFF, 256 * MIB);
        });
        assertTrue(holder[0].acquire(1, 128 * MIB, OFF, MIB, () -> false));
        assertTrue(holder[0].acquire(1, 1024, OFF, MIB, () -> false));
        assertEquals(List.of(200 * MILLI, 200 * MILLI, 100 * MILLI), waits);

        // Live wall-clock test: disabling the limit wakes a thread stuck on a 128s wait within one slice.
        ApplyPacer live = new ApplyPacer();
        assertTrue(live.acquire(1, 128 * MIB, OFF, MIB, () -> false));
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean acquired = new AtomicBoolean(false);
        AtomicLong waitedNanos = new AtomicLong();
        Thread applier = new Thread(() -> {
            started.countDown();
            long begin = System.nanoTime();
            acquired.set(live.acquire(1, 1024, OFF, MIB, () -> false));
            waitedNanos.set(System.nanoTime() - begin);
        });
        applier.start();
        assertTrue(started.await(5, TimeUnit.SECONDS));
        Thread.sleep(50);
        live.limitsUpdated(OFF, OFF);
        applier.join(TimeUnit.SECONDS.toMillis(5));
        assertFalse(applier.isAlive());
        assertTrue(acquired.get());
        assertTrue(waitedNanos.get() < TimeUnit.MILLISECONDS.toNanos(600),
                "expected wake-up within one 200ms slice, waited " + waitedNanos.get() / 1_000_000 + "ms");
    }

    private static ReplicationCommand command(long startOffset, long endOffset) {
        return new ReplicationCommand("SET",
                List.of("key".getBytes(StandardCharsets.US_ASCII), "value".getBytes(StandardCharsets.US_ASCII)),
                startOffset, endOffset);
    }
}
