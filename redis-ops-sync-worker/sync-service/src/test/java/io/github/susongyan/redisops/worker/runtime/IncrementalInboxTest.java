package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.github.susongyan.redisops.worker.protocol.SourceExecutionBatcher;
import io.github.susongyan.redisops.worker.protocol.SourceTransactionAssembler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link IncrementalInbox} over a real spool: the reader's side is one thread calling
 * {@code publish}, the applier's another taking {@code next} and moving {@code applied} as a runner does.
 * No Redis; the one sleep gives a waiting applier its command.
 */
class IncrementalInboxTest {
    private static final long MIB = 1024L * 1024;
    private static final long LIMIT_BYTES = 16L * 1024 * 1024;
    /** A segment of this size holds exactly two of the inbox test's sized records, plaintext or sealed. */
    private static final long TWO_RECORD_SEGMENT_BYTES = 1024;
    /** No waiting at all: a {@code next} that finds nothing returns at once. */
    private static final long NO_WAIT = 0;
    /** Far longer than the reader is left to announce in: coming back early is the test. */
    private static final long FIVE_SECONDS = TimeUnit.SECONDS.toNanos(5);
    private static final long NOT_THE_WHOLE_TIMEOUT = TimeUnit.SECONDS.toNanos(3);
    private static final long QUARTER_SECOND = TimeUnit.MILLISECONDS.toNanos(250);
    private static final List<SpoolEncryption> MODES = List.of(SpoolEncryption.NONE, SpoolEncryption.AES_GCM);
    /** A clock that stands still: what waits on it never comes back on its own. */
    private static final LongSupplier FROZEN = () -> 1_000_000_000L;
    private static final long OPS_LIMIT = 50_000;
    private static final long BYTES_LIMIT = 100L * MIB;
    /** What the events say of the limits, and of a channel nothing moved for on a clock that stood still. */
    private static final String STILL = " rateLimitOps=50000 bandwidthLimitMiBPerSecond=100.0"
            + " sourceMiBPerSecond=0.0 targetOpsPerSecond=0 targetMiBPerSecond=0.0";

    @Test
    void announcesInTheQueueWhileTheCommandFits(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE, 5, 32L * MIB, FROZEN)) {
            for (int end = 1; end <= 5; end++)
                rig.publish(end);
            assertEquals(IncrementalInbox.State.QUEUED, rig.inbox.state());
            assertFalse(rig.inbox.drained(), "received, but not handed out yet");
            assertEquals(List.of(1L, 2L), ends(rig.inbox.next(2, NO_WAIT)));
            assertEquals(List.of(3L, 4L, 5L), ends(rig.inbox.next(16, NO_WAIT)));
            // Handed out is not applied: drained is about the handover, not about the target.
            assertTrue(rig.inbox.isEmpty());
            assertTrue(rig.inbox.drained());
            assertEquals(5, rig.inbox.gap());
            assertTrue(rig.inbox.next(16, NO_WAIT).isEmpty());
            assertEquals(0, rig.inbox.overflowEnters());
        }
    }

    @Test
    void leavesTheQueueForTheSpoolOnceACommandDoesNotFitAndIsHandedTheWholeStretch(
            @TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (Rig rig = new Rig(forMode(directory, mode), mode, 5, 32L * MIB, FROZEN)) {
                for (int end = 1; end <= 7; end++)
                    rig.publish(end);
                assertEquals(IncrementalInbox.State.OVERFLOW, rig.inbox.state(), mode.name());
                assertTrue(rig.inbox.isEmpty(), mode + ": the queue is given up as a whole");
                assertEquals(1, rig.inbox.overflowEnters());
                // The five that were announced are read from the spool like the rest: one source.
                List<List<ReplicationCommand>> batches = new ArrayList<>();
                for (int take = 0; take < 3; take++)
                    batches.add(rig.inbox.next(3, NO_WAIT));
                assertEquals(List.of(List.of(1L, 2L, 3L), List.of(4L, 5L, 6L), List.of(7L)),
                        batches.stream().map(IncrementalInboxTest::ends).toList(), mode.name());
                assertEquals(List.of("k1", "k2", "k3"), labels(batches.get(0)), mode + ": round trip");
                assertEquals(7, rig.inbox.gap(), "the gap until the applier moves");
                rig.applied.set(7);
                assertEquals(0, rig.inbox.gap());
                assertTrue(rig.inbox.next(3, NO_WAIT).isEmpty(), mode + ": the tail is no hole");
                assertTrue(rig.inbox.drained());
            }
        }
    }

    @Test
    void goesBackToTheQueueOnlyOnceEverythingInTheSpoolIsApplied(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (Rig rig = new Rig(forMode(directory, mode), mode, 5, 32L * MIB, FROZEN)) {
                for (int end = 1; end <= 10; end++)
                    rig.publish(end);
                assertEquals(IncrementalInbox.State.OVERFLOW, rig.inbox.state(), mode.name());
                assertEquals(List.of(1L, 2L, 3L, 4L, 5L), ends(rig.inbox.next(5, NO_WAIT)));
                rig.applied.set(5);
                // Handed out is not applied: five of the spool's are still to be written to the target.
                rig.publish(11);
                assertEquals(IncrementalInbox.State.OVERFLOW, rig.inbox.state(), mode + ": 11 stays in the spool");
                assertEquals(1, rig.inbox.overflowEnters(), mode + ": still the same episode");

                assertEquals(List.of(6L, 7L, 8L, 9L, 10L), ends(rig.inbox.next(5, NO_WAIT)));
                rig.applied.set(10);
                assertEquals(List.of(11L), ends(rig.inbox.next(5, NO_WAIT)));
                rig.applied.set(11);
                assertTrue(rig.inbox.next(5, NO_WAIT).isEmpty());
                // The state turns on the reader's next command, not by the applier's having read up.
                assertEquals(IncrementalInbox.State.OVERFLOW, rig.inbox.state(), mode.name());

                rig.publish(12);
                assertEquals(IncrementalInbox.State.QUEUED, rig.inbox.state(), mode.name());
                assertEquals(1, rig.inbox.resumes());
                assertEquals(1, rig.inbox.overflowEnters());
                assertEquals(List.of(12L), ends(rig.inbox.next(5, NO_WAIT)));
            }
        }
    }

    @Test
    void handsEveryCommandOnceInStreamOrderWhileTheReaderOverflows(@TempDir Path directory) throws Exception {
        int total = 20_000;
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE, 64, 256L * 1024, System::nanoTime)) {
            List<Long> handed = Collections.synchronizedList(new ArrayList<>());
            AtomicReference<Throwable> failure = new AtomicReference<>();
            CountDownLatch overflowed = new CountDownLatch(1);
            AtomicLong applied = rig.applied;
            Thread applier = new Thread(() -> {
                try {
                    // Held back until the reader has overflowed, then taking batches of uneven sizes.
                    assertTrue(overflowed.await(30, TimeUnit.SECONDS));
                    while (applied.get() < total) {
                        List<ReplicationCommand> batch = rig.inbox.next(
                                1 + ThreadLocalRandom.current().nextInt(97), QUARTER_SECOND);
                        for (ReplicationCommand command : batch)
                            handed.add(command.endOffset());
                        if (!batch.isEmpty())
                            applied.set(batch.get(batch.size() - 1).endOffset());
                    }
                } catch (Throwable error) {
                    failure.set(error);
                }
            }, "inbox-test-applier");
            applier.start();
            for (int end = 1; end <= total; end++) {
                rig.publish(end);
                if (end == total / 4)
                    overflowed.countDown();
            }
            applier.join(TimeUnit.SECONDS.toMillis(60));
            assertFalse(applier.isAlive(), "the applier is handed everything that was published");
            assertNull(failure.get());
            assertEquals(total, applied.get());
            // The source stream is contiguous, and so is what the applier is handed: from the queue and
            // from the spool, across every overflow and resume, nothing twice and nothing left out.
            assertEquals(LongStream.rangeClosed(1, total).boxed().toList(), handed);
            assertTrue(rig.inbox.overflowEnters() >= 1, "the reader did overflow behind the held applier");
            assertTrue(rig.inbox.drained());
            // Everything spooled is applied: the reader's next command is announced in the queue again.
            rig.publish(total + 1);
            assertEquals(IncrementalInbox.State.QUEUED, rig.inbox.state());
            assertEquals(List.of((long) total + 1), ends(rig.inbox.next(16, NO_WAIT)));
        }
    }

    @Test
    void handsATransactionThatLiesInTheSpoolWholeToTheBatcherAndNothingTwice(@TempDir Path directory)
            throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE, 2, 32L * MIB, FROZEN)) {
            rig.publish("MULTI", 1);
            rig.publish(2);
            rig.publish(3);
            // The reader's finishing check reads this: the MULTI is published, its EXEC is not in yet.
            assertTrue(rig.inbox.insideTransaction());
            rig.publish("EXEC", 4);
            assertFalse(rig.inbox.insideTransaction());
            assertEquals(IncrementalInbox.State.OVERFLOW, rig.inbox.state());
            SourceExecutionBatcher batcher = new SourceExecutionBatcher();
            List<SourceTransactionAssembler.Unit> units = new ArrayList<>();
            units.addAll(batcher.accept(rig.inbox.next(2, NO_WAIT), rig.applied.get(), 2));
            assertTrue(batcher.hasOpenTransaction(), "the MULTI is in, its EXEC still in the spool");
            units.addAll(batcher.accept(rig.inbox.next(2, NO_WAIT), rig.applied.get(), 2));
            // Handed, but not applied: the unit is not committed yet. Nothing is handed twice while the
            // applier is busy with it, and the tail of the spool is not taken for a hole.
            assertTrue(rig.inbox.next(2, NO_WAIT).isEmpty());
            assertTrue(rig.inbox.drained(), "everything handed; nothing of it twice");
            assertEquals(1, units.size());
            assertTrue(units.get(0).transaction());
            assertEquals(List.of(2L, 3L), ends(units.get(0).commands()));
            assertEquals(4, units.get(0).endOffset());
            assertDoesNotThrow(batcher::endOfInput);

            // Only the unit's commit, not its having been read, lets the queue carry again.
            rig.applied.set(4);
            rig.publish(5);
            assertEquals(IncrementalInbox.State.QUEUED, rig.inbox.state());
            assertEquals(List.of(5L), ends(rig.inbox.next(2, NO_WAIT)));
        }
    }

    @Test
    void spoolsACommandLargerThanTheBudgetWithoutBlocking(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE, 5, MIB, FROZEN)) {
            byte[] large = new byte[4 * (int) MIB];
            rig.publish("SET", List.of(ascii("SET"), ascii("large"), large), 0, 1);
            // Alone it takes the whole budget, as under the byte budget this inbox replaces.
            assertEquals(IncrementalInbox.State.QUEUED, rig.inbox.state());
            rig.publish(2);
            assertEquals(IncrementalInbox.State.OVERFLOW, rig.inbox.state(), "no room behind it");
            // Larger than a spool batch: alone in one.
            List<ReplicationCommand> alone = rig.inbox.next(16, NO_WAIT);
            assertEquals(List.of(1L), ends(alone));
            assertEquals(4 * MIB, alone.get(0).arguments().get(2).length);
            assertEquals(List.of(2L), ends(rig.inbox.next(16, NO_WAIT)));
            rig.applied.set(2);
            assertTrue(rig.inbox.drained());
        }
    }

    @Test
    void failsTheChannelOverAHoleInTheSpool(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (Rig rig = new Rig(forMode(directory, mode), mode, 5, 32L * MIB, FROZEN)) {
                for (int end = 1; end <= 7; end++)
                    rig.publish(end);
                Files.delete(rig.spool.directory().resolve("commands-00000000." + extension(mode)));
                SyncBlockedException blocked = assertThrows(SyncBlockedException.class,
                        () -> rig.inbox.next(5, NO_WAIT), mode.name());
                assertEquals("BLOCKED_REQUIRES_FULL_RESYNC", blocked.reason());
                assertTrue(blocked.getMessage().contains("between offsets 0 and 7"), blocked.getMessage());
            }
        }
    }

    @Test
    void failsTheChannelOverAHoleBehindWhatTheSpoolStillHolds(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (Rig rig = new Rig(forMode(directory, mode), mode, 2, 32L * MIB, TWO_RECORD_SEGMENT_BYTES,
                    FROZEN)) {
                for (int end = 1; end <= 5; end++)
                    rig.publishSized(end);
                // Two records to a segment: the fifth lies alone in the last one, which is lost.
                Files.delete(rig.spool.directory().resolve("commands-00000002." + extension(mode)));
                assertEquals(List.of(1L, 2L, 3L, 4L), ends(rig.inbox.next(16, NO_WAIT)), mode.name());
                SyncBlockedException blocked = assertThrows(SyncBlockedException.class,
                        () -> rig.inbox.next(16, NO_WAIT), mode.name());
                assertEquals("BLOCKED_REQUIRES_FULL_RESYNC", blocked.reason());
                assertTrue(blocked.getMessage().contains("between offsets 4 and 5"), blocked.getMessage());
            }
        }
    }

    @Test
    void wakesAnApplierThatIsWaiting(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE, 5, 32L * MIB, System::nanoTime)) {
            // In QUEUED, for what the queue is given.
            Taker first = new Taker(rig.inbox);
            Thread queued = first.start();
            // Well short of the taker's five seconds: it comes back on the publish, not on its timeout.
            Thread.sleep(200);
            rig.publish(1);
            queued.join(TimeUnit.SECONDS.toMillis(3));
            assertFalse(queued.isAlive(), "woken by the publish");
            assertEquals(List.of(1L), first.ends());

            // In OVERFLOW, with everything the spool held read: for what is appended next.
            rig.applied.set(1);
            for (int end = 2; end <= 7; end++)
                rig.publish(end);
            assertEquals(IncrementalInbox.State.OVERFLOW, rig.inbox.state());
            assertEquals(List.of(2L, 3L, 4L, 5L, 6L, 7L), ends(rig.inbox.next(16, NO_WAIT)));
            assertTrue(rig.inbox.next(16, NO_WAIT).isEmpty());
            Taker second = new Taker(rig.inbox);
            Thread overflowing = second.start();
            Thread.sleep(200);
            rig.publish(8);
            overflowing.join(TimeUnit.SECONDS.toMillis(3));
            assertFalse(overflowing.isAlive(), "woken by the publish");
            assertEquals(List.of(8L), second.ends());
        }
    }

    @Test
    void looksAgainBeforeItWaitsForWhatTheReaderAnnouncedWhileTheLockWasOff(@TempDir Path directory)
            throws Exception {
        // The applier reads the spool without the lock. A reader announcing a command right then wakes
        // nobody: the applier is not waiting yet. It must look again before it waits, or that command
        // sits out the timeout.
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE, 5, 32L * MIB, System::nanoTime)) {
            for (int end = 1; end <= 7; end++)
                rig.publish(end);
            assertEquals(IncrementalInbox.State.OVERFLOW, rig.inbox.state());
            // Everything handed out, so that the applier's next read of the spool is the one that comes
            // back empty: the reader announces a command during that read.
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L), ends(rig.inbox.next(16, NO_WAIT)));

            // The applier is behind: the command goes to the spool alone, and is read from there at once.
            Announcement spoolOnly = new Announcement(rig, 8);
            rig.announcement = spoolOnly;
            long started = System.nanoTime();
            assertEquals(List.of(8L), ends(rig.inbox.next(16, FIVE_SECONDS)));
            spoolOnly.joined();
            assertTrue(System.nanoTime() - started < NOT_THE_WHOLE_TIMEOUT, "left to wait out its timeout");
            assertEquals(IncrementalInbox.State.OVERFLOW, rig.inbox.state());

            // The applier is caught up: the announcement takes the inbox back to the queue, and is taken
            // from there at once.
            rig.applied.set(8);
            Announcement backToTheQueue = new Announcement(rig, 9);
            rig.announcement = backToTheQueue;
            started = System.nanoTime();
            assertEquals(List.of(9L), ends(rig.inbox.next(16, FIVE_SECONDS)));
            backToTheQueue.joined();
            assertTrue(System.nanoTime() - started < NOT_THE_WHOLE_TIMEOUT, "left to wait out its timeout");
            assertEquals(IncrementalInbox.State.QUEUED, rig.inbox.state());
            assertEquals(1, rig.inbox.resumes());
        }
    }

    @Test
    void followsTheStreamsTransactionState(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE, 64, 32L * MIB, FROZEN)) {
            assertFalse(rig.inbox.insideTransaction());
            rig.publish("MULTI", 1);
            assertTrue(rig.inbox.insideTransaction());
            rig.publish(2);
            rig.publish(3);
            assertTrue(rig.inbox.insideTransaction(), "inside the MULTI");
            rig.publish("EXEC", 4);
            assertFalse(rig.inbox.insideTransaction());
            rig.publish("MULTI", 5);
            assertTrue(rig.inbox.insideTransaction());
            rig.publish("DISCARD", 6);
            assertFalse(rig.inbox.insideTransaction());
        }
    }

    @Test
    void countsEachTransitionOnceAndTellsOfEachAtMostOnceAMinute(@TempDir Path directory) throws Exception {
        AtomicLong now = new AtomicLong(1_000_000_000L);
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE, 5, 32L * MIB, now::get)) {
            for (int index = 1; index <= 6; index++)
                rig.publishMiB(index);
            rig.inbox.reportTransitions(OPS_LIMIT, BYTES_LIMIT);
            rig.inbox.reportTransitions(OPS_LIMIT, BYTES_LIMIT);
            assertEquals(List.of(1L), rig.overflowCounts, "counted once");
            assertEquals(List.of("INCREMENTAL_OVERFLOW gapMiB=6.0" + STILL), rig.events,
                    "the gap in stream bytes is received less applied, told in MiB");

            rig.applied.set(6 * MIB);
            rig.publishMiB(7);
            rig.inbox.reportTransitions(OPS_LIMIT, BYTES_LIMIT);
            assertEquals(List.of(1L), rig.resumeCounts);
            assertEquals(List.of("INCREMENTAL_OVERFLOW gapMiB=6.0" + STILL,
                    "INCREMENTAL_RESUMED gapMiB=1.0" + STILL), rig.events);

            for (int index = 8; index <= 12; index++)
                rig.publishMiB(index);
            rig.inbox.reportTransitions(OPS_LIMIT, BYTES_LIMIT);
            assertEquals(List.of(1L, 1L), rig.overflowCounts, "counted again");
            assertEquals(2, rig.events.size(), "told of an overflow at most once a minute");

            rig.applied.set(12 * MIB);
            for (int index = 13; index <= 15; index++)
                rig.publishMiB(index);
            now.addAndGet(TimeUnit.SECONDS.toNanos(61));
            rig.inbox.reportTransitions(OPS_LIMIT, BYTES_LIMIT);
            assertEquals(List.of(1L, 1L), rig.resumeCounts);
            // The clock jumped a minute since the one sample before: 9 MiB came in and 12 MiB were
            // applied in it.
            assertEquals(List.of("INCREMENTAL_OVERFLOW gapMiB=6.0" + STILL,
                    "INCREMENTAL_RESUMED gapMiB=1.0" + STILL, "INCREMENTAL_RESUMED gapMiB=3.0"
                            + " rateLimitOps=50000 bandwidthLimitMiBPerSecond=100.0 sourceMiBPerSecond=0.1"
                            + " targetOpsPerSecond=0 targetMiBPerSecond=0.2"),
                    rig.events);

            rig.inbox.reportTransitions(OPS_LIMIT, BYTES_LIMIT);
            assertEquals(3, rig.events.size(), "nothing new, nothing told");
        }
    }

    @Test
    void tellsTheLimitsAndTheRatesOfTheLastSecond(@TempDir Path directory) throws Exception {
        AtomicLong now = new AtomicLong(1_000_000_000L);
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE, 5, 32L * MIB, now::get)) {
            for (int index = 1; index <= 6; index++)
                rig.publishMiB(index);
            rig.inbox.reportTransitions(OPS_LIMIT, BYTES_LIMIT);
            assertEquals(List.of("INCREMENTAL_OVERFLOW gapMiB=6.0" + STILL), rig.events,
                    "nothing was handed out before the first overflow: every rate is zero");

            // A second in which the applier drains the six from the spool: the sample before it is what
            // the next event measures the second against.
            now.addAndGet(TimeUnit.SECONDS.toNanos(1));
            assertEquals(6, rig.inbox.next(64, NO_WAIT).size(), "from the spool, in OVERFLOW");
            rig.applied.set(6 * MIB);
            rig.inbox.reportTransitions(OPS_LIMIT, BYTES_LIMIT);
            assertEquals(1, rig.events.size(), "a sample only: no transition, no event");

            // The next second takes one command of one MiB from the queue, and resumes.
            now.addAndGet(TimeUnit.SECONDS.toNanos(1));
            rig.publishMiB(7);
            assertEquals(1, rig.inbox.next(64, NO_WAIT).size(), "from the queue, back in QUEUED");
            rig.applied.set(7 * MIB);
            rig.inbox.reportTransitions(OPS_LIMIT, BYTES_LIMIT);
            assertEquals(List.of("INCREMENTAL_OVERFLOW gapMiB=6.0" + STILL, "INCREMENTAL_RESUMED gapMiB=0.0"
                    + " rateLimitOps=50000 bandwidthLimitMiBPerSecond=100.0 sourceMiBPerSecond=1.0"
                    + " targetOpsPerSecond=1 targetMiBPerSecond=1.0"), rig.events,
                    "one command of one MiB received and applied in the second before the event");

            // The overflow event is due again a minute after the first; its rates are of the second
            // before it, in which ten commands of one MiB came from the spool.
            now.addAndGet(TimeUnit.SECONDS.toNanos(61));
            rig.inbox.reportTransitions(OPS_LIMIT, BYTES_LIMIT);
            now.addAndGet(TimeUnit.SECONDS.toNanos(1));
            for (int index = 8; index <= 17; index++)
                rig.publishMiB(index);
            assertEquals(10, rig.inbox.next(64, NO_WAIT).size());
            rig.applied.set(17 * MIB);
            rig.inbox.reportTransitions(OPS_LIMIT, BYTES_LIMIT);
            assertEquals(List.of("INCREMENTAL_OVERFLOW gapMiB=6.0" + STILL, "INCREMENTAL_RESUMED gapMiB=0.0"
                    + " rateLimitOps=50000 bandwidthLimitMiBPerSecond=100.0 sourceMiBPerSecond=1.0"
                    + " targetOpsPerSecond=1 targetMiBPerSecond=1.0",
                    "INCREMENTAL_OVERFLOW gapMiB=0.0"
                            + " rateLimitOps=50000 bandwidthLimitMiBPerSecond=100.0 sourceMiBPerSecond=10.0"
                            + " targetOpsPerSecond=10 targetMiBPerSecond=10.0"),
                    rig.events);
        }
    }

    @Test
    void refusesLimitsThatCouldNotHandOutACommand(@TempDir Path directory) throws Exception {
        try (EncryptedSpool spool = new EncryptedSpool(directory, 7, null, new byte[32], SpoolEncryption.NONE,
                1024, LIMIT_BYTES)) {
            spool.prepare();
            AtomicLong offset = new AtomicLong();
            LongSupplier clock = FROZEN;
            assertThrows(IllegalArgumentException.class, () -> new IncrementalInbox(spool, offset, offset::get,
                    0, MIB, 1024, clock, count -> {
                    }, count -> {
                    }, line -> {
                    }));
            assertThrows(IllegalArgumentException.class, () -> new IncrementalInbox(spool, offset, offset::get,
                    1, 0, 1024, clock, count -> {
                    }, count -> {
                    }, line -> {
                    }));
            assertThrows(IllegalArgumentException.class, () -> new IncrementalInbox(spool, offset, offset::get,
                    1, MIB, 0, clock, count -> {
                    }, count -> {
                    }, line -> {
                    }));
            IncrementalInbox inbox = new IncrementalInbox(spool, offset, offset::get, 1, MIB, 1024, clock,
                    count -> {
                    }, count -> {
                    }, line -> {
                    });
            assertThrows(IllegalArgumentException.class, () -> inbox.next(0, NO_WAIT));
        }
    }

    @Test
    void queuedStateBatchesByReplayBatchBytesAndHandsOversizedCommandAlone(@TempDir Path directory) throws Exception {
        try (EncryptedSpool spool = new EncryptedSpool(directory, 88, null, new byte[32], SpoolEncryption.NONE,
                1024 * 1024, LIMIT_BYTES)) {
            spool.prepare();
            AtomicLong received = new AtomicLong();
            AtomicLong applied = new AtomicLong();
            long batchMaxBytes = 1000;
            IncrementalInbox inbox = new IncrementalInbox(spool, received, applied::get, 64, 32L * MIB,
                    batchMaxBytes, FROZEN, count -> {
                    }, count -> {
                    }, line -> {
                    });
            // Two ~410-byte commands fit under 1000 bytes; the third pushes over -> cut at 2.
            byte[] medium = "x".repeat(380).getBytes(StandardCharsets.US_ASCII);
            byte[] oversized = "y".repeat(2500).getBytes(StandardCharsets.US_ASCII);
            inbox.publish(new ReplicationCommand("SET", List.of(ascii("SET"), ascii("k1"), medium), 0, 1));
            inbox.publish(new ReplicationCommand("SET", List.of(ascii("SET"), ascii("k2"), medium), 1, 2));
            inbox.publish(new ReplicationCommand("SET", List.of(ascii("SET"), ascii("k3"), medium), 2, 3));
            inbox.publish(new ReplicationCommand("SET", List.of(ascii("SET"), ascii("big"), oversized), 3, 4));
            inbox.publish(new ReplicationCommand("SET", List.of(ascii("SET"), ascii("k5"), ascii("v")), 4, 5));
            assertEquals(IncrementalInbox.State.QUEUED, inbox.state());

            assertEquals(List.of(1L, 2L), ends(inbox.next(16, NO_WAIT)), "first two fit under 1000B");
            assertEquals(List.of(3L), ends(inbox.next(16, NO_WAIT)), "third stops before oversized fourth");
            assertEquals(List.of(4L), ends(inbox.next(16, NO_WAIT)), "oversized command handed alone, never starving");
            assertEquals(List.of(5L), ends(inbox.next(16, NO_WAIT)), "subsequent command flows normally");
            assertTrue(inbox.next(16, NO_WAIT).isEmpty());
        }
    }

    // ADR-053: when the stream stood at an offset, which is what turns relative TTLs into absolute ones.

    @Test
    void aCommandWithARelativeTtlIsNotedExactlyAndAnyOtherOnceAQuarterSecond(@TempDir Path directory)
            throws Exception {
        try (Clocked clocked = new Clocked(directory)) {
            IncrementalInbox inbox = clocked.inbox;
            clocked.reading.set(0);
            assertEquals(-1, inbox.sourceTimeMillis(1), "nothing was received yet");

            // The first command of all is noted, whatever it is.
            clocked.publish(0, 1);
            assertEquals(Clocked.T0, inbox.sourceTimeMillis(1), "the first command is noted");
            // Close by, in time and in bytes: a plain command is not noted, one with a relative TTL is,
            // always.
            clocked.epoch.set(Clocked.T0 + 1);
            clocked.publish(1, 2);
            clocked.epoch.set(Clocked.T0 + 2);
            clocked.publishExpiring(2, 3);
            assertEquals(Clocked.T0 + 2, inbox.sourceTimeMillis(3), "exactly its own time, not the applier's");
            // A command between two notes is dated by the one after it: never before it stood in the
            // stream, so never made to expire early.
            assertEquals(Clocked.T0 + 2, inbox.sourceTimeMillis(2), "the sample after it: a late bound");

            // A quarter of a second on: a plain command is noted, however few the bytes.
            clocked.nanos.set(QUARTER_SECOND);
            clocked.epoch.set(Clocked.T0 + 250);
            clocked.publish(3, 4);
            assertEquals(Clocked.T0 + 250, inbox.sourceTimeMillis(4));
            clocked.epoch.set(Clocked.T0 + 251);
            clocked.publish(4, 5);
            // Two TTL commands in the same instant: each its own note.
            clocked.epoch.set(Clocked.T0 + 252);
            clocked.publishExpiring(5, 6);
            clocked.epoch.set(Clocked.T0 + 253);
            clocked.publishExpiring(6, 7);
            assertEquals(Clocked.T0 + 252, inbox.sourceTimeMillis(6));
            assertEquals(Clocked.T0 + 253, inbox.sourceTimeMillis(7));
            // The tick had not come round for command 5: it has no note of its own, and is dated by
            // the one after it, not by the instant it arrived.
            assertEquals(Clocked.T0 + 252, inbox.sourceTimeMillis(5), "the tick has not come round");

            // Newer than every note: the source's clock now.
            clocked.epoch.set(Clocked.T0 + 900);
            assertEquals(Clocked.T0 + 900, inbox.sourceTimeMillis(8));
        }
    }

    @Test
    void aCommandFromBeforeTheOldestNoteHasNoTimeHoweverFarTheStreamIsOn(@TempDir Path directory)
            throws Exception {
        try (Clocked clocked = new Clocked(directory)) {
            clocked.reading.set(0);
            clocked.publishExpiring(0, MIB);
            clocked.epoch.set(Clocked.T0 + 5);
            clocked.publishExpiring(MIB, 2 * MIB);

            // The replay of a restart: received by a process that is gone, before anything was noted.
            assertEquals(-1, clocked.inbox.sourceTimeMillis(0));
            assertEquals(-1, clocked.inbox.sourceTimeMillis(MIB - 1));
            assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(MIB));
            // Inside the second command's span: the note at its end.
            assertEquals(Clocked.T0 + 5, clocked.inbox.sourceTimeMillis(2 * MIB - 1));
            assertEquals(Clocked.T0 + 5, clocked.inbox.sourceTimeMillis(2 * MIB));
            clocked.epoch.set(Clocked.T0 + 9);
            assertEquals(Clocked.T0 + 9, clocked.inbox.sourceTimeMillis(2 * MIB + 1));
        }
    }

    @Test
    void aFullRingIsDecimatedToTheNewerOfEveryPairAndStaysALateBound(@TempDir Path directory)
            throws Exception {
        try (Clocked clocked = new Clocked(directory)) {
            clocked.reading.set(0);
            // Every command carries a relative TTL: each takes a note of its own.
            long span = 10;
            int count = IncrementalInbox.CLOCK_SAMPLES + 10;
            for (int index = 1; index <= count; index++) {
                clocked.epoch.set(Clocked.T0 + index);
                clocked.publishExpiring((index - 1) * span, index * span);
            }

            // One decimation: the notes of every other command are gone, the first among them.
            assertEquals(-1, clocked.inbox.sourceTimeMillis(2 * span - 1));
            assertEquals(Clocked.T0 + 2, clocked.inbox.sourceTimeMillis(2 * span));
            // The note of the third is gone: the fourth stands for it, a late bound one pair coarser.
            assertEquals(Clocked.T0 + 4, clocked.inbox.sourceTimeMillis(3 * span - 1));
            assertEquals(Clocked.T0 + 4, clocked.inbox.sourceTimeMillis(3 * span));
            assertEquals(Clocked.T0 + 4, clocked.inbox.sourceTimeMillis(4 * span));
            assertEquals(Clocked.T0 + IncrementalInbox.CLOCK_SAMPLES,
                    clocked.inbox.sourceTimeMillis((long) IncrementalInbox.CLOCK_SAMPLES * span));
            // Behind the full ring every command is noted again, exactly.
            assertEquals(Clocked.T0 + IncrementalInbox.CLOCK_SAMPLES + 1,
                    clocked.inbox.sourceTimeMillis((IncrementalInbox.CLOCK_SAMPLES + 1L) * span));
            assertEquals(Clocked.T0 + count, clocked.inbox.sourceTimeMillis((long) count * span));
            clocked.epoch.set(Clocked.T0 + 99_999);
            assertEquals(Clocked.T0 + 99_999, clocked.inbox.sourceTimeMillis((long) count * span + 1));
        }
    }

    @Test
    void aStreamThatStartsOverKeepsNoTimeOfTheOldOne(@TempDir Path directory) throws Exception {
        try (Clocked clocked = new Clocked(directory)) {
            clocked.reading.set(0);
            clocked.publishExpiring(0, 1);
            clocked.publishExpiring(1, 100);
            assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(1));
            assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(100));

            // The source came back from an earlier offset, behind another node: nothing of the old
            // stream is looked up, least of all its times.
            clocked.epoch.set(Clocked.T0 + 400);
            clocked.publishExpiring(40, 50);
            assertEquals(-1, clocked.inbox.sourceTimeMillis(1));
            assertEquals(-1, clocked.inbox.sourceTimeMillis(45));
            assertEquals(Clocked.T0 + 400, clocked.inbox.sourceTimeMillis(50));
            clocked.epoch.set(Clocked.T0 + 410);
            assertEquals(Clocked.T0 + 410, clocked.inbox.sourceTimeMillis(60));
        }
    }

    @Test
    void aNoteTakenWithoutAReadingIsDatedByTheReadingAtHandAndOneTakenWithItStays(@TempDir Path directory)
            throws Exception {
        try (Clocked clocked = new Clocked(directory)) {
            // The first commands of a process arrive before the reader has read the source's clock:
            // the note keeps the local time, and is dated by whichever reading is at hand.
            clocked.publishExpiring(0, 1);
            assertEquals(-1, clocked.inbox.sourceTimeMillis(1), "no reading: nothing to date it with");
            clocked.reading.set(5_000);
            clocked.epoch.set(Clocked.T0 + 100);
            assertEquals(Clocked.T0 + 5_000, clocked.inbox.sourceTimeMillis(1), "the local time then, plus it");
            clocked.reading.set(7_000);
            assertEquals(Clocked.T0 + 7_000, clocked.inbox.sourceTimeMillis(1), "the reading at hand");
            assertEquals(Clocked.T0 + 7_100, clocked.inbox.sourceTimeMillis(2), "newer than every note: now");

            // A note taken with a reading at hand is the source's time then: it does not move.
            clocked.publishExpiring(1, 2);
            clocked.reading.set(9_000);
            assertEquals(Clocked.T0 + 7_100, clocked.inbox.sourceTimeMillis(2));
            assertEquals(Clocked.T0 + 9_000, clocked.inbox.sourceTimeMillis(1));
            assertEquals(-1, clocked.inbox.sourceTimeMillis(0), "before the oldest note, whatever the reading");
        }
    }

    @Test
    void notesBehindTheApplierAreDroppedSoTheRingHoldsTheUnappliedStretch(@TempDir Path directory)
            throws Exception {
        try (Clocked clocked = new Clocked(directory)) {
            clocked.reading.set(0);
            clocked.publishExpiring(0, 1);
            clocked.publishExpiring(1, 2);
            clocked.publishExpiring(2, 3);
            assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(1));

            // Applied up to 2: the next note drops those behind it; nothing there is looked up again.
            clocked.applied.set(2);
            clocked.publishExpiring(3, 4);
            assertEquals(-1, clocked.inbox.sourceTimeMillis(1));
            assertEquals(-1, clocked.inbox.sourceTimeMillis(2));
            assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(3));
            assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(4));
        }
    }

    @Test
    void theIndexGoesToTheSpoolsSidecarEveryFiveSecondsAndBackIntoTheNextInbox(@TempDir Path directory)
            throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (Clocked clocked = new Clocked(forMode(directory, mode), mode)) {
                clocked.reading.set(0);
                Path sidecar = clocked.sidecar();
                clocked.publishExpiring(0, 1);
                clocked.publishExpiring(1, 2);
                assertFalse(Files.exists(sidecar), mode + ": not due for five seconds");

                clocked.nanos.set(TimeUnit.SECONDS.toNanos(5));
                clocked.publishExpiring(2, 3);
                assertTrue(Files.exists(sidecar), mode + ": five seconds on, with notes unwritten");
                // Written once, not again until the interval has passed with something new noted.
                Files.delete(sidecar);
                clocked.nanos.set(TimeUnit.SECONDS.toNanos(6));
                clocked.publishExpiring(3, 4);
                assertFalse(Files.exists(sidecar), mode + ": the interval has not passed");
                clocked.nanos.set(TimeUnit.SECONDS.toNanos(11));
                clocked.publishExpiring(4, 5);
                assertTrue(Files.exists(sidecar), mode + ": eleven seconds on");

                // Sealed with the spool's key where there is one, in the clear where there is none.
                byte[] plain = ReceiveTimeJournal.encode(
                        new long[]{1, Clocked.T0, 2, Clocked.T0, 3, Clocked.T0, 4, Clocked.T0, 5, Clocked.T0});
                byte[] onDisk = Files.readAllBytes(sidecar);
                if (mode == SpoolEncryption.NONE)
                    assertArrayEquals(plain, onDisk, mode + ": plaintext");
                else
                    assertFalse(Arrays.equals(plain, onDisk), mode + ": the offsets and times are sealed");

                // The process after: the same directory reopened, the index read back as far as it holds.
                clocked.reopen();
                assertEquals(5, clocked.spool.durableEndOffset(), mode.name());
                assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(1), mode.name());
                assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(5), mode.name());
                clocked.epoch.set(Clocked.T0 + 100);
                assertEquals(Clocked.T0 + 100, clocked.inbox.sourceTimeMillis(6),
                        mode + ": newer than every note: now");
                assertTrue(clocked.journalFailures.isEmpty(), mode.name());
            }
        }
    }

    @Test
    void aNoteBeyondWhatTheSpoolHoldsDurablyIsNotReadBack(@TempDir Path directory) throws Exception {
        try (Clocked clocked = new Clocked(directory)) {
            clocked.reading.set(0);
            clocked.publishExpiring(0, 1);
            clocked.publishExpiring(1, 2);
            clocked.publishExpiring(2, 3);
            // The index as a crash leaves it: a command noted whose record was not on disk when the
            // process died, and is cut from the spool on the restart.
            clocked.spool.writeSidecar(IncrementalInbox.RECEIVE_TIMES_FILE,
                    ReceiveTimeJournal.encode(new long[]{1, Clocked.T0, 2, Clocked.T0 + 1, 3, Clocked.T0 + 2, 4,
                            Clocked.T0 + 3}),
                    true);

            clocked.reopen();

            assertEquals(3, clocked.spool.durableEndOffset());
            assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(1));
            assertEquals(Clocked.T0 + 2, clocked.inbox.sourceTimeMillis(3));
            // Dropped: the source sends that stretch again, and a note ahead of it would clear the ring.
            assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(4), "dated as now, not by the note beyond");
            clocked.epoch.set(Clocked.T0 + 100);
            clocked.publishExpiring(3, 4);
            assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(1), "the ring was not cleared by the resend");
            assertEquals(Clocked.T0 + 100, clocked.inbox.sourceTimeMillis(4));
        }
    }

    @Test
    void closeWritesTheIndexOnceDurablyAndNotesNothingAfterwards(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (Clocked clocked = new Clocked(forMode(directory, mode), mode)) {
                Path sidecar = clocked.sidecar();
                // Noted before any reading: what the sidecar keeps is dated by the reading at hand, here
                // or in the process after.
                clocked.publishExpiring(0, 1);
                clocked.publishExpiring(1, 2);
                assertFalse(Files.exists(sidecar), mode + ": not due");

                clocked.inbox.close();

                assertTrue(Files.exists(sidecar), mode + ": pinned at the closing");
                byte[] written = Files.readAllBytes(sidecar);
                // Idempotent; a publish behind the closing notes nothing and writes nothing, however
                // due the clock says it is.
                clocked.epoch.set(Clocked.T0 + 50);
                clocked.nanos.set(TimeUnit.SECONDS.toNanos(10));
                clocked.publishExpiring(2, 3);
                clocked.inbox.close();
                assertArrayEquals(written, Files.readAllBytes(sidecar), mode + ": written once");

                // The process after reads it back — sealed with a key that outlived the spool's closing.
                clocked.reopen();
                assertEquals(-1, clocked.inbox.sourceTimeMillis(1), mode + ": no reading yet");
                clocked.reading.set(1_500);
                assertEquals(Clocked.T0 + 1_500, clocked.inbox.sourceTimeMillis(1), mode.name());
                // No note of the command behind the closing: the source's clock now, the local time
                // being fifty milliseconds on.
                assertEquals(Clocked.T0 + 50 + 1_500, clocked.inbox.sourceTimeMillis(3), mode.name());
                assertTrue(clocked.journalFailures.isEmpty(), mode.name());
            }
        }
    }

    @Test
    void anIndexThatCannotBeTrustedIsHadAsNothingAndCounted(@TempDir Path directory) throws Exception {
        byte[] whole = ReceiveTimeJournal.encode(new long[]{1, Clocked.T0, 2, Clocked.T0 + 1});
        for (SpoolEncryption mode : MODES) {
            try (Clocked clocked = new Clocked(forMode(directory, mode), mode)) {
                clocked.reading.set(0);
                Path sidecar = clocked.sidecar();
                // Whatever is there: not this format, or sealed with another key.
                Files.write(sidecar, "not an index".getBytes(StandardCharsets.US_ASCII));
                clocked.inbox.load();
                assertEquals(-1, clocked.inbox.sourceTimeMillis(1), mode.name());
                // Whole and sealed as this spool does it: trusted, the failure not held against it.
                clocked.spool.writeSidecar(IncrementalInbox.RECEIVE_TIMES_FILE, whole, false);
                clocked.inbox.load();
                assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(1), mode.name());
                assertEquals(List.of(1L), clocked.journalFailures, mode.name());
            }
        }
        // In the clear, where the format itself can be judged: torn, out of order, no noted time.
        try (Clocked clocked = new Clocked(directory)) {
            clocked.reading.set(0);
            for (byte[] bad : List.of(Arrays.copyOf(whole, whole.length - 1),
                    ReceiveTimeJournal.encode(new long[]{2, Clocked.T0, 1, Clocked.T0}),
                    ReceiveTimeJournal.encode(new long[]{1, -1}))) {
                clocked.spool.writeSidecar(IncrementalInbox.RECEIVE_TIMES_FILE, bad, false);
                clocked.inbox.load();
                assertEquals(-1, clocked.inbox.sourceTimeMillis(1));
            }
            assertEquals(List.of(1L, 1L, 1L), clocked.journalFailures);
        }
    }

    @Test
    void aSidecarThatCannotBeWrittenIsCountedNeverThrown(@TempDir Path directory) throws Exception {
        // The spool closed first, its key zeroed: the closing of the inbox goes on regardless.
        try (Clocked clocked = new Clocked(forMode(directory, SpoolEncryption.AES_GCM), SpoolEncryption.AES_GCM)) {
            clocked.publishExpiring(0, 1);
            clocked.spool.close();

            assertDoesNotThrow(clocked.inbox::close);

            assertEquals(List.of(1L), clocked.journalFailures);
            assertFalse(Files.exists(clocked.sidecar()));
        }
    }

    @Test
    void theSwitchOffNotesNothing(@TempDir Path directory) throws Exception {
        try (Clocked clocked = new Clocked(directory)) {
            clocked.reading.set(0);
            clocked.on.set(false);
            clocked.nanos.set(TimeUnit.SECONDS.toNanos(10));
            clocked.publishExpiring(0, 1);
            assertEquals(-1, clocked.inbox.sourceTimeMillis(1));
            assertFalse(Files.exists(clocked.sidecar()), "nothing noted, nothing to write");

            // Turned on while the task runs: the next command is noted.
            clocked.on.set(true);
            clocked.epoch.set(Clocked.T0 + 7);
            clocked.publishExpiring(1, 2);
            assertEquals(Clocked.T0 + 7, clocked.inbox.sourceTimeMillis(2));
            assertEquals(-1, clocked.inbox.sourceTimeMillis(1), "the command behind the switch was never noted");
        }
    }

    /**
     * An inbox over a spool of either mode, with both of its clocks and the source's difference in the test's hands.
     */
    private static final class Clocked implements AutoCloseable {
        static final long T0 = 1_700_000_000_000L;
        final AtomicLong nanos = new AtomicLong();
        final AtomicLong epoch = new AtomicLong(T0);
        /** The source's clock minus the local one (ADR-053); no reading until a test gives one. */
        final AtomicLong reading = new AtomicLong(SourceOffsetWatermark.NO_READING);
        final AtomicLong applied = new AtomicLong();
        final AtomicBoolean on = new AtomicBoolean(true);
        final List<Long> journalFailures = new ArrayList<>();
        final Path dataDirectory;
        final SpoolEncryption mode;
        EncryptedSpool spool;
        IncrementalInbox inbox;

        Clocked(Path dataDirectory) throws IOException {
            this(dataDirectory, SpoolEncryption.NONE);
        }

        Clocked(Path dataDirectory, SpoolEncryption mode) throws IOException {
            this.dataDirectory = dataDirectory;
            this.mode = mode;
            spool = openSpool();
            spool.prepare();
            inbox = newInbox();
        }

        private EncryptedSpool openSpool() {
            return new EncryptedSpool(dataDirectory, 7, null, new byte[32], mode, 1024L * MIB, 64L * MIB);
        }

        /** What the process after finds: the spool closed and reopened over the same directory, the index read. */
        void reopen() throws IOException {
            spool.close();
            spool = openSpool();
            spool.prepare();
            inbox = newInbox();
            inbox.load();
        }

        IncrementalInbox newInbox() {
            return new IncrementalInbox(spool, new AtomicLong(), applied::get, 10_000, 32L * MIB, 1024L * MIB,
                    nanos::get, epoch::get, count -> {
                    }, count -> {
                    }, line -> {
                    }, on::get, reading::get, count -> journalFailures.add(count));
        }

        Path sidecar() {
            return spool.directory().resolve(IncrementalInbox.RECEIVE_TIMES_FILE);
        }

        /** A plain command, carrying no relative TTL: noted on the tick only. */
        void publish(long startOffset, long endOffset) throws IOException {
            publish("SET", List.of(ascii("SET"), ascii("k"), ascii("v")), startOffset, endOffset);
        }

        /** {@code EXPIRE key 30}, a relative TTL (ADR-053): noted exactly, wherever it comes. */
        void publishExpiring(long startOffset, long endOffset) throws IOException {
            publish("EXPIRE", List.of(ascii("EXPIRE"), ascii("k" + endOffset), ascii("30")), startOffset, endOffset);
        }

        void publish(String name, List<byte[]> arguments, long startOffset, long endOffset) throws IOException {
            inbox.publish(new ReplicationCommand(name, arguments, startOffset, endOffset));
        }

        @Override
        public void close() {
            spool.close();
        }
    }

    private static Path forMode(Path directory, SpoolEncryption mode) throws IOException {
        return Files.createDirectories(directory.resolve(mode.name()));
    }

    private static String extension(SpoolEncryption mode) {
        return mode == SpoolEncryption.NONE ? "pseg" : "seg";
    }

    private static byte[] ascii(String text) {
        return text.getBytes(StandardCharsets.US_ASCII);
    }

    private static List<Long> ends(List<ReplicationCommand> commands) {
        return commands.stream().map(ReplicationCommand::endOffset).toList();
    }

    /** The key argument of each command: what tells the commands of one stream apart here. */
    private static List<String> labels(List<ReplicationCommand> commands) {
        return commands.stream().map(command -> new String(command.arguments().get(1), StandardCharsets.US_ASCII))
                .toList();
    }

    /** Calls {@code next} once on a thread of its own, and keeps what it got or what went wrong. */
    private static final class Taker implements Runnable {
        private final IncrementalInbox inbox;
        private final AtomicReference<List<ReplicationCommand>> taken = new AtomicReference<>();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final Thread thread;

        Taker(IncrementalInbox inbox) {
            this.inbox = inbox;
            thread = new Thread(this, "inbox-test-waiter");
        }

        Thread start() {
            thread.start();
            return thread;
        }

        @Override
        public void run() {
            try {
                // Far longer than the reader is left to publish in: coming back early is the test.
                taken.set(inbox.next(5, TimeUnit.SECONDS.toNanos(5)));
            } catch (InterruptedException | IOException error) {
                failure.set(error);
            }
        }

        List<Long> ends() {
            assertNull(failure.get());
            assertNotNull(taken.get(), "the applier came back");
            return IncrementalInboxTest.ends(taken.get());
        }
    }

    /**
     * A reader that announces one command while the applier's lock is off, whatever the timing.
     * {@link #queueUp()} is called by the rig while the applier holds the inbox's lock: it queues the
     * reader up for that lock behind the applier, its command in the spool by then and the spool's lock in
     * hand - the lock the applier's read of the spool lists the directory under. The applier lets go of
     * its lock to read, the reader gets in and announces, and gives the spool's lock back only then: the
     * read cannot have finished first, and the reader's wake-up finds nobody waiting.
     */
    private static final class Announcement implements Runnable {
        private final Rig rig;
        private final long endOffset;
        /** The thread calling {@code next}: the one whose read of the spool must wait for the reader. */
        private final Thread applier = Thread.currentThread();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private volatile boolean readWaitedForTheReader;
        private final Thread thread = new Thread(this, "inbox-test-announcer");

        Announcement(Rig rig, long endOffset) {
            this.rig = rig;
            this.endOffset = endOffset;
        }

        /** Returns once the reader is queued for the inbox's lock. */
        void queueUp() {
            thread.start();
            long giveUp = System.nanoTime() + FIVE_SECONDS;
            while (!atTheLock() && thread.isAlive() && System.nanoTime() < giveUp)
                Thread.yield();
        }

        /** Parked in {@code publish} for the inbox's lock: past its append, not in yet. */
        private boolean atTheLock() {
            if (thread.getState() != Thread.State.WAITING)
                return false;
            for (StackTraceElement frame : thread.getStackTrace())
                if (frame.getClassName().equals(IncrementalInbox.class.getName()))
                    return frame.getMethodName().equals("publish");
            return false;
        }

        @Override
        public void run() {
            try {
                synchronized (rig.spool) {
                    rig.publish(endOffset);
                    // The applier has let go of its lock and is out to read the spool: it waits here.
                    long giveUp = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(200);
                    while (applier.getState() != Thread.State.BLOCKED && System.nanoTime() < giveUp)
                        Thread.yield();
                    readWaitedForTheReader = applier.getState() == Thread.State.BLOCKED;
                }
            } catch (IOException error) {
                failure.set(error);
            }
        }

        void joined() throws InterruptedException {
            thread.join(NOT_THE_WHOLE_TIMEOUT / 1_000_000);
            assertFalse(thread.isAlive(), "the reader's publish returns: it never waits for the applier");
            assertNull(failure.get());
            assertTrue(readWaitedForTheReader,
                    "the applier's read of the spool waited for the reader: the announcement was made while "
                            + "the inbox's lock was off");
        }
    }

    /** A spool in its own directory with the inbox over it, and what the applier's side is told. */
    private static final class Rig implements AutoCloseable {
        /** Received and applied start at the same offset: nothing of the stream is in yet. */
        final AtomicLong received = new AtomicLong();
        final AtomicLong applied = new AtomicLong();
        final List<Long> overflowCounts = new ArrayList<>();
        final List<Long> resumeCounts = new ArrayList<>();
        final List<String> events = new ArrayList<>();
        final EncryptedSpool spool;
        final IncrementalInbox inbox;
        /** The announcement the applier's next reading of {@code applied} queues up behind it. */
        volatile Announcement announcement;

        Rig(Path directory, SpoolEncryption mode, int capacity, long budgetBytes, LongSupplier nanoTime)
                throws IOException {
            this(directory, mode, capacity, budgetBytes, 1024L * MIB, nanoTime);
        }

        /** {@code segmentBytes} is small where the test wants the stream spread over many segments. */
        Rig(Path directory, SpoolEncryption mode, int capacity, long budgetBytes, long segmentBytes,
                LongSupplier nanoTime) throws IOException {
            spool = new EncryptedSpool(directory, 7, null, new byte[32], mode, segmentBytes, 64L * MIB);
            spool.prepare();
            inbox = new IncrementalInbox(spool, received, this::appliedOffset, capacity, budgetBytes,
                    64L * 1024, nanoTime, overflowCounts::add, resumeCounts::add, events::add);
        }

        /**
         * What {@code applied} is, as the inbox reads it under its lock: there the applier is held back
         * until the reader it is to find is queued up for the lock.
         */
        private long appliedOffset() {
            Announcement reader = announcement;
            if (reader == null || reader.applier != Thread.currentThread())
                // The reader asks too, in its own publish: it is not the one held back.
                return applied.get();
            announcement = null;
            reader.queueUp();
            return applied.get();
        }

        /** Command {@code endOffset} of the stream: a SET of key {@code k<endOffset>} ending there. */
        void publish(long endOffset) throws IOException {
            publish("SET", List.of(ascii("SET"), ascii("k" + endOffset), ascii("v")), endOffset - 1, endOffset);
        }

        void publish(String name, long endOffset) throws IOException {
            publish(name, List.of(ascii(name)), endOffset - 1, endOffset);
        }

        /** Command {@code index} of a stream whose commands span one MiB each: a small record, a wide span. */
        void publishMiB(long index) throws IOException {
            publish("SET", List.of(ascii("SET"), ascii("k" + index), ascii("v")), (index - 1) * MIB, index * MIB);
        }

        void publish(String name, List<byte[]> arguments, long startOffset, long endOffset) throws IOException {
            inbox.publish(new ReplicationCommand(name, arguments, startOffset, endOffset));
        }

        /** As {@link #publish(long)}, with a value sized to take half of a 1024-byte segment. */
        void publishSized(long endOffset) throws IOException {
            publish("SET", List.of(ascii("SET"), ascii("k"), ascii("x".repeat(380))), endOffset - 1, endOffset);
        }

        @Override
        public void close() {
            spool.close();
        }
    }
}
