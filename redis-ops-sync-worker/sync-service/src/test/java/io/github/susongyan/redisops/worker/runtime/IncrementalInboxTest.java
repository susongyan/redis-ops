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
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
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
            for (int end = 1; end <= 6; end++)
                rig.publish(end);
            rig.inbox.reportTransitions();
            rig.inbox.reportTransitions();
            assertEquals(List.of(1L), rig.overflowCounts, "counted once");
            assertEquals(List.of("INCREMENTAL_OVERFLOW gapBytes=6"), rig.events,
                    "the gap in stream bytes is received less applied");

            rig.applied.set(6);
            rig.publish(7);
            rig.inbox.reportTransitions();
            assertEquals(List.of(1L), rig.resumeCounts);
            assertEquals(List.of("INCREMENTAL_OVERFLOW gapBytes=6", "INCREMENTAL_RESUMED gapBytes=1"), rig.events);

            for (int end = 8; end <= 12; end++)
                rig.publish(end);
            rig.inbox.reportTransitions();
            assertEquals(List.of(1L, 1L), rig.overflowCounts, "counted again");
            assertEquals(2, rig.events.size(), "told of an overflow at most once a minute");

            rig.applied.set(12);
            for (int end = 13; end <= 15; end++)
                rig.publish(end);
            now.addAndGet(TimeUnit.SECONDS.toNanos(61));
            rig.inbox.reportTransitions();
            assertEquals(List.of(1L, 1L), rig.resumeCounts);
            assertEquals(List.of("INCREMENTAL_OVERFLOW gapBytes=6", "INCREMENTAL_RESUMED gapBytes=1",
                    "INCREMENTAL_RESUMED gapBytes=3"), rig.events);

            rig.inbox.reportTransitions();
            assertEquals(3, rig.events.size(), "nothing new, nothing told");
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
