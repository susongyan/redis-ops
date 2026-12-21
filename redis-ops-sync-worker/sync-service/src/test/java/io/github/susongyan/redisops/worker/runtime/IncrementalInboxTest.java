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
import java.nio.file.attribute.FileTime;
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

    @Test
    void handsEveryPublishedCommandFromTheSpoolInStreamOrder(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (Rig rig = new Rig(forMode(directory, mode), mode)) {
                assertTrue(rig.inbox.drained(), mode + ": nothing received");
                for (int end = 1; end <= 7; end++)
                    rig.publish(end);
                assertFalse(rig.inbox.drained(), mode + ": received, not handed out yet");
                // Read from the spool, in batches of three: one source for all seven.
                List<List<ReplicationCommand>> batches = new ArrayList<>();
                for (int take = 0; take < 3; take++)
                    batches.add(rig.inbox.next(3, NO_WAIT));
                assertEquals(List.of(List.of(1L, 2L, 3L), List.of(4L, 5L, 6L), List.of(7L)),
                        batches.stream().map(IncrementalInboxTest::ends).toList(), mode.name());
                assertEquals(List.of("k1", "k2", "k3"), labels(batches.get(0)), mode + ": round trip");
                // Handed out is not applied: drained is about the handover, not about the target.
                assertTrue(rig.inbox.drained(), mode + ": everything handed, nothing applied");
                rig.applied.set(7);
                assertTrue(rig.inbox.next(3, NO_WAIT).isEmpty(), mode + ": the tail is no hole");
                assertTrue(rig.inbox.drained());
            }
        }
    }

    @Test
    void goesByWhatWasHandedOutNotByWhatTheTargetAppliedSoNothingIsHandedTwice(@TempDir Path directory)
            throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            for (int end = 1; end <= 10; end++)
                rig.publish(end);
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), ends(rig.inbox.next(5, NO_WAIT)));
            // Handed out is not applied: the target has committed nothing. The reader goes on, and the
            // next read starts behind what was handed, not behind what was applied.
            rig.publish(11);
            assertEquals(List.of(6L, 7L, 8L, 9L, 10L), ends(rig.inbox.next(5, NO_WAIT)));
            rig.applied.set(10);
            assertEquals(List.of(11L), ends(rig.inbox.next(5, NO_WAIT)));
            rig.applied.set(11);
            assertTrue(rig.inbox.next(5, NO_WAIT).isEmpty(), "the tail is no hole");
            assertTrue(rig.inbox.drained());
        }
    }

    @Test
    void readsFromBehindWhatAReplayStraightOffTheSpoolApplied(@TempDir Path directory) throws Exception {
        // A resume replays the spool without the inbox (ADR-052) and moves applied past what this inbox
        // ever handed: the read starts there, and nothing of the replay comes twice.
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            for (int end = 1; end <= 4; end++)
                rig.publish(end);
            rig.applied.set(2);
            assertEquals(List.of(3L, 4L), ends(rig.inbox.next(16, NO_WAIT)));
            assertTrue(rig.inbox.drained());
        }
    }

    @Test
    void handsEveryCommandOnceInStreamOrderWhileTheReaderRunsAhead(@TempDir Path directory) throws Exception {
        int total = 20_000;
        // Segments of a quarter MiB: the stream is spread over a few, read through the cursor.
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE, 256L * 1024)) {
            List<Long> handed = Collections.synchronizedList(new ArrayList<>());
            AtomicReference<Throwable> failure = new AtomicReference<>();
            CountDownLatch quarter = new CountDownLatch(1);
            AtomicLong applied = rig.applied;
            Thread applier = new Thread(() -> {
                try {
                    // Held back until the reader is a quarter of the way, then taking uneven batches.
                    assertTrue(quarter.await(30, TimeUnit.SECONDS));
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
                    quarter.countDown();
            }
            applier.join(TimeUnit.SECONDS.toMillis(60));
            assertFalse(applier.isAlive(), "the applier is handed everything that was published");
            assertNull(failure.get());
            assertEquals(total, applied.get());
            // The source stream is contiguous, and so is what the applier is handed: across every
            // uneven batch and every stretch of the reader's lead, nothing twice and nothing left out.
            assertEquals(LongStream.rangeClosed(1, total).boxed().toList(), handed);
            assertTrue(rig.inbox.drained());
            rig.publish(total + 1);
            assertEquals(List.of((long) total + 1), ends(rig.inbox.next(16, NO_WAIT)));
        }
    }

    @Test
    void handsATransactionWholeToTheBatcherAndNothingTwiceWhileItsUnitIsUncommitted(@TempDir Path directory)
            throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            rig.publish("MULTI", 1);
            rig.publish(2);
            rig.publish(3);
            // The reader's finishing check reads this: the MULTI is published, its EXEC is not in yet.
            assertTrue(rig.inbox.insideTransaction());
            rig.publish("EXEC", 4);
            assertFalse(rig.inbox.insideTransaction());
            SourceExecutionBatcher batcher = new SourceExecutionBatcher();
            List<SourceTransactionAssembler.Unit> units = new ArrayList<>();
            units.addAll(batcher.accept(rig.inbox.next(2, NO_WAIT), rig.applied.get(), 2));
            assertTrue(batcher.hasOpenTransaction(), "the MULTI is in, its EXEC still in the spool");
            units.addAll(batcher.accept(rig.inbox.next(2, NO_WAIT), rig.applied.get(), 2));
            // Handed, but not applied: the unit is not committed yet. Nothing is handed twice while the
            // applier is busy with it, and an empty spool behind it is not taken for a hole.
            assertTrue(rig.inbox.next(2, NO_WAIT).isEmpty());
            assertTrue(rig.inbox.drained(), "everything handed; nothing of it twice");
            assertEquals(1, units.size());
            assertTrue(units.get(0).transaction());
            assertEquals(List.of(2L, 3L), ends(units.get(0).commands()));
            assertEquals(4, units.get(0).endOffset());
            assertDoesNotThrow(batcher::endOfInput);

            // The unit committed, and the reader goes on: from behind what was handed.
            rig.applied.set(4);
            rig.publish(5);
            assertEquals(List.of(5L), ends(rig.inbox.next(2, NO_WAIT)));
        }
    }

    @Test
    void handsACommandLargerThanAReplayBatchAlone(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            byte[] large = new byte[4 * (int) MIB];
            rig.publish("SET", List.of(ascii("SET"), ascii("large"), large), 0, 1);
            rig.publish(2);
            // Larger than a replay batch (64 KiB in this rig): alone in one, and never starving what
            // lies behind it.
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
            try (Rig rig = new Rig(forMode(directory, mode), mode)) {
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
            try (Rig rig = new Rig(forMode(directory, mode), mode, TWO_RECORD_SEGMENT_BYTES)) {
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
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            Taker taker = new Taker(rig.inbox);
            Thread waiting = taker.start();
            // Well short of the taker's five seconds: it comes back on the publish, not on its timeout.
            Thread.sleep(200);
            rig.publish(1);
            waiting.join(TimeUnit.SECONDS.toMillis(3));
            assertFalse(waiting.isAlive(), "woken by the publish");
            assertEquals(List.of(1L), taker.ends());
        }
    }

    @Test
    void handsWhatTheReaderPublishedWhileTheApplierReadTheSpoolOnTheNextCallWithoutWaiting(
            @TempDir Path directory) throws Exception {
        // The applier reads the spool without the lock, up to what was received when it looked. A
        // reader publishing right then wakes nobody - the applier is not waiting - and is not in that
        // batch. What it published is handed on the applier's next turn, at once: whether anything is
        // to hand is looked at under the lock the reader signals under, never waited out.
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            for (int end = 1; end <= 7; end++)
                rig.publish(end);
            assertEquals(List.of(1L, 2L, 3L, 4L), ends(rig.inbox.next(4, NO_WAIT)));
            Announcement duringRead = new Announcement(rig, 8);
            rig.announcement = duringRead;
            assertEquals(List.of(5L, 6L, 7L), ends(rig.inbox.next(16, FIVE_SECONDS)),
                    "up to what was received when the applier looked");
            duringRead.joined();
            assertFalse(rig.inbox.drained(), "8 is received, not handed out yet");
            assertEquals(List.of(8L), ends(rig.inbox.next(16, NO_WAIT)), "handed on the next turn, without a wait");
            assertTrue(rig.inbox.drained());
        }
    }

    @Test
    void followsTheStreamsTransactionState(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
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
    void isDrainedOnceEverythingReceivedIsHandedOut(@TempDir Path directory) throws Exception {
        // Drained is about the handover, not about the target: what the applier still has to write is
        // not waited for. The runners' finishing checks go by this.
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            assertTrue(rig.inbox.drained(), "nothing received");
            rig.publish(1);
            rig.publish(2);
            assertFalse(rig.inbox.drained(), "received, not handed out");
            assertEquals(List.of(1L), ends(rig.inbox.next(1, NO_WAIT)));
            assertFalse(rig.inbox.drained(), "one still to hand");
            rig.applied.set(1);
            assertFalse(rig.inbox.drained(), "the target's progress hands nothing out");
            assertEquals(List.of(2L), ends(rig.inbox.next(1, NO_WAIT)));
            assertTrue(rig.inbox.drained(), "everything handed, nothing of it applied");
            rig.publish(3);
            assertFalse(rig.inbox.drained(), "the reader goes on");
        }
    }

    @Test
    void refusesAReplayBatchThatCouldNotHandOutACommand(@TempDir Path directory) throws Exception {
        try (EncryptedSpool spool = new EncryptedSpool(directory, 7, null, new byte[32], SpoolEncryption.NONE,
                1024, LIMIT_BYTES)) {
            spool.prepare();
            AtomicLong offset = new AtomicLong();
            assertThrows(IllegalArgumentException.class, () -> new IncrementalInbox(spool, offset, offset::get, 0));
            IncrementalInbox inbox = new IncrementalInbox(spool, offset, offset::get, 1);
            assertThrows(IllegalArgumentException.class, () -> inbox.next(0, NO_WAIT));
        }
    }

    @Test
    void batchesByReplayBatchBytesAndHandsAnOversizedCommandAlone(@TempDir Path directory) throws Exception {
        try (EncryptedSpool spool = new EncryptedSpool(directory, 88, null, new byte[32], SpoolEncryption.NONE,
                1024 * 1024, LIMIT_BYTES)) {
            spool.prepare();
            AtomicLong received = new AtomicLong();
            AtomicLong applied = new AtomicLong();
            long batchMaxBytes = 1000;
            IncrementalInbox inbox = new IncrementalInbox(spool, received, applied::get, batchMaxBytes);
            // Two ~410-byte commands fit under 1000 bytes; the third pushes over -> cut at 2.
            byte[] medium = "x".repeat(380).getBytes(StandardCharsets.US_ASCII);
            byte[] oversized = "y".repeat(2500).getBytes(StandardCharsets.US_ASCII);
            inbox.publish(new ReplicationCommand("SET", List.of(ascii("SET"), ascii("k1"), medium), 0, 1));
            inbox.publish(new ReplicationCommand("SET", List.of(ascii("SET"), ascii("k2"), medium), 1, 2));
            inbox.publish(new ReplicationCommand("SET", List.of(ascii("SET"), ascii("k3"), medium), 2, 3));
            inbox.publish(new ReplicationCommand("SET", List.of(ascii("SET"), ascii("big"), oversized), 3, 4));
            inbox.publish(new ReplicationCommand("SET", List.of(ascii("SET"), ascii("k5"), ascii("v")), 4, 5));

            assertEquals(List.of(1L, 2L), ends(inbox.next(16, NO_WAIT)), "first two fit under 1000B");
            assertEquals(List.of(3L), ends(inbox.next(16, NO_WAIT)),
                    "third alone: the oversized fourth would not fit behind it");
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
    void theFsyncTimerWritesTheIndexBehindItsFlushSoTheLastNotesOfAnIdleTailAreKept(@TempDir Path directory)
            throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (Clocked clocked = new Clocked(forMode(directory, mode), mode)) {
                clocked.reading.set(0);
                Path sidecar = clocked.sidecar();
                clocked.publishExpiring(0, 1);
                // The reader's own snapshot is not due for five seconds, and no command follows: without
                // the timer the note would wait for a publish that may never come.
                assertFalse(Files.exists(sidecar), mode + ": not due from the reader");
                assertEquals(-1, clocked.spool.durableEndOffset(), mode + ": nothing flushed yet");

                clocked.spool.flushOnTimer();

                assertEquals(1, clocked.spool.durableEndOffset(), mode + ": flushed by the tick");
                assertArrayEquals(ReceiveTimeJournal.encode(new long[]{1, Clocked.T0}),
                        clocked.spool.readSidecar(IncrementalInbox.RECEIVE_TIMES_FILE),
                        mode + ": written behind the flush");

                // Nothing noted since: the next tick writes nothing.
                Files.delete(sidecar);
                clocked.spool.flushOnTimer();
                assertFalse(Files.exists(sidecar), mode + ": nothing new to write");

                // Within the five seconds the reader would have waited: as fresh as the data.
                clocked.epoch.set(Clocked.T0 + 1);
                clocked.publishExpiring(1, 2);
                clocked.spool.flushOnTimer();
                assertArrayEquals(ReceiveTimeJournal.encode(new long[]{1, Clocked.T0, 2, Clocked.T0 + 1}),
                        clocked.spool.readSidecar(IncrementalInbox.RECEIVE_TIMES_FILE),
                        mode + ": as fresh as the data");

                // Behind the closing nothing is written: the last, pinned write stands.
                clocked.epoch.set(Clocked.T0 + 2);
                clocked.publishExpiring(2, 3);
                clocked.inbox.close();
                byte[] pinned = Files.readAllBytes(sidecar);
                clocked.spool.flushOnTimer();
                assertArrayEquals(pinned, Files.readAllBytes(sidecar),
                        mode + ": closed, nothing behind the pinned write");

                // The crash behind that tick: the sidecar held every note there was.
                clocked.reopen(true);
                assertEquals(3, clocked.spool.durableEndOffset(), mode.name());
                assertEquals(Clocked.T0 + 2, clocked.inbox.sourceTimeMillis(3), mode.name());
                assertTrue(clocked.journalFailures.isEmpty(), mode.name());
            }
        }
    }

    @Test
    void aSnapshotThatCouldNotBeWrittenIsTriedAgainBehindTheNextFlushAndPinnedAtClose(@TempDir Path directory)
            throws Exception {
        try (Clocked clocked = new Clocked(directory)) {
            clocked.reading.set(0);
            Path sidecar = clocked.sidecar();
            // The temporary file the sidecar is written through is in the way.
            Path inTheWay = clocked.spool.directory().resolve(IncrementalInbox.RECEIVE_TIMES_FILE + ".tmp");
            Files.createDirectory(inTheWay);
            clocked.publishExpiring(0, 1);
            clocked.spool.flushOnTimer();

            assertEquals(List.of(1L), clocked.journalFailures, "counted, never thrown");
            assertFalse(Files.exists(sidecar), "not written");

            // The notes stayed unwritten: the next flush tries again.
            Files.delete(inTheWay);
            clocked.spool.flushOnTimer();
            assertArrayEquals(ReceiveTimeJournal.encode(new long[]{1, Clocked.T0}), Files.readAllBytes(sidecar));
            assertEquals(List.of(1L), clocked.journalFailures, "counted once");

            // The reader's own snapshot, due, fails the same way; the closing writes what is still unwritten.
            Files.createDirectory(inTheWay);
            clocked.epoch.set(Clocked.T0 + 1);
            clocked.publishExpiring(1, 2);
            clocked.nanos.set(TimeUnit.SECONDS.toNanos(10));
            clocked.publishExpiring(2, 3);
            assertEquals(List.of(1L, 1L), clocked.journalFailures);
            Files.delete(inTheWay);
            clocked.inbox.close();
            assertArrayEquals(ReceiveTimeJournal.encode(new long[]{1, Clocked.T0, 2, Clocked.T0 + 1, 3,
                    Clocked.T0 + 1}), Files.readAllBytes(sidecar));
        }
    }

    @Test
    void aCommandWhoseNoteDiedWithTheProcessIsDatedByTheLastAppendNotByTheClockAtTheRestart(
            @TempDir Path directory) throws Exception {
        try (Clocked clocked = crashedAfterNotes(directory, Clocked.T0 + 4)) {
            assertEquals(4, clocked.spool.durableEndOffset());
            assertEquals(Clocked.T0 + 4, clocked.spool.lastAppendMillis());
            clocked.epoch.set(Clocked.T0 + 15_000);
            assertEquals(Clocked.T0, clocked.inbox.sourceTimeMillis(1), "kept: its own note");
            assertEquals(Clocked.T0 + 1, clocked.inbox.sourceTimeMillis(2), "kept: its own note");
            assertEquals(Clocked.T0 + 4, clocked.inbox.sourceTimeMillis(3),
                    "lost: the last append, a second late — not the clock at the restart, twelve seconds late");
            assertEquals(Clocked.T0 + 4, clocked.inbox.sourceTimeMillis(4), "lost: the last append, its own time");
            // Beyond the durable end the source sends its stream again, noted by the reader behind the restart.
            clocked.epoch.set(Clocked.T0 + 16_000);
            clocked.publishExpiring(4, 5);
            assertEquals(Clocked.T0 + 16_000, clocked.inbox.sourceTimeMillis(5));
            // Whose notes are no date for the lost stretch.
            assertEquals(Clocked.T0 + 4, clocked.inbox.sourceTimeMillis(3));
            assertEquals(Clocked.T0 + 4, clocked.inbox.sourceTimeMillis(4));
            // Nor for anything else the process before spooled: only what lies beyond its newest kept note.
            clocked.epoch.set(Clocked.T0 + 17_000);
            assertEquals(Clocked.T0 + 17_000, clocked.inbox.sourceTimeMillis(6), "newer than every note: now");
        }
    }

    @Test
    void theLostStretchIsDatedNoLaterThanTheClockNowAndNoEarlierThanTheNewestKeptNote(@TempDir Path directory)
            throws Exception {
        // The segments' time later than any clock, as of a directory copied without its times: the clock now.
        try (Clocked clocked = crashedAfterNotes(Files.createDirectories(directory.resolve("later")),
                Clocked.T0 + 3_600_000)) {
            clocked.epoch.set(Clocked.T0 + 15_000);
            assertEquals(Clocked.T0 + 15_000, clocked.inbox.sourceTimeMillis(3), "no later than now");
            assertEquals(Clocked.T0 + 15_000, clocked.inbox.sourceTimeMillis(4));
        }
        // Their time earlier than the newest kept note, the clocks apart: that note.
        try (Clocked clocked = crashedAfterNotes(Files.createDirectories(directory.resolve("earlier")),
                Clocked.T0 - 1)) {
            clocked.epoch.set(Clocked.T0 + 15_000);
            assertEquals(Clocked.T0 + 1, clocked.inbox.sourceTimeMillis(3), "no earlier than the newest note");
            assertEquals(Clocked.T0 + 1, clocked.inbox.sourceTimeMillis(4));
        }
        // No reading of the source's clock at the lookup: nothing, as of any note.
        try (Clocked clocked = crashedAfterNotes(Files.createDirectories(directory.resolve("unread")),
                Clocked.T0 + 4)) {
            clocked.reading.set(SourceOffsetWatermark.NO_READING);
            assertEquals(-1, clocked.inbox.sourceTimeMillis(3));
        }
    }

    @Test
    void withoutAnIndexTheCommandsOfTheProcessBeforeAreDatedByItsLastAppend(@TempDir Path directory)
            throws Exception {
        try (Clocked clocked = new Clocked(directory)) {
            clocked.reading.set(0);
            // Noted in memory only: the process died before any write of the index.
            clocked.publishExpiring(0, 1);
            clocked.epoch.set(Clocked.T0 + 1);
            clocked.publishExpiring(1, 2);
            assertFalse(Files.exists(clocked.sidecar()));
            clocked.lastAppendAt(Clocked.T0 + 1);
            clocked.reopen(true);

            clocked.reading.set(SourceOffsetWatermark.NO_READING);
            assertEquals(-1, clocked.inbox.sourceTimeMillis(2), "no reading yet: nothing");
            clocked.reading.set(0);
            clocked.epoch.set(Clocked.T0 + 15_000);
            assertEquals(Clocked.T0 + 1, clocked.inbox.sourceTimeMillis(1), "no index, no note of its own");
            assertEquals(Clocked.T0 + 1, clocked.inbox.sourceTimeMillis(2));
            // Beyond what the spool holds durably, with nothing noted: as before.
            assertEquals(-1, clocked.inbox.sourceTimeMillis(3));
        }
    }

    @Test
    void aStreamThatStartsOverDropsTheLostStretch(@TempDir Path directory) throws Exception {
        try (Clocked clocked = crashedAfterNotes(directory, Clocked.T0 + 4)) {
            clocked.epoch.set(Clocked.T0 + 15_000);
            assertEquals(Clocked.T0 + 4, clocked.inbox.sourceTimeMillis(3));
            // The source sends the stream again from further back: everything from there is noted anew.
            clocked.publishExpiring(0, 1);
            assertEquals(Clocked.T0 + 15_000, clocked.inbox.sourceTimeMillis(1), "noted anew, at the resend");
            assertEquals(Clocked.T0 + 15_000, clocked.inbox.sourceTimeMillis(3),
                    "no longer dated by the previous owner: the clock now, as of anything unnoted");
        }
    }

    /**
     * Commands 1 and 2 noted and written behind a flush, 3 and 4 noted in memory only; the segments
     * stamped with {@code lastAppend}; the process after started over the image of a kill -9.
     */
    private static Clocked crashedAfterNotes(Path directory, long lastAppend) throws IOException {
        Clocked clocked = new Clocked(directory);
        clocked.reading.set(0);
        clocked.publishExpiring(0, 1);
        clocked.epoch.set(Clocked.T0 + 1);
        clocked.publishExpiring(1, 2);
        clocked.spool.flushOnTimer();
        clocked.epoch.set(Clocked.T0 + 3);
        clocked.publishExpiring(2, 3);
        clocked.epoch.set(Clocked.T0 + 4);
        clocked.publishExpiring(3, 4);
        clocked.lastAppendAt(lastAppend);
        clocked.reopen(true);
        return clocked;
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

    // ---- ADR-055: the memory phase ----

    @Test
    void leavesTheDiskForThePoolOnceTheApplierHasCaughtUpAndNeverGoesBack(@TempDir Path directory)
            throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            MemoryInboxPool pool = rig.enableMemory(4L * MIB, 4);
            for (int end = 1; end <= 5; end++)
                rig.publish(end);
            long onDisk = rig.spool.bytes();
            assertTrue(onDisk > 0);
            // Not yet: five bytes of stream stand behind the applier, more than the switch allows.
            assertEquals(-1, rig.inbox.switchToMemory());
            assertFalse(rig.inbox.inMemoryPhase());
            assertEquals(-1, rig.inbox.splitOffset());
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), ends(rig.inbox.next(16, NO_WAIT)));
            assertEquals(0, rig.inbox.lagBytes(), "handed out counts as caught up");

            long split = rig.inbox.switchToMemory();
            assertEquals(5, split);
            assertTrue(rig.inbox.inMemoryPhase());
            assertEquals(5, rig.inbox.splitOffset());

            // Behind the switch point nothing reaches the disk, and everything is handed out all the
            // same, in order: the two sources meet at the point without a gap or a repeat.
            for (int end = 6; end <= 10; end++)
                rig.publish(end);
            assertEquals(onDisk, rig.spool.bytes(), "the spool takes nothing more");
            assertEquals(5, rig.inbox.lagBytes());
            assertEquals(List.of(6L, 7L, 8L), ends(rig.inbox.next(3, NO_WAIT)));
            assertEquals(List.of(9L, 10L), ends(rig.inbox.next(3, NO_WAIT)));
            assertTrue(rig.inbox.drained());
            assertEquals(0, pool.usedBytes(), "handed out is released");
            // Once only.
            assertEquals(-1, rig.inbox.switchToMemory());
            assertTrue(rig.inbox.inMemoryPhase());
            assertEquals(5, rig.inbox.splitOffset());
        }
    }

    @Test
    void withoutAPoolTheInboxStaysOnTheDisk(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            rig.publish(1);
            long onDisk = rig.spool.bytes();
            assertEquals(-1, rig.inbox.switchToMemory(), "a SPOOL task never leaves the disk");
            assertFalse(rig.inbox.inMemoryPhase());
            rig.publish(2);
            assertTrue(rig.spool.bytes() > onDisk, "a SPOOL task writes on");
            assertEquals(List.of(1L, 2L), ends(rig.inbox.next(16, NO_WAIT)));
        }
    }

    @Test
    void neverSwitchesWhileTheStreamStandsInsideATransaction(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            rig.enableMemory(4L * MIB, 1024);
            rig.publish("MULTI", 1);
            rig.publish("SET", 2);
            assertTrue(rig.inbox.insideTransaction());
            assertEquals(-1, rig.inbox.switchToMemory(), "a MULTI is never split between the disk and the queue");
            // The applier was handed the MULTI and its command, and applied nothing: no switch either.
            assertEquals(List.of(1L, 2L), ends(rig.inbox.next(16, NO_WAIT)));
            assertEquals(0, rig.inbox.lagBytes());
            assertEquals(-1, rig.inbox.switchToMemory());

            rig.publish("EXEC", 3);
            assertFalse(rig.inbox.insideTransaction());
            assertEquals(3, rig.inbox.switchToMemory());
            // The EXEC closes the transaction on the disk; what follows it is queued.
            rig.publish("SET", 4);
            assertEquals(List.of(3L), ends(rig.inbox.next(16, NO_WAIT)));
            assertEquals(List.of(4L), ends(rig.inbox.next(16, NO_WAIT)));
        }
    }

    @Test
    void theBatchThatCrossesTheSwitchPointIsTheSpoolsAlone(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            rig.enableMemory(4L * MIB, 1024);
            for (int end = 1; end <= 5; end++)
                rig.publish(end);
            assertEquals(5, rig.inbox.switchToMemory());
            for (int end = 6; end <= 10; end++)
                rig.publish(end);
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), ends(rig.inbox.next(16, NO_WAIT)));
            List<ReplicationCommand> fromMemory = rig.inbox.next(16, NO_WAIT);
            assertEquals(List.of(6L, 7L, 8L, 9L, 10L), ends(fromMemory));
            assertEquals(List.of("k6", "k7", "k8", "k9", "k10"), labels(fromMemory), "round trip from the queue");
            assertTrue(rig.inbox.drained());
        }
    }

    @Test
    void theQueuedCommandsFollowTheSpoolsBatchRules(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            rig.enableMemory(4L * MIB, 1024);
            rig.publish(1);
            assertEquals(1, rig.inbox.switchToMemory());
            assertEquals(List.of(1L), ends(rig.inbox.next(16, NO_WAIT)), "the spool's, ahead of the queue");
            // Larger than the rig's 64 KiB read: alone, as from the spool.
            rig.publish("SET", List.of(ascii("SET"), ascii("k2"), new byte[70 * 1024]), 1, 2);
            rig.publish(3);
            rig.publish(4);
            assertEquals(List.of(2L), ends(rig.inbox.next(16, NO_WAIT)));
            assertEquals(List.of(3L, 4L), ends(rig.inbox.next(16, NO_WAIT)));
            // By count.
            for (int end = 5; end <= 7; end++)
                rig.publish(end);
            assertEquals(List.of(5L, 6L), ends(rig.inbox.next(2, NO_WAIT)));
            assertEquals(List.of(7L), ends(rig.inbox.next(2, NO_WAIT)));
            assertTrue(rig.inbox.next(2, NO_WAIT).isEmpty(), "the tail is no hole");
        }
    }

    @Test
    void theQueuedCommandsAreCountedAgainstThePoolAndReleasedWhenHandedOut(@TempDir Path directory)
            throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            MemoryInboxPool pool = rig.enableMemory(4L * MIB, 1024);
            rig.publish(1);
            assertEquals(1, rig.inbox.switchToMemory());
            assertEquals(List.of(1L), ends(rig.inbox.next(16, NO_WAIT)));
            long each = MemoryInboxPool.retainedBytes(command(ascii("v")));
            for (int end = 2; end <= 4; end++)
                rig.publish("SET", List.of(ascii("SET"), ascii("k"), ascii("v")), end - 1, end);
            assertEquals(3 * each, pool.usedBytes());
            assertFalse(pool.full());
            assertEquals(List.of(2L, 3L, 4L), ends(rig.inbox.next(16, NO_WAIT)));
            assertEquals(0, pool.usedBytes());
        }
    }

    @Test
    void onePoolForEveryChannelOfTheTask(@TempDir Path directory) throws Exception {
        long each = MemoryInboxPool.retainedBytes(command(ascii("v")));
        // Six commands' worth: both channels' queues together fill it, one channel's is half.
        MemoryInboxPool pool = new MemoryInboxPool(6 * each);
        try (Rig hot = new Rig(Files.createDirectories(directory.resolve("hot")), SpoolEncryption.NONE);
                Rig cold = new Rig(Files.createDirectories(directory.resolve("cold")), SpoolEncryption.NONE)) {
            hot.useMemory(pool, 1024);
            cold.useMemory(pool, 1024);
            hot.publish(1);
            cold.publish(1);
            assertEquals(1, hot.inbox.switchToMemory());
            assertEquals(1, cold.inbox.switchToMemory());
            assertEquals(List.of(1L), ends(hot.inbox.next(16, NO_WAIT)));
            assertEquals(List.of(1L), ends(cold.inbox.next(16, NO_WAIT)));
            for (int end = 2; end <= 4; end++) {
                hot.publish("SET", List.of(ascii("SET"), ascii("k"), ascii("v")), end - 1, end);
                cold.publish("SET", List.of(ascii("SET"), ascii("k"), ascii("v")), end - 1, end);
            }
            assertEquals(6 * each, pool.usedBytes(), "the channels' queues are counted together");
            assertTrue(pool.full());
            assertFalse(pool.hasRoomToResume());
            // What one channel's applier takes out is room for the other channel's reader.
            hot.inbox.next(16, NO_WAIT);
            assertEquals(3 * each, pool.usedBytes());
            assertFalse(pool.full());
            assertTrue(pool.hasRoomToResume());
        }
    }

    @Test
    void drainedIsAboutTheHandoverInTheMemoryPhaseToo(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            rig.enableMemory(4L * MIB, 1024);
            rig.publish(1);
            assertEquals(1, rig.inbox.switchToMemory());
            assertEquals(List.of(1L), ends(rig.inbox.next(16, NO_WAIT)));
            assertTrue(rig.inbox.drained(), "nothing received behind the switch point");
            for (int end = 2; end <= 4; end++)
                rig.publish(end);
            assertFalse(rig.inbox.drained());
            assertEquals(List.of(2L, 3L, 4L), ends(rig.inbox.next(16, NO_WAIT)));
            assertTrue(rig.inbox.drained(), "handed out is not applied: drained is about the handover");
        }
    }

    @Test
    void aPublishedCommandTheQueueDoesNotHoldIsAHoleNotAQuietMoment(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            rig.enableMemory(4L * MIB, 1024);
            rig.publish(1);
            assertEquals(1, rig.inbox.switchToMemory());
            assertEquals(List.of(1L), ends(rig.inbox.next(16, NO_WAIT)));
            rig.publish(2);
            rig.publish(3);
            // What no reader does: the queue loses what was published behind the switch point.
            ((java.util.ArrayDeque<ReplicationCommand>) org.springframework.test.util.ReflectionTestUtils
                    .getField(rig.inbox, "memory")).clear();
            SyncBlockedException hole = assertThrows(SyncBlockedException.class,
                    () -> rig.inbox.next(16, NO_WAIT));
            assertEquals("BLOCKED_REQUIRES_FULL_RESYNC", hole.reason());
            assertTrue(hole.getMessage().contains("the memory buffer is missing the commands between offsets 1 and 3"),
                    hole.getMessage());
        }
    }

    @Test
    void closingDropsTheQueueBackToThePool(@TempDir Path directory) throws Exception {
        try (Rig rig = new Rig(directory, SpoolEncryption.NONE)) {
            MemoryInboxPool pool = rig.enableMemory(4L * MIB, 1024);
            rig.publish(1);
            assertEquals(1, rig.inbox.switchToMemory());
            for (int end = 2; end <= 4; end++)
                rig.publish(end);
            assertTrue(pool.usedBytes() > 0);
            rig.inbox.close();
            assertEquals(0, pool.usedBytes(), "the queue's commands are the source's to send again");
            assertTrue(rig.inbox.inMemoryPhase());
        }
    }

    @Test
    void theIndexIsWrittenFromTheSpoolPhaseOnlyAndPinnedAtCloseFromEither(@TempDir Path directory)
            throws Exception {
        try (Clocked clocked = new Clocked(directory)) {
            clocked.reading.set(0);
            clocked.inbox.enableMemoryPhase(new MemoryInboxPool(4L * MIB), 1024);
            clocked.nanos.set(TimeUnit.SECONDS.toNanos(6));
            clocked.publishExpiring(0, 1);
            byte[] written = clocked.spool.readSidecar(IncrementalInbox.RECEIVE_TIMES_FILE);
            assertNotNull(written, "noted at 6 s, written: the interval is over");
            clocked.nanos.set(TimeUnit.SECONDS.toNanos(7));
            clocked.epoch.set(Clocked.T0 + 7_000);
            clocked.publishExpiring(1, 2); // noted; not due yet

            // Behind the switch point nothing new reaches the disk: the timer's flushes and a publish
            // have nothing to date.
            assertEquals(2, clocked.inbox.switchToMemory());
            clocked.nanos.set(TimeUnit.SECONDS.toNanos(20));
            clocked.epoch.set(Clocked.T0 + 20_000);
            clocked.publishExpiring(2, 3);
            assertEquals(Clocked.T0 + 20_000, clocked.inbox.sourceTimeMillis(3),
                    "noted all the same: a command's time is looked up by offset");
            assertArrayEquals(written, clocked.spool.readSidecar(IncrementalInbox.RECEIVE_TIMES_FILE),
                    "not written behind a publish of the memory phase");
            clocked.spool.flushOnTimer();
            assertArrayEquals(written, clocked.spool.readSidecar(IncrementalInbox.RECEIVE_TIMES_FILE),
                    "nor behind the timer's flush");

            // Pinned at close, from the memory phase too: the spool's tail behind the switch point,
            // not applied, is dated by it at the next start; the queue's commands are the source's to
            // send again, and noted anew.
            clocked.inbox.close();
            clocked.reopen();
            assertEquals(Clocked.T0 + 7_000, clocked.inbox.sourceTimeMillis(2));
            assertEquals(2, clocked.spool.durableEndOffset(), "two commands on the disk; the third never");
        }
    }

    private static ReplicationCommand command(byte[] value) {
        return new ReplicationCommand("SET", List.of(ascii("SET"), ascii("k"), value), 0, 1);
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
            EncryptedSpool spool = new EncryptedSpool(dataDirectory, 7, null, new byte[32], mode, 1024L * MIB,
                    64L * MIB);
            // Neither the timer's interval nor the batch rule bites: a test ticks the timer by hand.
            spool.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE);
            return spool;
        }

        /** What the process after finds: the spool closed and reopened over the same directory, the index read. */
        void reopen() throws IOException {
            reopen(false);
        }

        /**
         * {@code crash}: the image a kill -9 leaves — no clean-close marker, so the next start checks
         * the tail, and whatever notes were not written to the sidecar are gone with the process.
         */
        void reopen(boolean crash) throws IOException {
            spool.close();
            if (crash)
                Files.deleteIfExists(spool.directory().resolve(".clean"));
            spool = openSpool();
            spool.prepare();
            inbox = newInbox();
            inbox.load();
        }

        /** Stamps the segments with the time of the previous owner's last append, as the kernel does. */
        void lastAppendAt(long millis) throws IOException {
            try (var paths = Files.list(spool.directory())) {
                for (Path path : paths.filter(file -> file.getFileName().toString().startsWith("commands-"))
                        .toList())
                    Files.setLastModifiedTime(path, FileTime.fromMillis(millis));
            }
        }

        IncrementalInbox newInbox() {
            return new IncrementalInbox(spool, new AtomicLong(), applied::get, 1024L * MIB, on::get, reading::get,
                    count -> journalFailures.add(count), nanos::get, epoch::get);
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

    /** A spool in its own directory with the inbox over it. */
    private static final class Rig implements AutoCloseable {
        /** Received and applied start at the same offset: nothing of the stream is in yet. */
        final AtomicLong received = new AtomicLong();
        final AtomicLong applied = new AtomicLong();
        final EncryptedSpool spool;
        final IncrementalInbox inbox;
        /** The announcement the applier's next reading of {@code applied} queues up behind it. */
        volatile Announcement announcement;

        Rig(Path directory, SpoolEncryption mode) throws IOException {
            this(directory, mode, 1024L * MIB);
        }

        /** {@code segmentBytes} is small where the test wants the stream spread over many segments. */
        Rig(Path directory, SpoolEncryption mode, long segmentBytes) throws IOException {
            spool = new EncryptedSpool(directory, 7, null, new byte[32], mode, segmentBytes, 64L * MIB);
            spool.prepare();
            // A replay batch of 64 KiB: a command larger than that is handed alone.
            inbox = new IncrementalInbox(spool, received, this::appliedOffset, 64L * 1024);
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

        /**
         * A MEMORY task's inbox (ADR-055): a pool of its own of {@code budgetBytes}, switched below
         * {@code switchBytes}.
         */
        MemoryInboxPool enableMemory(long budgetBytes, long switchBytes) {
            MemoryInboxPool pool = new MemoryInboxPool(budgetBytes);
            useMemory(pool, switchBytes);
            return pool;
        }

        /** As {@link #enableMemory}, over a pool the task's channels share. */
        void useMemory(MemoryInboxPool pool, long switchBytes) {
            inbox.enableMemoryPhase(pool, switchBytes);
        }

        @Override
        public void close() {
            spool.close();
        }
    }
}
