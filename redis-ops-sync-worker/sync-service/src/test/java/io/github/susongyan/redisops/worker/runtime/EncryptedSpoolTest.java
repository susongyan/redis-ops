package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.PushbackInputStream;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

import static org.junit.jupiter.api.Assertions.*;

class EncryptedSpoolTest {
    /** A segment of this size holds exactly two of {@link #sized(long, long)}, plaintext or sealed. */
    private static final long TWO_RECORD_SEGMENT_BYTES = 1024;
    private static final long LIMIT_BYTES = 16L * 1024 * 1024;
    private static final byte[] KEY = new byte[32];
    private static final List<SpoolEncryption> MODES = List.of(SpoolEncryption.NONE, SpoolEncryption.AES_GCM);

    @Test
    void recordReadBudgetAppliesToReplayAndToInheritedSegmentsOnly(@TempDir Path path) throws Exception {
        byte[] key = new byte[32];
        try (EncryptedSpool writer = new EncryptedSpool(path, 78, key, 1024, 1024 * 1024)) {
            writer.prepare();
            for (int i = 1; i <= 30; i++)
                writer.append(command("INCR", "counter", i, i)); // eleven to a segment: 1-11 and 12-22 closed
            writer.limitCommandRecordReads(32);
            assertThrows(RespProtocolException.class,
                    () -> writer.forEachCommandAfter(0, command -> fail("must reject before delivery")));
            // The segments this run closed are known from memory: not one byte of them is read.
            writer.flushDurable();
            writer.pruneCommandsThrough(22);
            assertEquals(List.of("commands-00000002.seg"), segments(writer.directory()));
        }
        try (EncryptedSpool reader = new EncryptedSpool(path, 78, key, 1024, 1024 * 1024)) {
            reader.prepare();
            reader.limitCommandRecordReads(32);
            // What an earlier run left is read once - under the same budget.
            assertThrows(RespProtocolException.class, () -> reader.pruneCommandsThrough(30));
            assertEquals(List.of("commands-00000002.seg"), segments(reader.directory()));
        }
    }

    @Test
    void pruneDeletesClosedSegmentsFromTheTailCache(@TempDir Path path) throws Exception {
        try (EncryptedSpool spool = plain(path, 31)) {
            spool.prepare();
            for (int i = 1; i <= 7; i++)
                spool.append(sized(i, i)); // two to a segment: 1-2, 3-4 and 5-6 closed, 7 active
            long first = recordBytes(spool.directory(), "commands-00000000.pseg");
            assertEquals(first, recordBytes(spool.directory(), "commands-00000002.pseg"));
            assertEquals(3 * first + first / 2, spool.bytes(), "every record on disk is on the books");
            spool.flushDurable();
            spool.pruneCommandsThrough(4);
            assertEquals(List.of("commands-00000002.pseg", "commands-00000003.pseg"), segments(spool.directory()));
            assertEquals(first / 2 * 3, spool.bytes(), "a deleted segment comes off by what it added");
        }
    }

    @Test
    void pruneKeepsASegmentWhoseTailIsBeyondTheCursor(@TempDir Path path) throws Exception {
        Clock clock = new Clock();
        try (EncryptedSpool spool = plain(path, 32)) {
            spool.nanoTime = clock;
            spool.prepare();
            for (int i = 1; i <= 7; i++)
                spool.append(sized(i, i));
            spool.flushDurable();
            spool.pruneCommandsThrough(3); // 1-2 go; 3-4 and 5-6 stay, their tails are past the cursor
            assertEquals(List.of("commands-00000001.pseg", "commands-00000002.pseg", "commands-00000003.pseg"),
                    segments(spool.directory()));
            clock.tick();
            spool.pruneCommandsThrough(3);
            assertEquals(3, segments(spool.directory()).size(), "still past the cursor: still there");
            clock.tick();
            spool.pruneCommandsThrough(4); // the tail exactly
            assertEquals(List.of("commands-00000002.pseg", "commands-00000003.pseg"), segments(spool.directory()));
        }
    }

    @Test
    void pruneScansSegmentsWrittenByAnotherProcessOnce(@TempDir Path path) throws Exception {
        try (EncryptedSpool writer = plain(path, 33)) {
            writer.prepare();
            for (int i = 1; i <= 6; i++)
                writer.append(sized(i, i));
        }
        Clock clock = new Clock();
        try (EncryptedSpool spool = plain(path, 33)) {
            spool.nanoTime = clock;
            spool.prepare();
            spool.append(sized(7, 7)); // this run starts a segment of its own, number 3
            long first = Files.size(spool.directory().resolve("commands-00000000.pseg"));
            Path second = spool.directory().resolve("commands-00000001.pseg");
            long secondBytes = Files.size(second);
            long before = spool.bytes();
            // The earlier segments are read once, headers only: 1-2 go; 3-4 and 5-6 stay, remembered.
            spool.flushDurable();
            spool.pruneCommandsThrough(2);
            assertEquals(List.of("commands-00000001.pseg", "commands-00000002.pseg", "commands-00000003.pseg"),
                    segments(spool.directory()));
            assertEquals(before - first, spool.bytes());
            // What would fail a second read of 3-4. Its tail is known: it is not read.
            Files.write(second, new byte[]{9, 9, 9}, StandardOpenOption.APPEND);
            clock.tick();
            spool.flushDurable();
            spool.pruneCommandsThrough(4);
            assertEquals(List.of("commands-00000002.pseg", "commands-00000003.pseg"), segments(spool.directory()));
            assertEquals(before - first - secondBytes, spool.bytes());
        }
    }

    @Test
    void pruneRunsAtMostOncePerInterval(@TempDir Path path) throws Exception {
        Clock clock = new Clock();
        try (EncryptedSpool spool = plain(path, 34)) {
            spool.nanoTime = clock;
            spool.prepare();
            for (int i = 1; i <= 7; i++)
                spool.append(sized(i, i));
            spool.flushDurable();
            spool.pruneCommandsThrough(4);
            assertEquals(List.of("commands-00000002.pseg", "commands-00000003.pseg"), segments(spool.directory()));
            spool.append(sized(8, 8)); // 7-8 are closed now, behind the cursor
            spool.pruneCommandsThrough(8); // the clock has not moved: nothing happens
            assertEquals(List.of("commands-00000002.pseg", "commands-00000003.pseg"), segments(spool.directory()));
            clock.tick();
            spool.flushDurable();
            spool.pruneCommandsThrough(8);
            assertEquals(List.of("commands-00000003.pseg"), segments(spool.directory()));
        }
    }

    @Test
    void pressureFreesOnlyConfirmedSealedSegmentsBetweenDirectoryScans(@TempDir Path path) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (EncryptedSpool spool = new EncryptedSpool(forMode(path, mode), 39, KEY, mode,
                    TWO_RECORD_SEGMENT_BYTES, 2 * TWO_RECORD_SEGMENT_BYTES)) {
                spool.nanoTime = new Clock();
                spool.prepare();
                spool.pruneCommandsThrough(0);
                for (int i = 1; i <= 4; i++)
                    spool.append(sized(i, i));
                long held = spool.bytes();
                spool.flushDurable();
                spool.pruneCommandsThrough(1);
                assertEquals(held, spool.bytes(), "only half of the first segment was confirmed");
                // Twenty rotations at the same instant. Waiting for the next scan would block append #5.
                for (int end = 2; end <= 40; end += 2) {
                    spool.flushDurable();
                    spool.pruneCommandsThrough(end);
                    assertEquals(held / 2, spool.bytes());
                    spool.append(sized(end + 3, end + 3));
                    spool.append(sized(end + 4, end + 4));
                }
                spool.flushDurable();
                spool.pruneCommandsThrough(44);
                assertEquals(held / 2, spool.bytes(), "the active segment must remain");
                spool.sealActiveSegment();
                spool.flushDurable();
                spool.pruneCommandsThrough(44);
                assertEquals(0, spool.bytes(), "the same cursor now covers a newly sealed segment");
                assertEquals(1, spool.pruneDirectoryScans);
                assertTrue(segments(spool.directory()).isEmpty());
            }
        }
    }

    @Test
    void pressureReusesTheValidatedInheritedPathAcrossEncryptionChanges(@TempDir Path path) throws Exception {
        try (EncryptedSpool writer = plain(path, 40)) {
            writer.prepare();
            for (int i = 1; i <= 4; i++)
                writer.append(sized(i, i));
        }
        try (EncryptedSpool spool = new EncryptedSpool(path, 40, KEY, SpoolEncryption.AES_GCM,
                TWO_RECORD_SEGMENT_BYTES, 2 * TWO_RECORD_SEGMENT_BYTES)) {
            spool.nanoTime = new Clock();
            spool.prepare();
            spool.pruneCommandsThrough(0);
            spool.limitCommandRecordReads(32); // a second read of the inherited records would fail
            spool.flushDurable();
            spool.pruneCommandsThrough(2);
            assertEquals(List.of("commands-00000001.pseg"), segments(spool.directory()));
            assertEquals(Files.size(spool.directory().resolve("commands-00000001.pseg")), spool.bytes());
            assertEquals(1, spool.pruneDirectoryScans);
        }
    }

    @Test
    void aSealedActiveSegmentGivesItsSpaceBackOnceApplied(@TempDir Path path) throws Exception {
        for (SpoolEncryption mode : MODES) {
            Path directory = forMode(path, mode);
            Clock clock = new Clock();
            try (EncryptedSpool spool = spool(directory, 35, mode)) {
                spool.nanoTime = clock;
                spool.prepare();
                for (int i = 1; i <= 5; i++)
                    spool.append(sized(i, i)); // two to a segment: 1-2 and 3-4 closed, 5 active
                long held = spool.bytes();
                // What a reader waiting on the spool limit does: the active segment is left behind as a
                // rotation leaves one - whole, on disk, and known from memory.
                spool.sealActiveSegment();
                awaitDurable(spool, 5);
                assertEquals(held, spool.bytes(), mode.name() + ": sealing alone frees nothing");
                spool.flushDurable();
                spool.pruneCommandsThrough(4);
                assertEquals(List.of(segmentName(mode, 2)), segments(spool.directory()),
                        mode.name() + ": past the cursor, it stays until it is applied");
                clock.tick();
                spool.flushDurable();
                spool.pruneCommandsThrough(5);
                assertEquals(List.of(), segments(spool.directory()),
                        mode.name() + ": applied through its last record, its space is back");
                assertEquals(0, spool.bytes(), mode.name());
                // The next append opens a fresh segment: the seal left nothing empty behind.
                spool.append(sized(6, 6));
                assertEquals(List.of(segmentName(mode, 3)), segments(spool.directory()), mode.name());
                assertEquals(List.of(6L), ends(drain(spool, new EncryptedSpool.ReplayCursor(), 5, 6, 100, 1 << 20)));
            }
        }
    }

    @Test
    void sealingWithNothingToSealChangesNothing(@TempDir Path path) throws Exception {
        try (EncryptedSpool spool = plain(path, 36)) {
            spool.prepare();
            spool.sealActiveSegment(); // nothing appended yet: not even a segment is opened
            assertEquals(List.of(), segments(spool.directory()));
            spool.append(sized(1, 1));
            spool.sealActiveSegment();
            spool.sealActiveSegment(); // nothing appended since: nothing to close again
            spool.append(sized(2, 2)); // a fresh segment behind the sealed one
            assertEquals(List.of("commands-00000000.pseg", "commands-00000001.pseg"), segments(spool.directory()));
            assertEquals(List.of(1L, 2L), ends(drain(spool, new EncryptedSpool.ReplayCursor(), 0, 2, 100, 1 << 20)));
        }
        // Sealed and then closed is a clean close all the same; nothing to seal behind a close.
        EncryptedSpool closed = plain(path, 36);
        closed.prepare();
        closed.append(sized(3, 3));
        closed.sealActiveSegment();
        closed.close();
        assertDoesNotThrow(closed::sealActiveSegment);
        try (EncryptedSpool reopened = plain(path, 36)) {
            reopened.prepare();
            assertEquals(3, reopened.durableEndOffset());
        }
    }

    @Test
    void aRecordThatDoesNotFitUnderTheLimitBlocksTheTaskAndIsNotWritten(@TempDir Path path) throws Exception {
        long record;
        try (EncryptedSpool measuring = plain(path.resolve("measured"), 37)) {
            measuring.prepare();
            measuring.append(sized(1, 1));
            measuring.append(sized(2, 2));
            record = recordBytes(measuring.directory(), "commands-00000000.pseg") / 2;
        }
        long limit = 3 * record;
        try (EncryptedSpool spool = new EncryptedSpool(path.resolve("limited"), 38, null, KEY, SpoolEncryption.NONE,
                TWO_RECORD_SEGMENT_BYTES, limit)) {
            spool.prepare();
            for (int i = 1; i <= 3; i++)
                spool.append(sized(i, i));
            assertEquals(limit, spool.bytes());
            // Not an I/O failure, which a reader's reconnect would retry into a spool just as full: the
            // task is blocked on it, and the record is neither written nor counted.
            SyncBlockedException blocked = assertThrows(SyncBlockedException.class,
                    () -> spool.append(sized(4, 4)));
            assertEquals("BLOCKED_SPOOL_LIMIT_EXCEEDED", blocked.reason());
            assertEquals(limit, spool.bytes());
            assertEquals(List.of("commands-00000000.pseg", "commands-00000001.pseg"), segments(spool.directory()));
            assertEquals(List.of(1L, 2L, 3L),
                    ends(drain(spool, new EncryptedSpool.ReplayCursor(), 0, 3, 100, 1 << 20)));
            // Room comes back, and the same record goes in.
            spool.flushDurable();
            spool.pruneCommandsThrough(3);
            spool.append(sized(4, 4));
            assertEquals(List.of(4L), ends(drain(spool, new EncryptedSpool.ReplayCursor(), 3, 4, 100, 1 << 20)));
        }
    }

    @Test
    void replayReturnsExactlyTheRecordsAfterTheCursor(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (EncryptedSpool spool = spool(forMode(directory, mode), 35, mode)) {
                spool.prepare();
                for (int i = 1; i <= 9; i++)
                    spool.append(sized(i * 10 - 9, i * 10)); // two to a segment, each one byte behind the last
                assertEquals(List.of(10L, 20L, 30L, 40L, 50L, 60L, 70L, 80L, 90L), ends(spool.commandsAfter(0)),
                        mode.toString());
                assertEquals(List.of(50L, 60L, 70L, 80L, 90L), ends(spool.commandsAfter(40)), mode.toString());
                assertEquals(List.of(80L, 90L), ends(spool.commandsAfter(70)), mode.toString());
                assertEquals(List.of(), ends(spool.commandsAfter(90)), mode.toString());
                assertEquals(List.of(), ends(spool.commandsAfter(91)), mode.toString());
            }
        }
    }

    @Test
    void replayHandlesRecordsLargerThanTheReadBuffer(@TempDir Path directory) throws Exception {
        byte[] value = new byte[512 * 1024 + 7];
        Arrays.fill(value, (byte) 'v');
        for (SpoolEncryption mode : MODES) {
            try (EncryptedSpool spool = spool(forMode(directory, mode), 36, mode)) {
                spool.prepare();
                spool.append(command("INCR", "counter", 1, 1));
                spool.append(command("SET", "big", 2, 2, value));
                spool.append(command("INCR", "counter", 3, 3));
                List<ReplicationCommand> replayed = spool.commandsAfter(0);
                assertEquals(List.of(1L, 2L, 3L), ends(replayed), mode.toString());
                assertArrayEquals(value, replayed.get(1).arguments().get(2), mode.toString());
                assertEquals(List.of(2L, 3L), ends(spool.commandsAfter(1)), mode.toString());
            }
        }
    }

    @Test
    void blockedFlusherDoesNotStopRotationOrPermitPruningUnflushedSegments(@TempDir Path path)
            throws Exception {
        var blocked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var spool = plain(path, 301)) {
            spool.fsyncPolicy(10, 1);
            spool.onTimerFlush(() -> {
                blocked.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            spool.prepare();
            try {
                assertTrue(blocked.await(3, TimeUnit.SECONDS));
                for (int i = 1; i <= 7; i++)
                    spool.append(sized(i, i));
                assertEquals(-1, spool.durableEndOffset());
                assertEquals(3, spool.pendingSegments());
                spool.pruneCommandsThrough(4);
                assertEquals(4, segments(spool.directory()).size());
            } finally {
                release.countDown();
            }
            awaitDurable(spool, 7);
            assertEquals(0, spool.pendingSegments());
            assertEquals(2, segments(spool.directory()).size());
            assertEquals(0, spool.lockedSegmentForces);
        }
    }

    @Test
    void uncleanRestartNeverPublishesATailOverAnEarlierTornSegment(@TempDir Path path) throws Exception {
        for (var mode : MODES) {
            var directory = forMode(path, mode);
            try (var writer = spool(directory, 302, mode)) {
                writer.prepare();
                for (int i = 1; i <= 5; i++)
                    writer.append(sized(i, i));
            }
            var root = directory.resolve("302");
            Files.delete(root.resolve(".clean"));
            try (var reader = spool(directory, 302, mode)) {
                reader.prepare();
                assertEquals(5, reader.durableEndOffset());
            }
            Files.delete(root.resolve(".clean"));
            Files.write(root.resolve(segmentName(mode, 1)), new byte[]{1}, StandardOpenOption.APPEND);
            try (var reader = spool(directory, 302, mode)) {
                assertThrows(IOException.class, reader::prepare);
                assertEquals(-1, reader.durableEndOffset());
            }
            assertFalse(Files.exists(root.resolve(".clean")));
        }
    }

    @Test
    void rotationSchedulesOnlyTheSealedPrefix(@TempDir Path path) throws Exception {
        try (EncryptedSpool spool = plain(path, 41)) {
            spool.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE); // neither the timer nor the batch rule
            spool.prepare();
            spool.append(sized(1, 1));
            spool.append(sized(2, 2));
            assertEquals(-1, spool.durableEndOffset(), "in the page cache only");
            spool.append(sized(3, 3)); // closes the segment of 1-2
            awaitDurable(spool, 2);
            assertEquals(2, spool.durableEndOffset());
            spool.append(sized(4, 4));
            assertEquals(2, spool.durableEndOffset(), "the new segment is not on disk yet");
            spool.append(sized(5, 5));
            awaitDurable(spool, 4);
        }
    }

    @Test
    void sealingAvoidsDuplicateForcesButNeverSkipsDirtySegmentsOrTheCloseBarrier(@TempDir Path path)
            throws Exception {
        for (SpoolEncryption mode : MODES) {
            var spool = spool(forMode(path, mode), 112, mode);
            try (spool) {
                spool.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE);
                spool.prepare();
                spool.append(sized(1, 1));
                spool.append(sized(2, 2));
                spool.flushOnTimer();
                spool.append(sized(3, 3)); // rotate already durable 1-2
                assertEquals(0, spool.lockedSegmentForces);
                assertEquals(2, spool.durableEndOffset());
                spool.sealActiveSegment(); // dirty
                awaitDurable(spool, 3);
                assertEquals(0, spool.lockedSegmentForces);
                spool.append(sized(4, 4));
                spool.flushOnTimer();
                spool.sealActiveSegment(); // clean
                assertEquals(0, spool.lockedSegmentForces);
                for (int i = 5; i <= 7; i++)
                    spool.append(sized(i, i)); // rotate dirty 5-6
                awaitDurable(spool, 6);
                assertEquals(0, spool.lockedSegmentForces);
                spool.flushOnTimer();
            }
            assertEquals(0, spool.lockedSegmentForces, "no synchronous force under the append lock");
            assertEquals(7, spool.durableEndOffset());
            assertTrue(Files.exists(spool.directory().resolve(".clean")));
        }
    }

    @Test
    void aClosedCurrentFileDoesNotSpinOrAdvanceTheDurableEnd(@TempDir Path path) throws Exception {
        var spool = plain(path, 113);
        try (spool) {
            spool.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE);
            spool.prepare();
            spool.append(sized(1, 1));
            spool.flushOnTimer();
            spool.append(sized(2, 2));
            var file = EncryptedSpool.class.getDeclaredField("commandFile");
            file.setAccessible(true);
            ((FileOutputStream) file.get(spool)).getChannel().close();
            assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
                assertThrows(ClosedChannelException.class, spool::flushDurable);
                spool.flushOnTimer();
            });
            assertEquals(1, spool.durableEndOffset());
            assertThrows(SyncBlockedException.class, spool::sealActiveSegment);
        }
        assertFalse(Files.exists(spool.directory().resolve(".clean")));
    }

    @Test
    void theBatchRuleFlushesAndPublishesTheDurableEnd(@TempDir Path path) throws Exception {
        try (EncryptedSpool spool = plain(path, 47, 1024 * 1024)) {
            spool.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE);
            spool.prepare();
            spool.append(command("INCR", "counter", 1, 1));
            spool.fsyncPolicy(Integer.MAX_VALUE, 4 * recordBytes(spool.directory(), "commands-00000000.pseg"));
            for (int i = 2; i <= 7; i++) {
                spool.append(command("INCR", "counter", i, i));
                if (i == 4)
                    awaitDurable(spool, 4);
                assertEquals(i < 4 ? -1 : 4, spool.durableEndOffset(), "record " + i);
            }
            spool.append(command("INCR", "counter", 8, 8)); // the second batch
            awaitDurable(spool, 8);
        }
    }

    @Test
    void theDefaultBatchLeavesAFastStreamToTheTimer(@TempDir Path path) throws Exception {
        // The timer is the regular flush and the batch rule a backstop behind it (ADR-048, revision of
        // 2026-12-18): two MiB in one burst stay in the page cache, where the former 1 MiB rule made the
        // reader wait for a fdatasync on every MiB of a big-value stream.
        try (EncryptedSpool spool = plain(path, 51, 8 * 1024 * 1024)) {
            spool.fsyncPolicy(Integer.MAX_VALUE, EncryptedSpool.DEFAULT_FSYNC_BATCH_BYTES);
            spool.prepare();
            byte[] value = new byte[256 * 1024];
            for (int i = 1; i <= 8; i++) {
                spool.append(command("SET", "big", i, i, value));
                assertEquals(-1, spool.durableEndOffset(), "record " + i);
            }
        }
    }

    @Test
    void aBlockedTimerOnOneSpoolDoesNotHoldBackAnotherSpoolsDurableOffset(@TempDir Path path)
            throws Exception {
        var blocked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var flushed = new CountDownLatch(1);
        var calls = new AtomicInteger();
        try (var slow = plain(path, 114, 1024 * 1024); var other = plain(path, 115, 1024 * 1024)) {
            slow.fsyncPolicy(10, Long.MAX_VALUE);
            other.fsyncPolicy(10, Long.MAX_VALUE);
            slow.onTimerFlush(() -> {
                calls.incrementAndGet();
                blocked.countDown();
                try {
                    release.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            other.onTimerFlush(() -> {
                if (other.durableEndOffset() == 9)
                    flushed.countDown();
            });
            slow.prepare();
            try {
                assertTrue(blocked.await(3, TimeUnit.SECONDS));
                other.prepare();
                other.append(command("INCR", "counter", 9, 9));
                assertTrue(flushed.await(3, TimeUnit.SECONDS), "unrelated spool waiting for the blocked timer");
                assertEquals(9, other.durableEndOffset());
                assertEquals(1, calls.get(), "the blocked channel must not overlap its own flushes");
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void theTimerFlushesTheTrailingRecords(@TempDir Path path) throws Exception {
        try (EncryptedSpool spool = plain(path, 48, 1024 * 1024)) {
            spool.fsyncPolicy(20, Long.MAX_VALUE); // by the timer only
            spool.prepare();
            for (int i = 1; i <= 3; i++)
                spool.append(command("INCR", "counter", i, i));
            awaitDurable(spool, 3);
            spool.append(command("INCR", "counter", 4, 4));
            spool.append(command("INCR", "counter", 5, 5));
            awaitDurable(spool, 5);
        }
    }

    @Test
    void whatListensForTheTimerRunsBehindEachOfItsFlushesAndKeepsTheTimerGoing(@TempDir Path path)
            throws Exception {
        AtomicInteger flushes = new AtomicInteger();
        AtomicInteger seen = new AtomicInteger(-1);
        try (EncryptedSpool spool = plain(path, 57, 1024 * 1024)) {
            spool.fsyncPolicy(20, Long.MAX_VALUE); // by the timer only
            spool.onTimerFlush(() -> {
                // The first tick's listener dies, as a bug in what listens might: the timer goes on.
                if (flushes.incrementAndGet() == 1)
                    throw new IllegalStateException("the index is not kept");
                seen.set((int) spool.durableEndOffset());
            });
            spool.prepare();
            for (int i = 1; i <= 3; i++)
                spool.append(command("INCR", "counter", i, i));
            awaitDurable(spool, 3);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (seen.get() < 3 && System.nanoTime() < deadline)
                Thread.sleep(5);
            // Behind the flush: what it made durable is found as such.
            assertEquals(3, seen.get(), "the durable end as the listener finds it behind the flush");
            assertTrue(flushes.get() >= 2, "at every tick, past its own failure");
        }
    }

    @Test
    void theTimeOfTheLastAppendIsTheSegmentsAsThePreviousOwnerLeftThem(@TempDir Path path) throws Exception {
        long stamped = 1_700_000_000_000L;
        Path directory = path.resolve("58");
        try (EncryptedSpool spool = plain(path, 58, 1024 * 1024)) {
            spool.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE); // nothing durable before the close
            spool.prepare();
            assertEquals(-1, spool.lastAppendMillis(), "a directory nobody appended to");
            for (int i = 1; i <= 3; i++)
                spool.append(command("INCR", "counter", i, i));
        }
        // A clean close: the marker vouches for the tail, and the segments keep the time of the last append.
        Path segment = directory.resolve("commands-00000000.pseg");
        try (EncryptedSpool spool = plain(path, 58, 1024 * 1024)) {
            spool.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE);
            spool.prepare();
            assertEquals(3, spool.durableEndOffset());
            assertEquals(Files.getLastModifiedTime(segment).toMillis(), spool.lastAppendMillis());
        }
        // It died instead, with a torn tail: the next start cuts it and forces it, which stamps the
        // segment with now. The time read is the one before any of that.
        Files.deleteIfExists(directory.resolve(".clean"));
        Files.write(segment, new byte[64], StandardOpenOption.APPEND);
        Files.setLastModifiedTime(segment, FileTime.fromMillis(stamped));
        try (EncryptedSpool spool = plain(path, 58, 1024 * 1024)) {
            spool.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE);
            spool.prepare();
            assertEquals(3, spool.durableEndOffset(), "the torn tail is cut");
            assertEquals(stamped, spool.lastAppendMillis(),
                    "as the previous owner left it, not as the tail check found it");
            assertTrue(Files.getLastModifiedTime(segment).toMillis() > stamped, "the cut stamped it with now");
        }
    }

    @Test
    void aZeroIntervalMakesEveryRecordDurableBeforeAppendReturns(@TempDir Path path) throws Exception {
        try (EncryptedSpool spool = plain(path, 49, 1024 * 1024)) {
            spool.fsyncPolicy(0, 1024);
            spool.prepare();
            for (int i = 1; i <= 3; i++) {
                spool.append(command("INCR", "counter", i, i));
                assertEquals(i, spool.durableEndOffset());
            }
        }
    }

    @Test
    void rejectsAnInvalidFsyncPolicy() {
        var spool = plain(Path.of("unused"), 50);
        assertEquals("fsync interval cannot be negative",
                assertThrows(IllegalArgumentException.class, () -> spool.fsyncPolicy(-1, 1024)).getMessage());
        assertEquals("fsync batch bytes must be positive",
                assertThrows(IllegalArgumentException.class, () -> spool.fsyncPolicy(200, 0)).getMessage());
    }

    /**
     * What a power loss leaves behind in the last segment, between two fdatasyncs: a record cut in
     * half, a block that never reached the disk and reads as zeros, or one that arrived whole but
     * whose payload did not. All of it is cut back to the last record that is whole.
     */
    @Test
    void prepareCutsATornTailBackToTheLastWholeRecord(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            Path path = forMode(directory, mode);
            Path segment;
            byte[] cut;
            byte[][] tears;
            try (EncryptedSpool writer = spool(path, 51, mode)) {
                writer.fsyncPolicy(0, 1024);
                writer.prepare();
                for (int i = 1; i <= 4; i++)
                    writer.append(command("INCR", "counter", i, i));
                segment = writer.directory().resolve("commands-00000000." + extension(mode));
                int whole = (int) Files.size(segment);
                writer.append(command("INCR", "counter", 5, 5));
                byte[] all = Files.readAllBytes(segment);
                byte[] fifth = Arrays.copyOfRange(all, whole, all.length);
                cut = Arrays.copyOf(all, whole);
                byte[] zeroed = fifth.clone();
                Arrays.fill(zeroed, 32, zeroed.length, (byte) 0); // its head is intact, its payload is not
                tears = new byte[][]{{1, 2, 3}, Arrays.copyOf(fifth, fifth.length / 2), zeroed, new byte[64]};
            }
            Path marker = path.resolve("51").resolve(".clean");
            for (byte[] tear : tears) {
                Files.deleteIfExists(marker); // it died, it did not close
                Files.write(segment, concat(cut, tear));
                try (EncryptedSpool reader = spool(path, 51, mode)) {
                    reader.prepare();
                    assertEquals(4, reader.durableEndOffset(), mode + ", tear of " + tear.length + " bytes");
                    assertEquals(cut.length, Files.size(segment), mode + ": cut back to the last whole record");
                    assertEquals(List.of(1L, 2L, 3L, 4L), ends(reader.commandsAfter(0)), mode.toString());
                }
            }
        }
    }

    @Test
    void prepareCutsAtAHoleOfRecordsThatNeverReachedTheDisk(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            Path path = forMode(directory, mode);
            Path segment;
            int contiguous;
            try (EncryptedSpool writer = spool(path, 52, mode)) {
                writer.fsyncPolicy(0, 1024);
                writer.prepare();
                for (int i = 1; i <= 3; i++)
                    writer.append(command("INCR", "counter", i, i));
                segment = writer.directory().resolve("commands-00000000." + extension(mode));
                contiguous = (int) Files.size(segment);
                // Whole records, each one byte behind a hole: the fifth byte of the stream reached
                // the disk, the fourth did not.
                writer.append(command("INCR", "counter", 5, 5));
                writer.append(command("INCR", "counter", 6, 6));
            }
            Files.deleteIfExists(path.resolve("52").resolve(".clean"));
            try (EncryptedSpool reader = spool(path, 52, mode)) {
                reader.prepare();
                assertEquals(3, reader.durableEndOffset(), mode.toString());
                assertEquals(contiguous, Files.size(segment), mode + ": everything behind the hole is cut");
                assertEquals(List.of(1L, 2L, 3L), ends(reader.commandsAfter(0)), mode.toString());
            }
        }
    }

    @Test
    void prepareAcceptsAWholeSegmentBehindAnUncleanEnd(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            Path path = forMode(directory, mode);
            int size;
            try (EncryptedSpool writer = spool(path, 53, mode)) {
                writer.fsyncPolicy(0, 1024);
                writer.prepare();
                // A frame starts one byte behind the offset of the last byte read before it.
                writer.append(command("INCR", "counter", 1, 10));
                writer.append(command("INCR", "counter", 11, 20));
                writer.append(command("INCR", "counter", 21, 27));
                size = (int) Files.size(writer.directory().resolve("commands-00000000." + extension(mode)));
            }
            Files.deleteIfExists(path.resolve("53").resolve(".clean"));
            try (EncryptedSpool reader = spool(path, 53, mode)) {
                reader.prepare();
                assertEquals(27, reader.durableEndOffset(), mode.toString());
                assertEquals(size, Files.size(path.resolve("53").resolve("commands-00000000." + extension(mode))),
                        mode + ": nothing is cut");
                assertEquals(List.of(10L, 20L, 27L), ends(reader.commandsAfter(0)), mode.toString());
            }
        }
    }

    @Test
    void aCleanCloseSparesTheNextStartTheTailCheck(@TempDir Path path) throws Exception {
        Path segment;
        try (EncryptedSpool writer = plain(path, 54)) {
            writer.fsyncPolicy(0, 1024);
            writer.prepare();
            for (int i = 1; i <= 5; i++)
                writer.append(command("INCR", "counter", i, i));
            segment = writer.directory().resolve("commands-00000000.pseg");
        }
        Path marker = path.resolve("54").resolve(".clean");
        assertEquals("5", Files.readString(marker, StandardCharsets.US_ASCII), "the marker says how far is on disk");
        // The marker stands for the segment: the next start must not so much as open it.
        org.junit.jupiter.api.Assumptions.assumeTrue(segment.toFile().setReadable(false, false),
                "file permissions apply");
        try {
            try (EncryptedSpool reader = plain(path, 54)) {
                reader.prepare();
                assertEquals(5, reader.durableEndOffset());
                assertFalse(Files.exists(marker), "gone before anything is appended");
            }
        } finally {
            assertTrue(segment.toFile().setReadable(true, false));
        }
    }

    @Test
    void closeFlushesAndLeavesTheDurableEndBehind(@TempDir Path path) throws Exception {
        try (EncryptedSpool writer = plain(path, 55, 1024 * 1024)) {
            writer.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE); // nothing is flushed while it runs
            writer.prepare();
            for (int i = 1; i <= 5; i++)
                writer.append(command("INCR", "counter", i, i));
            assertEquals(-1, writer.durableEndOffset());
        }
        assertEquals("5", Files.readString(path.resolve("55").resolve(".clean"), StandardCharsets.US_ASCII));
        try (EncryptedSpool reader = plain(path, 55, 1024 * 1024)) {
            reader.prepare();
            assertEquals(5, reader.durableEndOffset());
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), ends(reader.commandsAfter(0)));
        }
    }

    @Test
    void aSpoolThatAppendedNothingLeavesNoDurableEnd(@TempDir Path path) throws Exception {
        try (EncryptedSpool writer = plain(path, 56)) {
            writer.prepare();
        }
        assertEquals("-1", Files.readString(path.resolve("56").resolve(".clean"), StandardCharsets.US_ASCII));
        try (EncryptedSpool reader = plain(path, 56)) {
            reader.prepare();
            assertEquals(-1, reader.durableEndOffset());
        }
    }

    @Test
    void prepareCreatesADataDirectoryGivenAsARelativePath() throws Exception {
        // Its first level does not exist yet and is named in the working directory, which cannot be
        // pinned from here; the levels behind it are.
        Path dataDirectory = Path.of("spool-relative-" + System.nanoTime());
        try (EncryptedSpool spool = new EncryptedSpool(dataDirectory, 57, null, KEY, SpoolEncryption.NONE,
                TWO_RECORD_SEGMENT_BYTES, LIMIT_BYTES)) {
            spool.prepare();
            assertTrue(Files.isDirectory(dataDirectory.resolve("57")));
            spool.append(command("INCR", "counter", 1, 1));
            assertEquals(List.of(1L), ends(spool.commandsAfter(0)));
        } finally {
            deleteRecursively(dataDirectory);
        }
    }

    @Test
    void streamingReplayHasStableAppendBoundaryAndPropagatesConsumerFailure(@TempDir Path path) throws Exception {
        try (var spool = new EncryptedSpool(path, 77, new byte[32], 1024, 1024 * 1024)) {
            spool.prepare();
            for (int i = 1; i <= 50; i++)
                spool.append(command("INCR", "counter", i, i));
            List<Long> offsets = new ArrayList<>();
            spool.forEachCommandAfter(10, value -> {
                offsets.add(value.endOffset());
                if (offsets.size() == 1)
                    spool.append(command("INCR", "counter", 51, 51));
            });
            assertEquals(40, offsets.size());
            assertEquals(11L, offsets.get(0));
            assertEquals(50L, offsets.get(39));
            assertEquals(1, spool.commandsAfter(50).size());
            var expected = new java.io.IOException("consumer stopped");
            assertSame(expected, assertThrows(java.io.IOException.class,
                    () -> spool.forEachCommandAfter(0, value -> {
                        throw expected;
                    })));
        }
    }

    @Test
    void preventsTwoProcessesFromOwningTheSameTaskSpool(@TempDir Path directory) throws Exception {
        byte[] key = new byte[32];
        EncryptedSpool first = new EncryptedSpool(directory, 7, key, 1024, 1024 * 1024);
        EncryptedSpool second = new EncryptedSpool(directory, 7, key, 1024, 1024 * 1024);
        try {
            first.prepare();
            assertThrows(EncryptedSpool.SpoolLockedException.class, second::prepare);
            first.close();
            assertDoesNotThrow(second::prepare);
        } finally {
            first.close();
            second.close();
        }
    }

    @TempDir
    Path directory;

    @Test
    void replayAtThePublishedOffsetDoesNotAuthenticateTheNextUnpublishedRecord() throws Exception {
        try (var spool = new EncryptedSpool(directory, 12, KEY, 1024, LIMIT_BYTES)) {
            spool.prepare();
            spool.append(command("INCR", "counter", 1, 24));
            spool.append(command("LPUSH", "items", 25, 52));
            Path segment = spool.directory().resolve("commands-00000000.seg");
            byte[] bytes = Files.readAllBytes(segment);
            bytes[bytes.length - 1] ^= 1;
            Files.write(segment, bytes);
            var cursor = new EncryptedSpool.ReplayCursor();
            var delivered = new ArrayList<ReplicationCommand>();
            assertEquals(1, spool.replayCommands(cursor, 0, 24, 1000, delivered::add));
            assertEquals(24, delivered.getFirst().endOffset());
            var failure = assertThrows(IOException.class,
                    () -> spool.replayCommands(cursor, 24, 52, 1000, delivered::add));
            assertTrue(failure.getMessage().contains("authentication failed"));
            assertEquals(1, delivered.size());
        }
    }

    @Test
    void encryptsRdbAndCommandRecordsAndRestoresThem() throws Exception {
        byte[] key = new byte[32];
        java.util.Arrays.fill(key, (byte) 7);
        try (EncryptedSpool spool = new EncryptedSpool(directory, 9, key, 1024, 1024 * 1024)) {
            spool.prepare();
            byte[] rdb = "REDIS0009-payload".getBytes(StandardCharsets.US_ASCII);
            spool.writeRdb(new ByteArrayInputStream(rdb), rdb.length, null);
            assertArrayEquals(rdb, spool.openRdb().readAllBytes());

            spool.append(command("INCR", "counter", 1, 24));
            spool.append(command("LPUSH", "items", 25, 52));
            List<ReplicationCommand> commands = spool.commandsAfter(24);
            assertEquals(1, commands.size());
            assertEquals("LPUSH", commands.get(0).name());

            byte[] encrypted = Files.readAllBytes(spool.directory().resolve("full.rdb.enc"));
            assertFalse(new String(encrypted, StandardCharsets.ISO_8859_1).contains("REDIS0009-payload"));
        }
    }

    @Test
    void reportsCumulativeRdbReceiveProgress() throws Exception {
        byte[] key = new byte[32];
        byte[] rdb = new byte[64 * 1024 * 2 + 17];
        List<Long> progress = new ArrayList<>();
        try (EncryptedSpool spool = new EncryptedSpool(directory, 12, key, 1024, 1024 * 1024)) {
            spool.prepare();
            long written = spool.writeRdb(new ByteArrayInputStream(rdb), rdb.length, null, progress::add);

            assertEquals(rdb.length, written);
            assertFalse(progress.isEmpty());
            assertEquals(rdb.length, progress.get(progress.size() - 1));
            for (int index = 1; index < progress.size(); index++)
                assertTrue(progress.get(index) > progress.get(index - 1));
        }
    }

    @Test
    void supportsDisklessEofWithoutConsumingFollowingCommand() throws Exception {
        byte[] key = new byte[32];
        String marker = "0123456789012345678901234567890123456789";
        byte[] rdb = "REDIS0009-body".getBytes(StandardCharsets.US_ASCII);
        byte[] following = "*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.US_ASCII);
        byte[] stream = new byte[rdb.length + marker.length() + following.length];
        System.arraycopy(rdb, 0, stream, 0, rdb.length);
        System.arraycopy(marker.getBytes(StandardCharsets.US_ASCII), 0, stream, rdb.length, marker.length());
        System.arraycopy(following, 0, stream, rdb.length + marker.length(), following.length);
        PushbackInputStream input = new PushbackInputStream(new ByteArrayInputStream(stream), 64 * 1024);
        try (EncryptedSpool spool = new EncryptedSpool(directory, 10, key, 1024, 1024 * 1024)) {
            spool.prepare();
            spool.writeRdb(input, -1, marker);
            assertArrayEquals(rdb, spool.openRdb().readAllBytes());
            assertArrayEquals(following, input.readAllBytes());
        }
    }

    @Test
    void rejectsTamperedRdbCiphertext() throws Exception {
        byte[] key = new byte[32];
        try (EncryptedSpool spool = new EncryptedSpool(directory, 11, key, 1024, 1024 * 1024)) {
            spool.prepare();
            byte[] rdb = "REDIS0009-body".getBytes(StandardCharsets.US_ASCII);
            spool.writeRdb(new ByteArrayInputStream(rdb), rdb.length, null);
            Path path = spool.directory().resolve("full.rdb.enc");
            byte[] encrypted = Files.readAllBytes(path);
            encrypted[encrypted.length - 1] ^= 1;
            Files.write(path, encrypted);
            assertThrows(Exception.class, () -> {
                try (var input = spool.openRdb()) {
                    input.readAllBytes();
                }
            });
        }
    }

    @Test
    void roundTripsRdbPayloadsSpanningMultipleChunks() throws Exception {
        byte[] key = new byte[32];
        byte[] rdb = new byte[256 * 1024 * 2 + 123];
        new java.security.SecureRandom().nextBytes(rdb);
        rdb[0] = 'R';
        rdb[1] = 'E';
        try (EncryptedSpool spool = new EncryptedSpool(directory, 13, key, 1024, 1024 * 1024 * 1024)) {
            spool.prepare();
            assertEquals(rdb.length, spool.writeRdb(new ByteArrayInputStream(rdb), rdb.length, null));
            assertArrayEquals(rdb, spool.openRdb().readAllBytes());
        }
    }

    @Test
    void rejectsTruncatedRdbSpoolMissingEndMarker() throws Exception {
        byte[] key = new byte[32];
        byte[] rdb = new byte[256 * 1024 + 7];
        try (EncryptedSpool spool = new EncryptedSpool(directory, 14, key, 1024, 1024 * 1024 * 1024)) {
            spool.prepare();
            spool.writeRdb(new ByteArrayInputStream(rdb), rdb.length, null);
            Path path = spool.directory().resolve("full.rdb.enc");
            byte[] encrypted = Files.readAllBytes(path);
            Files.write(path, java.util.Arrays.copyOf(encrypted, encrypted.length - 20));
            assertThrows(java.io.EOFException.class, () -> {
                try (var input = spool.openRdb()) {
                    input.readAllBytes();
                }
            });
        }
    }

    @Test
    void stillReadsLegacyCipherStreamSpoolFiles() throws Exception {
        byte[] key = new byte[32];
        java.util.Arrays.fill(key, (byte) 9);
        byte[] rdb = "REDIS0009-legacy-payload".getBytes(StandardCharsets.US_ASCII);
        try (EncryptedSpool spool = new EncryptedSpool(directory, 15, key, 1024, 1024 * 1024)) {
            spool.prepare();
            byte[] iv = new byte[12];
            new java.security.SecureRandom().nextBytes(iv);
            javax.crypto.Cipher cipher = javax.crypto.Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(javax.crypto.Cipher.ENCRYPT_MODE, new javax.crypto.spec.SecretKeySpec(key, "AES"),
                    new javax.crypto.spec.GCMParameterSpec(128, iv));
            cipher.updateAAD(("redis-ops:sync-spool:15:rdb").getBytes(StandardCharsets.US_ASCII));
            byte[] encrypted = cipher.doFinal(rdb);
            java.io.ByteArrayOutputStream legacy = new java.io.ByteArrayOutputStream();
            legacy.writeBytes(new byte[]{'R', 'S', 'P', '1'});
            legacy.writeBytes(iv);
            legacy.writeBytes(encrypted);
            Files.write(spool.directory().resolve("full.rdb.enc"), legacy.toByteArray());
            assertArrayEquals(rdb, spool.openRdb().readAllBytes());
        }
    }

    @Test
    void plainModeSpoolsRdbAndCommandsWithoutCiphertextOnDisk() throws Exception {
        byte[] key = new byte[32];
        try (EncryptedSpool spool = new EncryptedSpool(directory, 21, null, key, SpoolEncryption.NONE, 1024,
                1024 * 1024)) {
            spool.prepare();
            byte[] rdb = "REDIS0009-plain-payload".getBytes(StandardCharsets.US_ASCII);
            spool.writeRdb(new ByteArrayInputStream(rdb), rdb.length, null);
            assertArrayEquals(rdb, spool.openRdb().readAllBytes());

            spool.append(command("INCR", "counter", 1, 24));
            spool.append(command("LPUSH", "items", 25, 52));
            List<ReplicationCommand> commands = spool.commandsAfter(24);
            assertEquals(1, commands.size());
            assertEquals("LPUSH", commands.get(0).name());

            Path rdbFile = spool.directory().resolve("full.rdb.plain");
            assertTrue(Files.exists(rdbFile), "plain mode must write full.rdb.plain");
            assertFalse(Files.exists(spool.directory().resolve("full.rdb.enc")));
            assertTrue(new String(Files.readAllBytes(rdbFile), StandardCharsets.ISO_8859_1)
                    .contains("REDIS0009-plain-payload"), "NONE mode stores the RDB unencrypted");
            Path segment = spool.directory().resolve("commands-00000000.pseg");
            assertTrue(Files.exists(segment), "plain mode must write .pseg segments");
        }
    }

    @Test
    void plainModeWorksWhenNoCredentialKeyIsConfigured() throws Exception {
        try (EncryptedSpool spool = new EncryptedSpool(directory, 22, null, SpoolEncryption.NONE, 1024,
                1024 * 1024)) {
            spool.prepare();
            byte[] rdb = "REDIS0009-no-key".getBytes(StandardCharsets.US_ASCII);
            spool.writeRdb(new ByteArrayInputStream(rdb), rdb.length, null);
            assertArrayEquals(rdb, spool.openRdb().readAllBytes());
        }
        assertThrows(IllegalArgumentException.class,
                () -> new EncryptedSpool(directory, 23, null, SpoolEncryption.AES_GCM, 1024, 1024 * 1024));
    }

    @Test
    void modeSwitchKeepsSpoolsFromTheOtherModeReadable() throws Exception {
        byte[] key = new byte[32];
        byte[] rdb = "REDIS0009-switch".getBytes(StandardCharsets.US_ASCII);
        try (EncryptedSpool encrypted = new EncryptedSpool(directory, 24, key, 1024, 1024 * 1024)) {
            encrypted.prepare();
            encrypted.writeRdb(new ByteArrayInputStream(rdb), rdb.length, null);
        }
        try (EncryptedSpool plain = new EncryptedSpool(directory, 24, null, key, SpoolEncryption.NONE, 1024,
                1024 * 1024)) {
            plain.prepare();
            assertArrayEquals(rdb, plain.openRdb().readAllBytes(), "NONE-mode worker must read old AES spools");
        }
        try (EncryptedSpool plain = new EncryptedSpool(directory, 25, null, key, SpoolEncryption.NONE, 1024,
                1024 * 1024)) {
            plain.prepare();
            plain.writeRdb(new ByteArrayInputStream(rdb), rdb.length, null);
        }
        try (EncryptedSpool encrypted = new EncryptedSpool(directory, 25, key, 1024, 1024 * 1024)) {
            encrypted.prepare();
            assertArrayEquals(rdb, encrypted.openRdb().readAllBytes(), "AES-mode worker must read plain spools");
        }
    }

    @Test
    void rdbBytesIsTheWireLengthOfTheSpooledRdbInEitherMode() throws Exception {
        // Spans several 64 KiB chunks: the framing overhead is what rdbBytes() must leave out
        // (ADR-052: a re-applied RDB reports the same length the receive path did).
        byte[] rdb = new byte[64 * 1024 * 3 + 17];
        System.arraycopy("REDIS0011".getBytes(StandardCharsets.US_ASCII), 0, rdb, 0, 8);
        for (SpoolEncryption mode : MODES) {
            Path parent = forMode(directory, mode);
            try (EncryptedSpool spool = spool(parent, 140, mode, 1024 * 1024)) {
                spool.prepare();
                assertEquals(0, spool.rdbBytes(), mode.name() + ": no RDB yet");
                assertEquals(rdb.length, spool.writeRdb(new ByteArrayInputStream(rdb), rdb.length, null));
                assertEquals(rdb.length, spool.rdbBytes(), mode.name());
                assertArrayEquals(rdb, spool.openRdb().readAllBytes(), mode.name());
                spool.discardFullRdb();
                assertEquals(0, spool.rdbBytes(), mode.name() + ": discarded");
            }
        }
    }

    @Test
    void spoolEncryptionParsesConfigValues() {
        assertEquals(SpoolEncryption.NONE, SpoolEncryption.parse(null));
        assertEquals(SpoolEncryption.NONE, SpoolEncryption.parse(" "));
        assertEquals(SpoolEncryption.AES_GCM, SpoolEncryption.parse("AES_GCM"));
        assertEquals(SpoolEncryption.AES_GCM, SpoolEncryption.parse("aes-gcm"));
        assertEquals(SpoolEncryption.NONE, SpoolEncryption.parse("none"));
        assertEquals(SpoolEncryption.NONE, SpoolEncryption.parse("PLAIN"));
        assertThrows(IllegalArgumentException.class, () -> SpoolEncryption.parse("des"));
    }

    @Test
    void cursorReplayReadsWhatAReplayFromTheOffsetsReads(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (EncryptedSpool spool = spool(forMode(directory, mode), 91, mode)) {
                spool.prepare();
                for (int i = 1; i <= 40; i++)
                    spool.append(sized(i * 10 - 9, i * 10)); // twenty segments of two records each
                for (long applied : new long[]{0, 10, 30, 70, 200, 390}) {
                    List<Long> behind = ends(spool.commandsAfter(applied));
                    for (int batch : new int[]{1, 3, 1000}) {
                        // A cursor that stands nowhere, and one that read its way up from the head.
                        assertEquals(behind,
                                ends(drain(spool, new EncryptedSpool.ReplayCursor(), applied, 400, batch,
                                        LIMIT_BYTES)),
                                mode + " after " + applied + ", batches of " + batch);
                        EncryptedSpool.ReplayCursor readUp = new EncryptedSpool.ReplayCursor();
                        drain(spool, readUp, 0, applied, batch, LIMIT_BYTES);
                        assertEquals(behind, ends(drain(spool, readUp, applied, 400, batch, LIMIT_BYTES)),
                                mode + " after reading up to " + applied + ", batches of " + batch);
                    }
                }
            }
        }
    }

    @Test
    void cursorReadAheadIsPrivateAndResetAfterAnInterruptedReplay(@TempDir Path directory) throws Exception {
        byte[] large = new byte[256 * 1024 + 7];
        Arrays.fill(large, (byte) 'v');
        for (SpoolEncryption mode : MODES) {
            try (EncryptedSpool spool = spool(forMode(directory, mode), 99, mode)) {
                spool.prepare();
                spool.append(sized(1, 1));
                spool.append(sized(2, 2));
                spool.append(command("SET", "large", 3, 3, large));
                spool.append(command("INCR", "counter", 4, 4));
                var cursor = new EncryptedSpool.ReplayCursor();
                var other = new EncryptedSpool.ReplayCursor();
                List<ReplicationCommand> replayed = new ArrayList<>();
                spool.replayCommands(cursor, 0, 4, 2, LIMIT_BYTES, command -> {
                    replayed.add(command);
                    // The second record is still buffered when another cursor reads the next segment.
                    if (command.endOffset() == 1)
                        assertEquals(List.of(3L), ends(drain(spool, other, 2, 3, 1, LIMIT_BYTES)));
                });
                assertEquals(List.of(1L, 2L), ends(replayed), mode.toString());
                IOException failure = new IOException("consumer stopped");
                assertSame(failure, assertThrows(IOException.class,
                        () -> spool.replayCommands(cursor, 2, 4, 1, LIMIT_BYTES, command -> {
                            throw failure;
                        })));
                // Retry the large record, then a short final segment with the same scratch buffer.
                replayed.addAll(drain(spool, cursor, 2, 4, 1, LIMIT_BYTES));
                assertEquals(List.of(1L, 2L, 3L, 4L), ends(replayed), mode.toString());
                assertArrayEquals(large, replayed.get(2).arguments().get(2), mode.toString());
            }
        }
    }

    @Test
    void cursorReplayStopsAtTheThroughOffsetAndGoesOnFromThere(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (EncryptedSpool spool = spool(forMode(directory, mode), 92, mode)) {
                spool.prepare();
                for (int i = 1; i <= 10; i++)
                    spool.append(command("INCR", "counter", i * 10 - 9, i * 10));
                EncryptedSpool.ReplayCursor cursor = new EncryptedSpool.ReplayCursor();
                List<ReplicationCommand> replayed = new ArrayList<>();
                for (int call = 0; call < 4; call++)
                    spool.replayCommands(cursor, 0, 50, 2, LIMIT_BYTES, replayed::add);
                assertEquals(List.of(10L, 20L, 30L, 40L, 50L), ends(replayed), mode + ": up to the fifth");
                // The cursor waits in front of the first record beyond the range: not past it.
                for (int call = 0; call < 4; call++)
                    spool.replayCommands(cursor, 0, 100, 2, LIMIT_BYTES, replayed::add);
                assertEquals(List.of(10L, 20L, 30L, 40L, 50L, 60L, 70L, 80L, 90L, 100L), ends(replayed),
                        mode + ": on to the tenth, nothing twice");
            }
        }
    }

    @Test
    void cursorReplayFindsWhatIsAppendedBehindIt(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (EncryptedSpool spool = spool(forMode(directory, mode), 93, mode)) {
                spool.prepare();
                EncryptedSpool.ReplayCursor cursor = new EncryptedSpool.ReplayCursor();
                List<ReplicationCommand> replayed = new ArrayList<>();
                for (int i = 1; i <= 3; i++)
                    spool.append(command("INCR", "counter", i * 10 - 9, i * 10));
                replayed.addAll(drain(spool, cursor, 0, 30, 100, LIMIT_BYTES));
                // Behind the last record of the last segment the cursor waits for what is appended.
                spool.append(command("INCR", "counter", 31, 40));
                spool.append(command("INCR", "counter", 41, 50));
                replayed.addAll(drain(spool, cursor, 0, 50, 100, LIMIT_BYTES));
                assertEquals(List.of(10L, 20L, 30L, 40L, 50L), ends(replayed), mode.toString());
            }
        }
    }

    @Test
    void cursorFollowsActiveSegmentWithoutListingAgainUntilRotation(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (EncryptedSpool spool = spool(forMode(directory, mode), 110, mode)) {
                spool.prepare();
                var cursor = new EncryptedSpool.ReplayCursor();
                List<ReplicationCommand> replayed = new ArrayList<>();
                spool.append(sized(1, 1));
                assertEquals(1, spool.replayCommands(cursor, 0, 1, 10, LIMIT_BYTES, replayed::add));
                assertEquals(1, spool.replayDirectoryScans);
                spool.append(sized(2, 2));
                // The third record rotates the segment during replay. It belongs to the next snapshot.
                assertEquals(1, spool.replayCommands(cursor, 1, 3, 10, LIMIT_BYTES, command -> {
                    replayed.add(command);
                    spool.append(sized(3, 3));
                }));
                assertEquals(1, spool.replayDirectoryScans);
                assertEquals(1, spool.replayCommands(cursor, 2, 3, 10, LIMIT_BYTES, replayed::add));
                assertEquals(2, spool.replayDirectoryScans);
                spool.append(sized(4, 4));
                assertEquals(1, spool.replayCommands(cursor, 3, 4, 10, LIMIT_BYTES, replayed::add));
                assertEquals(2, spool.replayDirectoryScans);
                assertEquals(List.of(1L, 2L, 3L, 4L), ends(replayed), mode.toString());
            }
        }
    }

    @Test
    void sealedReplayAvoidsListingsUntilABatchCanCrossTheBoundary(@TempDir Path path) throws Exception {
        for (SpoolEncryption mode : MODES) {
            Path parent = forMode(path, mode);
            try (var spool = spool(parent, 114, mode, 16384)) {
                spool.prepare();
                for (int i = 1; i <= 7; i++)
                    spool.append(sized(i, i));
                spool.sealActiveSegment();
                spool.append(sized(8, 8));
                long record = recordBytes(spool.directory(), segmentName(mode, 0)) / 7;
                var cursor = new EncryptedSpool.ReplayCursor();
                List<ReplicationCommand> replayed = new ArrayList<>();
                for (int after = 0; after <= 6; after += 2) {
                    assertEquals(2, spool.replayCommands(cursor, after, 8, 10, 2 * record, replayed::add));
                    assertEquals(after == 6 ? 2 : 1, spool.replayDirectoryScans);
                }
                assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L), ends(replayed));
                cursor = new EncryptedSpool.ReplayCursor();
                replayed.clear();
                spool.replayCommands(cursor, 0, 8, 1, record, replayed::add);
                spool.replayCommands(cursor, 7, 8, 1, record, replayed::add);
                assertEquals(List.of(1L, 8L), ends(replayed), "the target cursor jumped past the sealed segment");
            }
            try (var inherited = spool(parent, 114, mode, 16384)) {
                inherited.prepare();
                inherited.pruneCommandsThrough(0); // cache inherited tails for pruning only
                var cursor = new EncryptedSpool.ReplayCursor();
                for (int after = 0; after < 2; after++)
                    assertEquals(1, inherited.replayCommands(cursor, after, 8, 1, 1, ignored -> {
                    }));
                assertEquals(2, inherited.replayDirectoryScans);
            }
        }
    }

    @Test
    void replayRechecksPlainHeaderBeforeSeekingToTheLiveTail(@TempDir Path directory) throws Exception {
        try (var spool = plain(directory, 116, 1024 * 1024)) {
            spool.prepare();
            var cursor = new EncryptedSpool.ReplayCursor();
            spool.append(command("SET", "key", 1, 10, new byte[512 * 1024]));
            assertEquals(1, spool.replayCommands(cursor, 0, 10, 1, command -> assertEquals(10, command.endOffset())));
            spool.append(sized(11, 20));
            assertEquals(1, spool.replayCommands(cursor, 10, 20, 1, command -> assertEquals(20, command.endOffset())));
            long position = cursor.position();
            spool.append(sized(21, 30));
            Path segment = spool.directory().resolve(segmentName(SpoolEncryption.NONE, 0));
            Files.write(segment, new byte[]{0}, StandardOpenOption.WRITE);
            var error = assertThrows(RespProtocolException.class, () -> spool.replayCommands(cursor, 20, 30, 1,
                    command -> fail("delivered from a segment with a corrupt header")));
            assertEquals("invalid plaintext spool segment header", error.getMessage());
            assertEquals(position, cursor.position());
        }
    }

    @Test
    void sealedReplayChecksTheFileBoundaryBeforeUsingItsCachedSize(@TempDir Path path) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (var spool = spool(forMode(path, mode), 115, mode)) {
                spool.prepare();
                for (int i = 1; i <= 3; i++)
                    spool.append(sized(i, i));
                var cursor = new EncryptedSpool.ReplayCursor();
                assertEquals(1, spool.replayCommands(cursor, 0, 3, 1, 1, ignored -> {
                }));
                long position = cursor.position();
                Path sealed = spool.directory().resolve(segmentName(mode, 0));
                try (var file = Files.newByteChannel(sealed, StandardOpenOption.WRITE)) {
                    file.truncate(position);
                }
                org.junit.jupiter.api.function.Executable replay = () -> spool.replayCommands(cursor, 1, 3, 1, 1,
                        command -> fail("skipped a missing record"));
                assertEquals("BLOCKED_REQUIRES_FULL_RESYNC",
                        assertThrowsExactly(SyncBlockedException.class, replay).reason());
                Files.delete(sealed);
                assertEquals("BLOCKED_REQUIRES_FULL_RESYNC", assertThrows(SpoolGapException.class, replay).reason());
                assertEquals(position, cursor.position());
            }
        }
    }

    @Test
    void activeReplayRejectsATruncatedOrMissingSegmentWithoutMoving(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (EncryptedSpool spool = spool(forMode(directory, mode), 111, mode)) {
                spool.prepare();
                var cursor = new EncryptedSpool.ReplayCursor();
                spool.append(sized(1, 1));
                assertEquals(1, spool.replayCommands(cursor, 0, 1, 1, LIMIT_BYTES, ignored -> {
                }));
                long position = cursor.position();
                spool.append(sized(2, 2));
                Path path = spool.directory().resolve(segmentName(mode, 0));
                // Even a truncation exactly at the previous record boundary must not look like an idle tail.
                try (var file = Files.newByteChannel(path, StandardOpenOption.WRITE)) {
                    file.truncate(position);
                }
                org.junit.jupiter.api.function.Executable replay = () -> spool.replayCommands(cursor, 1, 2, 1,
                        LIMIT_BYTES, command -> fail("lost record delivered"));
                assertEquals("BLOCKED_REQUIRES_FULL_RESYNC",
                        assertThrowsExactly(SyncBlockedException.class, replay).reason());
                assertEquals(position, cursor.position());
                Files.delete(path);
                assertEquals("BLOCKED_REQUIRES_FULL_RESYNC", assertThrows(SpoolGapException.class, replay).reason());
                assertEquals(position, cursor.position());
            }
        }
    }

    @Test
    void cursorReplayFindsItsPlaceAgainWhenItsSegmentIsPruned(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            Clock clock = new Clock();
            try (EncryptedSpool spool = spool(forMode(directory, mode), 94, mode)) {
                spool.nanoTime = clock;
                spool.prepare();
                for (int i = 1; i <= 6; i++)
                    spool.append(sized(i * 10 - 9, i * 10)); // two to a segment: 1-2, 3-4 and 5-6
                EncryptedSpool.ReplayCursor cursor = new EncryptedSpool.ReplayCursor();
                assertEquals(List.of(10L, 20L, 30L, 40L, 50L, 60L),
                        ends(drain(spool, cursor, 0, 60, 100, LIMIT_BYTES)), mode.toString());
                spool.append(sized(61, 70));
                spool.append(sized(71, 80)); // 5-6 are closed now, behind the cursor, and so is 7-8
                clock.tick();
                spool.flushDurable();
                spool.pruneCommandsThrough(80);
                // The cursor stood in 5-6, which is gone: it is put back behind the cursor, not left lost.
                assertEquals(List.of("commands-00000003." + extension(mode)), segments(spool.directory()));
                spool.append(sized(81, 90));
                spool.append(sized(91, 100));
                assertEquals(List.of(90L, 100L), ends(drain(spool, cursor, 80, 100, 100, LIMIT_BYTES)),
                        mode.toString());
            }
        }
    }

    @Test
    void cursorReplayHandsARecordLargerThanTheBatchAloneAndCutsABatchByItsBytes(@TempDir Path directory)
            throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (EncryptedSpool spool = spool(forMode(directory, mode), 95, mode)) {
                spool.prepare();
                for (int i = 1; i <= 6; i++)
                    spool.append(sized(i * 10 - 9, i * 10));
                long record = recordBytes(spool.directory(), "commands-00000000." + extension(mode)) / 2;
                List<ReplicationCommand> replayed = new ArrayList<>();
                // Larger than a batch: alone in one, call after call, and never skipped.
                EncryptedSpool.ReplayCursor alone = new EncryptedSpool.ReplayCursor();
                int calls = 0;
                while (spool.replayCommands(alone, 0, 60, 10, record - 1, replayed::add) > 0)
                    calls++;
                assertEquals(6, calls, mode + ": one record per call");
                assertEquals(List.of(10L, 20L, 30L, 40L, 50L, 60L), ends(replayed), mode.toString());
                // A batch is cut by its bytes too: room for two records is room for two records.
                replayed.clear();
                EncryptedSpool.ReplayCursor byBytes = new EncryptedSpool.ReplayCursor();
                assertEquals(2, spool.replayCommands(byBytes, 0, 60, 10, 2 * record, replayed::add));
                assertEquals(List.of(10L, 20L), ends(replayed), mode.toString());
                assertEquals(2, spool.replayCommands(byBytes, 0, 60, 10, 2 * record, replayed::add));
                assertEquals(List.of(10L, 20L, 30L, 40L), ends(replayed), mode.toString());
            }
        }
    }

    @Test
    void aCursorIsNotCarriedOverToAnotherSpoolsDirectory(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            Path parent = forMode(directory, mode);
            EncryptedSpool.ReplayCursor cursor = new EncryptedSpool.ReplayCursor();
            try (EncryptedSpool first = spool(parent, 96, mode)) {
                first.prepare();
                for (int i = 1; i <= 3; i++)
                    first.append(sized(i * 10 - 9, i * 10));
                assertEquals(List.of(10L, 20L, 30L), ends(drain(first, cursor, 0, 30, 100, LIMIT_BYTES)));
            }
            try (EncryptedSpool second = spool(parent, 97, mode)) {
                second.prepare();
                for (int i = 1; i <= 3; i++)
                    second.append(sized(i * 10 - 9, i * 10));
                // A place in one spool's directory says nothing about another's: it starts from the head.
                assertEquals(List.of(10L, 20L, 30L), ends(drain(second, cursor, 0, 30, 100, LIMIT_BYTES)),
                        mode.toString());
            }
        }
    }

    @Test
    void aCursorStandingFarBehindStartsAtTheNearestMarkBehindTheOffset(@TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            try (EncryptedSpool spool = spool(forMode(directory, mode), 98, mode, LIMIT_BYTES)) {
                spool.prepare();
                int appended = 8000; // 450 bytes a record: more than three marks' worth, in one segment
                for (int i = 1; i <= appended; i++)
                    spool.append(sized(i * 10 - 9, i * 10));
                long through = appended * 10L;
                // A cursor that stands nowhere is put behind the record looked for at a mark, not by
                // reading the offsets of the two marks' worth of records before it.
                long applied = 6000L * 10;
                assertEquals(ends(spool.commandsAfter(applied)),
                        ends(drain(spool, new EncryptedSpool.ReplayCursor(), applied, through, 100, LIMIT_BYTES)),
                        mode.toString());
                assertEquals(1, spool.markJumps, mode + ": put in place at a mark, and left alone afterwards");
                // A mark whose record ends ahead of the offset looked for is not one to start at.
                applied = 6500L * 10 + 5;
                assertEquals(ends(spool.commandsAfter(applied)),
                        ends(drain(spool, new EncryptedSpool.ReplayCursor(), applied, through, 100, LIMIT_BYTES)),
                        mode.toString());
                assertEquals(2, spool.markJumps, mode.toString());
                // A cursor left far behind in a segment that is still there starts at the mark ahead of it.
                EncryptedSpool.ReplayCursor stale = new EncryptedSpool.ReplayCursor();
                assertEquals(5, drain(spool, stale, 0, 50, 100, LIMIT_BYTES).size(), mode.toString());
                assertEquals(ends(spool.commandsAfter(through - 10)),
                        ends(drain(spool, stale, through - 10, through, 100, LIMIT_BYTES)), mode.toString());
                assertEquals(3, spool.markJumps, mode + ": the cursor stood in front of the sixth record");
            }
        }
    }

    @Test
    void streamingRoundTripsOver16MiBAndOverSegmentBytesWithoutFourByteEmptySegments(@TempDir Path directory)
            throws Exception {
        byte[] large = new byte[17 * 1024 * 1024 + 13];
        for (int i = 0; i < large.length; i += 4099)
            large[i] = (byte) (i * 31 + 7);
        long bigLimit = 128L * 1024 * 1024;
        long smallSegment = 16L * 1024 * 1024; // smaller than the 17 MiB record
        for (SpoolEncryption mode : MODES) {
            Path parent = forMode(directory, mode);
            try (EncryptedSpool spool = new EncryptedSpool(parent, 101, null, KEY, mode, smallSegment, bigLimit)) {
                spool.limitCommandReads(EncryptedSpool.maxRecordBytesForFrame(32L * 1024 * 1024), 1_048_576);
                spool.prepare();
                spool.append(command("SET", "huge", 1, 100, large));
                spool.append(command("INCR", "after", 101, 120));
                // First record exceeded segmentBytes on a brand-new segment: must occupy segment 0 alone,
                // never rotating out a phantom 4-byte .pseg before writing it.
                List<String> files = segments(spool.directory());
                assertEquals(List.of("commands-00000000." + extension(mode),
                        "commands-00000001." + extension(mode)), files, mode.toString());
                assertTrue(Files.size(spool.directory().resolve(files.get(0))) > large.length,
                        mode + ": segment 0 holds the oversized record rather than a 4-byte empty header");

                List<ReplicationCommand> replayed = spool.commandsAfter(0);
                assertEquals(List.of(100L, 120L), ends(replayed), mode.toString());
                assertArrayEquals(large, replayed.get(0).arguments().get(2), mode.toString());
                assertEquals("INCR", replayed.get(1).name(), mode.toString());
            }
        }
    }

    @Test
    void limitCommandReadsEnforcesDerivedFrameCeilingAndArgumentLimitOnReplay(@TempDir Path directory)
            throws Exception {
        ReplicationCommand exact = command("SET", "k", 1, 10, "a".repeat(200).getBytes(StandardCharsets.US_ASCII));
        ReplicationCommand plusOne = command("SET", "k", 11, 20, "a".repeat(201).getBytes(StandardCharsets.US_ASCII));
        long exactFrameBytes = exact.encodedBytes();
        assertEquals(exactFrameBytes + 1, plusOne.encodedBytes());

        // AES_GCM record length is respLen + 56 == maxRecordBytesForFrame(respLen): F admitted, F+1 rejected.
        Path aesParent = forMode(directory, SpoolEncryption.AES_GCM);
        try (EncryptedSpool spool = spool(aesParent, 102, SpoolEncryption.AES_GCM, 1024 * 1024)) {
            spool.prepare();
            spool.append(exact);
            spool.limitCommandReads(EncryptedSpool.maxRecordBytesForFrame(exactFrameBytes), 64);
            assertEquals(List.of(10L), ends(spool.commandsAfter(0)));

            spool.append(plusOne);
            var exceeded = assertThrows(SpoolRecordLimitExceededException.class,
                    () -> spool.commandsAfter(0));
            assertTrue(exceeded.getMessage().contains("raise sync.engine.replication-max-frame-bytes"),
                    exceeded.getMessage());
        }

        // Plaintext mode: maxRecordBytesForFrame(F) admits F; exact record length admits L and rejects L+1.
        Path plainParent = forMode(directory, SpoolEncryption.NONE);
        try (EncryptedSpool spool = spool(plainParent, 103, SpoolEncryption.NONE, 1024 * 1024)) {
            spool.prepare();
            spool.append(exact);
            spool.limitCommandReads(EncryptedSpool.maxRecordBytesForFrame(exactFrameBytes), 64);
            assertEquals(List.of(10L), ends(spool.commandsAfter(0)));
            long exactPlainRecordLength = Files.size(spool.directory().resolve("commands-00000000.pseg")) - 4 - 4;
            spool.limitCommandReads(exactPlainRecordLength, 64);
            assertEquals(List.of(10L), ends(spool.commandsAfter(0)));
            spool.append(plusOne);
            assertThrows(SpoolRecordLimitExceededException.class, () -> spool.commandsAfter(0));
        }

        // Argument count limit enforced on replay in both encryption modes.
        ReplicationCommand fiveArgs = new ReplicationCommand("DEL",
                List.of("DEL".getBytes(StandardCharsets.US_ASCII), "a".getBytes(StandardCharsets.US_ASCII),
                        "b".getBytes(StandardCharsets.US_ASCII), "c".getBytes(StandardCharsets.US_ASCII),
                        "d".getBytes(StandardCharsets.US_ASCII)),
                1, 30);
        for (SpoolEncryption mode : MODES) {
            Path parent = forMode(directory.resolve("arglimit"), mode);
            try (EncryptedSpool spool = spool(parent, 104, mode, 1024 * 1024)) {
                spool.prepare();
                spool.append(fiveArgs);
                spool.limitCommandReads(1024 * 1024, 5);
                assertEquals(1, spool.commandsAfter(0).size(), mode.toString());
                spool.limitCommandReads(1024 * 1024, 4);
                RespProtocolException err = assertThrows(RespProtocolException.class, () -> spool.commandsAfter(0),
                        mode.toString());
                assertTrue(err.getMessage().startsWith("REPLICATION_ARGUMENT_LIMIT:"), err.getMessage());
            }
        }
    }

    @Test
    void loweredReadLimitFailsPrepareWithoutTruncatingCompleteRecordsWhileRealTornTailsStillTruncate(
            @TempDir Path directory) throws Exception {
        for (SpoolEncryption mode : MODES) {
            Path parent = forMode(directory, mode);
            Path segment;
            long intactSize;
            try (EncryptedSpool writer = spool(parent, 105, mode, 1024 * 1024)) {
                writer.fsyncPolicy(0, 1024);
                writer.prepare();
                writer.append(command("INCR", "small", 1, 10));
                writer.append(sized(11, 20)); // ~430+ bytes on disk
                segment = writer.directory().resolve("commands-00000000." + extension(mode));
                intactSize = Files.size(segment);
            }
            // Simulate crash restart (no .clean marker) with a lowered read limit smaller than the second record.
            Path marker = parent.resolve("105").resolve(".clean");
            Files.deleteIfExists(marker);
            try (EncryptedSpool lowered = spool(parent, 105, mode, 1024 * 1024)) {
                lowered.limitCommandReads(128, 1024);
                assertThrows(SpoolRecordLimitExceededException.class, lowered::prepare, mode.toString());
            }
            // Complete on-disk record MUST NOT be truncated as a torn tail!
            assertEquals(intactSize, Files.size(segment), mode + ": lowered limit must not truncate intact segment");

            // Raising the limit back recovers every intact record cleanly.
            try (EncryptedSpool restored = spool(parent, 105, mode, 1024 * 1024)) {
                restored.limitCommandReads(4096, 1024);
                restored.prepare();
                assertEquals(20L, restored.durableEndOffset(), mode.toString());
                assertEquals(List.of(10L, 20L), ends(restored.commandsAfter(0)), mode.toString());
            }

            // Now append a genuine torn tail (bogus huge length header > remaining bytes) and verify truncation still
            // works.
            Files.deleteIfExists(marker);
            Files.write(segment, new byte[]{0x7f, 0x00, 0x00, 0x01, 0x42, 0x43}, StandardOpenOption.APPEND);
            try (EncryptedSpool torn = spool(parent, 105, mode, 1024 * 1024)) {
                torn.limitCommandReads(4096, 1024);
                torn.prepare();
                assertEquals(intactSize, Files.size(segment), mode + ": real torn tail is still cut back");
                assertEquals(List.of(10L, 20L), ends(torn.commandsAfter(0)), mode.toString());
            }
        }
    }

    // ADR-053: the sidecar a channel's receive-time index is kept in across a restart.

    @Test
    void aSidecarIsSealedWithTheSpoolsKeyAndForItsOwnNameOrKeptInTheClear(@TempDir Path path) throws Exception {
        String name = IncrementalInbox.RECEIVE_TIMES_FILE;
        for (SpoolEncryption mode : MODES) {
            Path parent = forMode(path, mode);
            byte[] plain = ReceiveTimeJournal.encode(new long[]{1, 1_700_000_000_000L, 2, 1_700_000_001_000L});
            try (EncryptedSpool spool = spool(parent, 120, mode, 1024 * 1024)) {
                spool.prepare();
                assertNull(spool.readSidecar(name), mode + ": none yet");

                spool.writeSidecar(name, plain, true);
                assertArrayEquals(plain, spool.readSidecar(name), mode + ": round trip");
                byte[] onDisk = Files.readAllBytes(spool.directory().resolve(name));
                if (mode == SpoolEncryption.NONE) {
                    assertArrayEquals(plain, onDisk, "in the clear");
                } else {
                    assertFalse(Arrays.equals(plain, onDisk), "sealed: no offset or time in the clear");
                    assertEquals(plain.length + 28, onDisk.length, "the IV, the ciphertext and the tag");
                }
                try (var files = Files.list(spool.directory())) {
                    assertTrue(files.noneMatch(file -> file.getFileName().toString().endsWith(".tmp")),
                            mode + ": the temporary went with the move");
                }

                // Another sidecar of the same spool, and one that is not whole: its own AAD, and no trust.
                spool.writeSidecar(EncryptedSpool.SIDECAR_PREFIX + "other", plain, false);
                assertArrayEquals(plain, spool.readSidecar(EncryptedSpool.SIDECAR_PREFIX + "other"));
                Files.write(spool.directory().resolve(EncryptedSpool.SIDECAR_PREFIX + "short"), new byte[10]);
                if (mode == SpoolEncryption.NONE)
                    assertArrayEquals(new byte[10], spool.readSidecar(EncryptedSpool.SIDECAR_PREFIX + "short"));
                else
                    assertThrows(IOException.class,
                            () -> spool.readSidecar(EncryptedSpool.SIDECAR_PREFIX + "short"), "truncated");
            }
            // The next process, with the key: reads it. With another key: not trusted, which is a
            // failure, not an empty index passed for one.
            byte[] another = new byte[32];
            another[0] = 1;
            try (EncryptedSpool same = new EncryptedSpool(parent, 120, null, KEY, mode, 1024 * 1024, LIMIT_BYTES)) {
                same.prepare();
                assertArrayEquals(plain, same.readSidecar(name), mode + ": the key outlived the closing");
            }
            try (EncryptedSpool other = new EncryptedSpool(parent, 120, null, another, mode, 1024 * 1024,
                    LIMIT_BYTES)) {
                other.prepare();
                if (mode == SpoolEncryption.NONE)
                    assertArrayEquals(plain, other.readSidecar(name));
                else
                    assertThrows(IOException.class, () -> other.readSidecar(name), "sealed with another key");
            }
        }
    }

    @Test
    void aSidecarIsOutsideTheSpoolsByteCountNowAndAtTheNextStart(@TempDir Path path) throws Exception {
        for (SpoolEncryption mode : MODES) {
            Path parent = forMode(path, mode);
            long before;
            try (EncryptedSpool spool = spool(parent, 121, mode, 1024 * 1024)) {
                spool.prepare();
                spool.append(sized(1, 10));
                before = spool.bytes();
                // A megabyte of index, and a temporary a crash left behind: neither is stream.
                spool.writeSidecar(IncrementalInbox.RECEIVE_TIMES_FILE, new byte[1_000_000], false);
                Files.write(spool.directory().resolve(IncrementalInbox.RECEIVE_TIMES_FILE + ".tmp"), new byte[8_000]);
                assertEquals(before, spool.bytes(), mode + ": neither the sidecar nor a temporary counts");
            }
            // At the limit with room for the clean-close marker only: a sidecar counted would fail the start.
            try (EncryptedSpool next = new EncryptedSpool(parent, 121, null, KEY, mode, 1024 * 1024, before + 64)) {
                assertDoesNotThrow(next::prepare, mode.name());
                assertTrue(next.bytes() <= before + 64, mode.name());
            }
        }
    }

    /** Everything from behind {@code afterOffset} up to {@code throughOffset}, whatever calls it takes. */
    private static List<ReplicationCommand> drain(EncryptedSpool spool, EncryptedSpool.ReplayCursor cursor,
            long afterOffset, long throughOffset, int maxCommands, long maxBatchBytes) throws IOException {
        List<ReplicationCommand> commands = new ArrayList<>();
        while (spool.replayCommands(cursor, afterOffset, throughOffset, maxCommands, maxBatchBytes,
                commands::add) > 0) {
        }
        return commands;
    }

    private static ReplicationCommand command(String name, String key, long start, long end) {
        return new ReplicationCommand(name, List.of(name.getBytes(StandardCharsets.US_ASCII),
                key.getBytes(StandardCharsets.US_ASCII)), start, end);
    }

    private static ReplicationCommand command(String name, String key, long start, long end, byte[] value) {
        return new ReplicationCommand(name, List.of(name.getBytes(StandardCharsets.US_ASCII),
                key.getBytes(StandardCharsets.US_ASCII), value), start, end);
    }

    /**
     * A SET whose value is sized so that a {@link #TWO_RECORD_SEGMENT_BYTES} segment holds exactly two
     * records, plaintext or sealed.
     */
    private static ReplicationCommand sized(long start, long end) {
        return command("SET", "key", start, end, "x".repeat(380).getBytes(StandardCharsets.US_ASCII));
    }

    private static EncryptedSpool plain(Path parent, long taskId) {
        return plain(parent, taskId, TWO_RECORD_SEGMENT_BYTES);
    }

    private static EncryptedSpool plain(Path parent, long taskId, long segmentBytes) {
        return spool(parent, taskId, SpoolEncryption.NONE, segmentBytes);
    }

    private static EncryptedSpool spool(Path parent, long taskId, SpoolEncryption mode) {
        return spool(parent, taskId, mode, TWO_RECORD_SEGMENT_BYTES);
    }

    private static EncryptedSpool spool(Path parent, long taskId, SpoolEncryption mode, long segmentBytes) {
        return new EncryptedSpool(parent, taskId, null, KEY, mode, segmentBytes, LIMIT_BYTES);
    }

    private static Path forMode(Path directory, SpoolEncryption mode) throws IOException {
        return Files.createDirectories(directory.resolve(mode.name()));
    }

    private static String extension(SpoolEncryption mode) {
        return mode == SpoolEncryption.NONE ? "pseg" : "seg";
    }

    private static String segmentName(SpoolEncryption mode, int number) {
        return String.format("commands-%08d.%s", number, extension(mode));
    }

    /** The names of the segment files of a spool directory, in order. */
    private static List<String> segments(Path directory) throws IOException {
        try (var files = Files.list(directory)) {
            return files.map(file -> file.getFileName().toString())
                    .filter(name -> name.startsWith("commands-")).sorted().toList();
        }
    }

    /** What a segment added to {@code bytes()}: its size without the magic a plain one starts with. */
    private static long recordBytes(Path directory, String file) throws IOException {
        long size = Files.size(directory.resolve(file));
        return file.endsWith(".pseg") ? size - 4 : size;
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root))
            return;
        try (var paths = Files.walk(root)) {
            for (Path path : paths.sorted(java.util.Comparator.reverseOrder()).toList())
                Files.delete(path);
        }
    }

    private static List<Long> ends(List<ReplicationCommand> commands) {
        return commands.stream().map(ReplicationCommand::endOffset).toList();
    }

    private static byte[] concat(byte[]... parts) throws IOException {
        var all = new java.io.ByteArrayOutputStream();
        for (byte[] part : parts)
            all.writeBytes(part);
        return all.toByteArray();
    }

    /** The durable end is published by the timer thread: waited for, not assumed. */
    private static void awaitDurable(EncryptedSpool spool, long expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (spool.durableEndOffset() < expected && System.nanoTime() < deadline)
            Thread.sleep(5);
        assertEquals(expected, spool.durableEndOffset(), "the durable end behind the flush");
    }

    /** The prune throttle's clock: it stands still until the test moves it. */
    private static final class Clock implements LongSupplier {
        private long now = System.nanoTime();

        @Override
        public long getAsLong() {
            return now;
        }

        void tick() {
            now += TimeUnit.SECONDS.toNanos(1);
        }
    }
}
