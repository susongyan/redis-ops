package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The epoch layout of ADR-047 ({@code <data-dir>/<taskId>/epoch-<fullSyncEpoch>/[channel]}): which
 * directory a start uses, and what it finds there.
 */
class EncryptedSpoolEpochLayoutTest {
    private static final long LIMIT = 1024L * 1024;

    @Test
    void freshEpochDoesNotReadAnotherEpochsSegments(@TempDir Path path) throws Exception {
        for (String channel : new String[]{null, "master-1-6379"}) {
            Path dataDirectory = Files.createDirectories(path.resolve(channel == null ? "standalone" : "cluster"));
            try (EncryptedSpool previous = spool(dataDirectory, 31, channel, "epoch-a", false)) {
                previous.prepare();
                for (int i = 1; i <= 10; i++)
                    previous.append(command("INCR", "counter", i, i));
            }
            Path previousDirectory = under(dataDirectory.resolve("31").resolve("epoch-epoch-a"), channel);
            assertTrue(Files.exists(previousDirectory.resolve("commands-00000000.pseg")));

            try (EncryptedSpool fresh = spool(dataDirectory, 31, channel, "epoch-b", false)) {
                fresh.prepare();

                assertEquals(under(dataDirectory.resolve("31").resolve("epoch-epoch-b"), channel),
                        fresh.directory());
                assertFalse(fresh.legacyLayout());
                assertTrue(fresh.commandsAfter(0).isEmpty());
            }
            assertTrue(Files.exists(previousDirectory.resolve("commands-00000000.pseg")));
        }
    }

    @Test
    void freshEpochDoesNotReadLegacyLayoutSegments(@TempDir Path path) throws Exception {
        Path dataDirectory = Files.createDirectories(path.resolve("data"));
        try (EncryptedSpool legacy = new EncryptedSpool(dataDirectory, 32, null, SpoolEncryption.NONE, 1024, LIMIT)) {
            legacy.prepare();
            for (int i = 1; i <= 10; i++)
                legacy.append(command("INCR", "counter", i, i));
            assertTrue(legacy.legacyLayout());
        }
        Path legacySegment = dataDirectory.resolve("32").resolve("commands-00000000.pseg");

        try (EncryptedSpool fresh = spool(dataDirectory, 32, null, "epoch-b", false)) {
            fresh.prepare();

            assertEquals(dataDirectory.resolve("32").resolve("epoch-epoch-b"), fresh.directory());
            assertTrue(fresh.commandsAfter(0).isEmpty());
        }
        assertTrue(Files.exists(legacySegment));
    }

    @Test
    void freshStartWipesLeftoversOfItsOwnEpoch(@TempDir Path path) throws Exception {
        Path dataDirectory = path.resolve("data");
        Path epochDirectory = Files.createDirectories(dataDirectory.resolve("33").resolve("epoch-epoch-b"));
        Files.write(epochDirectory.resolve("commands-00000000.pseg"), new byte[4096]);
        Files.write(epochDirectory.resolve("full.rdb.enc"), new byte[4096]);
        Files.write(epochDirectory.resolve("full.rdb.enc.tmp"), new byte[4096]);
        Files.write(epochDirectory.resolve("full.meta"), new byte[64]);
        // Smaller than the leftovers: prepare() must not see them, or it would refuse to start.
        try (EncryptedSpool fresh = new EncryptedSpool(dataDirectory, 33, null, "epoch-b", false, null,
                SpoolEncryption.NONE, 1024, 1024L)) {
            fresh.prepare();

            try (var entries = Files.list(epochDirectory)) {
                assertEquals(List.of(".owner.lock"),
                        entries.map(entry -> entry.getFileName().toString()).sorted().toList());
            }
            assertEquals(0, fresh.bytes());

            fresh.append(command("SET", "key", 1, 3));
            // A new segment, not what was there before the start.
            assertTrue(Files.size(epochDirectory.resolve("commands-00000000.pseg")) < 4096);
        }
    }

    @Test
    void freshEpochIsNotBlockedByAnOldEpochLock(@TempDir Path path) throws Exception {
        Path dataDirectory = Files.createDirectories(path.resolve("data"));
        try (EncryptedSpool zombie = spool(dataDirectory, 34, null, "epoch-a", true)) {
            zombie.prepare();

            try (EncryptedSpool fresh = spool(dataDirectory, 34, null, "epoch-b", false)) {
                assertDoesNotThrow(fresh::prepare);
            }
        }
        // The lock of a directory still stops a start on that very directory.
        try (EncryptedSpool running = spool(dataDirectory, 34, null, "epoch-a", false)) {
            running.prepare();
            try (EncryptedSpool second = spool(dataDirectory, 34, null, "epoch-a", false)) {
                assertThrows(EncryptedSpool.SpoolLockedException.class, second::prepare);
            }
        }
    }

    @Test
    void recoveryContinuesEpochDirectory(@TempDir Path path) throws Exception {
        Path dataDirectory = Files.createDirectories(path.resolve("data"));
        Path epochDirectory;
        try (EncryptedSpool first = spool(dataDirectory, 35, "master-1-6379", "epoch-a", false)) {
            first.prepare();
            for (int i = 1; i <= 3; i++)
                first.append(command("INCR", "counter", i, i));
            epochDirectory = first.directory();
        }

        try (EncryptedSpool recovery = spool(dataDirectory, 35, "master-1-6379", "epoch-a", true)) {
            recovery.prepare();

            assertEquals(epochDirectory, recovery.directory());
            assertFalse(recovery.legacyLayout());
            assertEquals(List.of(1L, 2L, 3L),
                    recovery.commandsAfter(0).stream().map(ReplicationCommand::endOffset).toList());
        }
    }

    @Test
    void redoInsideTheSameEpochWipesWhatTheClosedSpoolLeft(@TempDir Path path) throws Exception {
        Path dataDirectory = Files.createDirectories(path.resolve("data"));
        Path epochDirectory;
        // The attempt that a resume redoes: its RDB, its metadata, and the commands behind it.
        try (EncryptedSpool first = spool(dataDirectory, 38, null, "epoch-a", false)) {
            first.prepare();
            first.writeRdb(new ByteArrayInputStream(new byte[4096]), 4096, null);
            first.saveFullMetadata("master-1-6379", 1_000);
            for (int i = 1; i <= 3; i++)
                first.append(command("INCR", "counter", i, i));
            epochDirectory = first.directory();
            assertEquals(4096, first.rdbBytes());
        }
        // A resume that only recovers finds all of it.
        try (EncryptedSpool recovery = spool(dataDirectory, 38, null, "epoch-a", true)) {
            recovery.prepare();
            assertTrue(recovery.fullMetadata().isPresent());
            assertEquals(4096, recovery.rdbBytes());
            assertEquals(3, recovery.commandsAfter(0).size());
        }
        // The redo on a resume (ADR-052): the old spool is closed, a fresh one takes the same
        // directory and wipes it under the lock, as the start of the epoch did.
        try (EncryptedSpool redo = spool(dataDirectory, 38, null, "epoch-a", false)) {
            redo.prepare();
            try (var entries = Files.list(epochDirectory)) {
                assertEquals(List.of(".owner.lock"),
                        entries.map(entry -> entry.getFileName().toString()).sorted().toList());
            }
            assertTrue(redo.fullMetadata().isEmpty());
            assertEquals(0, redo.rdbBytes());
            assertTrue(redo.commandsAfter(0).isEmpty());
            redo.append(command("SET", "key", 1, 3));
            assertEquals(List.of(3L),
                    redo.commandsAfter(0).stream().map(ReplicationCommand::endOffset).toList());
        }
    }

    @Test
    void recoveryFallsBackToLegacyLayoutOnlyBeforeAnyEpochDirectory(@TempDir Path path) throws Exception {
        Path dataDirectory = Files.createDirectories(path.resolve("data"));
        Path taskDirectory = dataDirectory.resolve("36");
        try (EncryptedSpool legacy = new EncryptedSpool(dataDirectory, 36, null, SpoolEncryption.NONE, 1024, LIMIT)) {
            legacy.prepare();
            for (int i = 1; i <= 3; i++)
                legacy.append(command("INCR", "counter", i, i));
        }

        try (EncryptedSpool recovery = spool(dataDirectory, 36, null, "epoch-a", true)) {
            recovery.prepare();

            assertEquals(taskDirectory, recovery.directory());
            assertTrue(recovery.legacyLayout());
            assertEquals(3, recovery.commandsAfter(0).size());
        }

        Files.createDirectories(taskDirectory.resolve("epoch-x"));
        Path legacySegment = taskDirectory.resolve("commands-00000000.pseg");
        try (EncryptedSpool later = spool(dataDirectory, 36, null, "epoch-b", true)) {
            later.prepare();

            assertEquals(taskDirectory.resolve("epoch-epoch-b"), later.directory());
            assertFalse(later.legacyLayout());
            assertTrue(later.commandsAfter(0).isEmpty());
        }
        assertTrue(Files.exists(legacySegment));
    }

    @Test
    void recoveryWithoutAnyDirectoryStartsAnEmptyEpochDirectory(@TempDir Path path) throws Exception {
        Path takeoverDirectory = path.resolve("takeover-" + UUID.randomUUID());

        try (EncryptedSpool recovery = spool(takeoverDirectory, 37, null, "epoch-a", true)) {
            recovery.prepare();

            assertEquals(takeoverDirectory.resolve("37").resolve("epoch-epoch-a"), recovery.directory());
            assertTrue(recovery.commandsAfter(0).isEmpty());
        }
    }

    @Test
    void rejectsBlankOrUnsafeEpoch() {
        assertThrows(IllegalArgumentException.class, () -> spool(Path.of("unused"), 38, null, " ", false));
        assertThrows(IllegalArgumentException.class, () -> spool(Path.of("unused"), 38, null, "a/b", false));

        assertFalse(spool(Path.of("unused"), 38, null, "0f1e2d3c-0000-0000-0000-000000000000", false).legacyLayout());
        // No epoch at all is the legacy layout, as before.
        assertTrue(new EncryptedSpool(Path.of("unused"), 38, new byte[32], 1024, LIMIT).legacyLayout());
    }

    private static EncryptedSpool spool(Path dataDirectory, long taskId, String channel, String epoch,
            boolean recovery) {
        return new EncryptedSpool(dataDirectory, taskId, channel, epoch, recovery, null, SpoolEncryption.NONE,
                1024, LIMIT);
    }

    private static Path under(Path directory, String channel) {
        return channel == null ? directory : directory.resolve(channel);
    }

    private static ReplicationCommand command(String name, String key, long start, long end) {
        return new ReplicationCommand(name, List.of(name.getBytes(StandardCharsets.US_ASCII),
                key.getBytes(StandardCharsets.US_ASCII)), start, end);
    }
}
