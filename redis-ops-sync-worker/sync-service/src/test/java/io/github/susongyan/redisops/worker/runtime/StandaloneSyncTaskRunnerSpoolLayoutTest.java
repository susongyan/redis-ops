package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * Which spool directory {@code StandaloneSyncTaskRunner.prepareSpool()} picks (ADR-047): a start that
 * begins the epoch uses its own directory, a recovery falls back to the legacy layout only while the
 * task has no epoch directory yet.
 */
class StandaloneSyncTaskRunnerSpoolLayoutTest {
    @TempDir
    Path dataDir;

    @Test
    void freshStartUsesItsEpochDirectoryAndWipesOnlyItsOwnLeftovers() throws Exception {
        Path taskDirectory = Files.createDirectories(dataDir.resolve("17"));
        Path legacySegment = Files.write(taskDirectory.resolve("commands-00000000.seg"), new byte[4096]);
        Path epochDirectory = Files.createDirectories(taskDirectory.resolve("epoch-test-epoch"));
        Path ownLeftover = Files.write(epochDirectory.resolve("commands-00000000.seg"), new byte[4096]);

        try (var fixture = new Fixture(dataDir, false)) {
            assertEquals(epochDirectory, fixture.prepareSpool());

            assertFalse(Files.exists(ownLeftover));
            try (var entries = Files.list(epochDirectory)) {
                assertEquals(List.of(".owner.lock"),
                        entries.map(entry -> entry.getFileName().toString()).sorted().toList());
            }
            assertTrue(Files.exists(legacySegment));
        }
    }

    @Test
    void recoveryFallsBackToTheLegacyLayoutBeforeAnyEpochDirectory() throws Exception {
        Path taskDirectory = Files.createDirectories(dataDir.resolve("17"));
        Path legacySegment = Files.write(taskDirectory.resolve("commands-00000000.seg"), new byte[4096]);

        try (var fixture = new Fixture(dataDir, true)) {
            assertEquals(taskDirectory, fixture.prepareSpool());
            assertTrue(Files.exists(legacySegment));
        }
    }

    @Test
    void recoveryUsesItsEpochDirectoryOnceAnyEpochDirectoryExists() throws Exception {
        Path taskDirectory = Files.createDirectories(dataDir.resolve("17"));
        Path legacySegment = Files.write(taskDirectory.resolve("commands-00000000.seg"), new byte[4096]);
        Path otherEpoch = Files.createDirectories(taskDirectory.resolve("epoch-other"));
        Path otherSegment = Files.write(otherEpoch.resolve("commands-00000000.seg"), new byte[4096]);

        try (var fixture = new Fixture(dataDir, true)) {
            assertEquals(taskDirectory.resolve("epoch-test-epoch"), fixture.prepareSpool());

            // Both are older than the current epoch and are left for the retention sweep.
            assertTrue(Files.exists(legacySegment));
            assertTrue(Files.exists(otherSegment));
        }
    }

    private static final class Fixture implements AutoCloseable {
        final StandaloneSyncTaskRunner runner;

        Fixture(Path dataDir, boolean recovery) {
            WorkerSyncTask task = mock(WorkerSyncTask.class, withSettings().mockMaker("mock-maker-inline"));
            when(task.id()).thenReturn(17L);
            when(task.fullSyncEpoch()).thenReturn("test-epoch");
            // 0 (the mock's default) would refuse to start over the leftovers on disk.
            when(task.spoolLimitBytes()).thenReturn(64L * 1024 * 1024);
            runner = new StandaloneSyncTaskRunner(task, recovery, null, mock(WorkerSyncExecutionPort.class),
                    mock(SyncRunnerStateReporter.class), new SpoolKeyProvider("", "NONE"), null,
                    new ObjectMapper(), dataDir, 1024, Duration.ofSeconds(1), Duration.ofSeconds(10), 1, 1, 1,
                    100, 1024, 64 * 1024 * 1024L, Duration.ZERO, Duration.ofSeconds(1),
                    new SplitKeySettings(0, 64 * 1024, 128, 0, false),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        }

        Path prepareSpool() {
            ReflectionTestUtils.invokeMethod(runner, "prepareSpool");
            return ((EncryptedSpool) ReflectionTestUtils.getField(runner, "spool")).directory();
        }

        @Override
        public void close() {
            runner.close();
        }
    }
}
