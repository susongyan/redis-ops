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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/** No old segment or clock index can enter a live queue. */
class StandaloneSyncTaskRunnerSpoolLayoutTest {
    @TempDir
    Path dataDir;

    @Test
    void freshAndRecoveryNeverOpenOrEraseAnOldBuffer() throws Exception {
        Path task = Files.createDirectories(dataDir.resolve("17"));
        Path epoch = Files.createDirectories(task.resolve("epoch-test-epoch"));
        Path old = Files.write(epoch.resolve("commands-00000000.seg"), new byte[32]);
        Path legacy = Files.write(task.resolve("commands-00000000.seg"), new byte[32]);
        Path run;
        try (var first = new Fixture(dataDir, false); var second = new Fixture(dataDir, true)) {
            run = first.prepareSpool();
            var next = second.prepareSpool();
            assertEquals(epoch, run.getParent());
            assertEquals(epoch, next.getParent());
            assertFalse(run.equals(next));
            assertTrue(Files.exists(run.resolve(".owner.lock")));
        }
        assertFalse(Files.exists(run));
        assertEquals(32, Files.size(old));
        assertEquals(32, Files.size(legacy));
    }

    private static final class Fixture implements AutoCloseable {
        final StandaloneSyncTaskRunner runner;

        Fixture(Path dataDir, boolean recovery) {
            WorkerSyncTask task = mock(WorkerSyncTask.class, withSettings().mockMaker("mock-maker-inline"));
            when(task.spoolIncremental()).thenReturn(true);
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
