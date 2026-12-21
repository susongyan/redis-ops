package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.KeyFilter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Constructor;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * Verifies S3 (ADR-050): runners keep reporting {@link SyncTaskRunner#occupiesSlot()} as {@code true}
 * throughout failure teardown (even after {@code phase} becomes {@code BLOCKED}/{@code FAILED} and
 * {@link SyncTaskRunner#resumableInPlace()} flips to {@code false}), and release the slot in
 * {@code finally} once channels/source have actually closed — even if reporting throws.
 */
class RunnerSlotOccupancyTest {
    @TempDir
    Path dataDir;

    @Test
    void standaloneKeepsSlotDuringFailTeardownThenReleasesEvenIfReportingThrows() {
        WorkerSyncTask task = sampleTask();
        SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
        StandaloneSyncTaskRunner runner = new StandaloneSyncTaskRunner(task, false, null,
                mock(WorkerSyncExecutionPort.class), reporter, new SpoolKeyProvider("", "NONE"), null,
                new ObjectMapper(), dataDir, 1024, Duration.ofSeconds(1), Duration.ofSeconds(10), 1, 1, 1,
                100, 1024, 64 * 1024 * 1024L, Duration.ZERO, Duration.ofSeconds(1),
                new SplitKeySettings(0, 64 * 1024, 128, 0, false), new SimpleMeterRegistry());
        ReflectionTestUtils.setField(runner, "targetFence",
                new TargetFence(task.fullSyncEpoch(), 1L, "runtime-1", "worker-1", Instant.now()));

        assertTrue(runner.occupiesSlot());
        assertTrue(runner.resumableInPlace());

        AtomicBoolean resumableDuringTransition = new AtomicBoolean(true);
        AtomicBoolean occupiesDuringTransition = new AtomicBoolean(false);
        doAnswer(invocation -> {
            resumableDuringTransition.set(runner.resumableInPlace());
            occupiesDuringTransition.set(runner.occupiesSlot());
            throw new IllegalStateException("db hiccup during report");
        }).when(reporter).transition(anyLong(), any(), any(), any(), any(), anyString());

        assertThrows(IllegalStateException.class, () -> ReflectionTestUtils.invokeMethod(runner, "fail",
                new SyncBlockedException("BLOCKED_UNSUPPORTED_COMMAND", "blocked")));

        // While fail() was running, phase was already BLOCKED (not resumable) yet slot stayed held.
        assertFalse(resumableDuringTransition.get());
        assertTrue(occupiesDuringTransition.get());
        // After fail()'s finally closed the source and drained applies, the slot is released.
        assertFalse(runner.resumableInPlace());
        assertFalse(runner.occupiesSlot());
        runner.close();
    }

    @Test
    void clusterKeepsSlotDuringChannelFailedTeardownThenReleasesEvenIfReportingThrows() throws Exception {
        WorkerSyncTask task = sampleTask();
        SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
        ClusterSyncTaskRunner runner = new ClusterSyncTaskRunner(task, false, null,
                mock(WorkerSyncExecutionPort.class), reporter, new SpoolKeyProvider("", "NONE"), null,
                new ObjectMapper(), dataDir, 1024, Duration.ofSeconds(1), Duration.ofSeconds(10), 1, 1, 1,
                100, 1024, 64 * 1024 * 1024L, Duration.ZERO, Duration.ofSeconds(1),
                new SplitKeySettings(0, 64 * 1024, 128, 0, false), new SimpleMeterRegistry());
        WorkerRedisConnectionProfile targetProfile = new WorkerRedisConnectionProfile(22L, WorkerClusterMode.STANDALONE,
                List.of("127.0.0.1:6379"), null, null, "NONE", null);
        ReflectionTestUtils.setField(runner, "targetProfile", targetProfile);

        Class<?> sourceSpecClass = Class.forName(ClusterSyncTaskRunner.class.getName() + "$SourceSpec");
        Constructor<?> specCtor = sourceSpecClass.getDeclaredConstructor(String.class, RedisEndpoint.class,
                BitSet.class);
        specCtor.setAccessible(true);
        Object spec = specCtor.newInstance("master-0", new RedisEndpoint("127.0.0.1", 6379), new BitSet());

        Class<?> channelClass = Class.forName(ClusterSyncTaskRunner.class.getName() + "$Channel");
        Constructor<?> channelCtor = channelClass.getDeclaredConstructor(ClusterSyncTaskRunner.class, sourceSpecClass,
                KeyFilter.class, long.class, int.class, int.class, long.class);
        channelCtor.setAccessible(true);
        Object channel = channelCtor.newInstance(runner, spec, new KeyFilter(java.util.List.of("*"),
                java.util.List.of()), 64L * 1024 * 1024, 1, 1, 1024L);

        assertTrue(runner.occupiesSlot());
        assertTrue(runner.resumableInPlace());

        AtomicBoolean resumableDuringTransition = new AtomicBoolean(true);
        AtomicBoolean occupiesDuringTransition = new AtomicBoolean(false);
        doAnswer(invocation -> {
            resumableDuringTransition.set(runner.resumableInPlace());
            occupiesDuringTransition.set(runner.occupiesSlot());
            throw new IllegalStateException("db hiccup during report");
        }).when(reporter).transition(anyLong(), any(), any(), any(), any(), anyString());

        assertThrows(IllegalStateException.class, () -> ReflectionTestUtils.invokeMethod(runner, "channelFailed",
                channel, new SyncBlockedException("BLOCKED_UNSUPPORTED_COMMAND", "blocked")));

        assertFalse(resumableDuringTransition.get());
        assertTrue(occupiesDuringTransition.get());
        assertFalse(runner.resumableInPlace());
        assertFalse(runner.occupiesSlot());
        runner.close();
    }

    private static WorkerSyncTask sampleTask() {
        Instant now = Instant.now();
        return new WorkerSyncTask(17L, "SYNC-17", null, 11, 22, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.INCR_SYNCING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{}", "PRESERVE", 50_000,
                100_000_000, 64L * 1024 * 1024, 1, 100, 100, "SPOOL", "START", true, "ticket", null, "test-epoch", null,
                null, 1, now, now, null);
    }
}
