package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class StandaloneSyncTaskRunnerFactoryTest {
    @Test
    void redis5RuntimeVersionGateAdmitsV3ButNotV2() throws Exception {
        String endpoint = System.getenv("SYNC_TRANSACTION_TEST_REDIS5");
        org.junit.jupiter.api.Assumptions.assumeTrue(endpoint != null && !endpoint.isBlank());
        WorkerRedisConnectionProfilePort profiles = id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.STANDALONE, List.of(endpoint), null, null, "NONE", null);
        assertInstanceOf(StandaloneSyncTaskRunner.class,
                factory(profiles, 4, 10, 1).create(task("{\"policyVersion\":\"v3\"}"), false));
        var error = assertThrows(SyncBlockedException.class,
                () -> factory(profiles, 4, 10, 1).create(task("{\"policyVersion\":\"v2\"}"), false));
        org.junit.jupiter.api.Assertions.assertEquals("BLOCKED_UNSUPPORTED_REDIS_VERSION", error.reason());
    }

    @Test
    void precheckUsesPolicyVersionAndStillRejectsDowngrades() throws Exception {
        var assets = org.mockito.Mockito
                .mock(io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort.class);
        WorkerRedisConnectionProfilePort profiles = id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (6378 + id)), null, null, "NONE", null);
        var endpoints = org.mockito.Mockito.mock(RedisDataEndpointResolver.class);
        var source = new RedisEndpoint("127.0.0.1", 6379);
        var target = new RedisEndpoint("127.0.0.1", 6380);
        org.mockito.Mockito.when(endpoints.resolvePrimary(org.mockito.ArgumentMatchers.any())).thenAnswer(
                call -> ((WorkerRedisConnectionProfile) call.getArgument(0)).clusterId() == 1 ? source : target);
        org.mockito.Mockito.when(endpoints.readServerVersion(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(source))).thenReturn("5.0.14");
        org.mockito.Mockito.when(endpoints.readServerVersion(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(target))).thenReturn("5.0.14");
        var precheck = new SyncPrecheckExecutor(assets, profiles, null, null, null,
                new com.fasterxml.jackson.databind.ObjectMapper(), endpoints,
                new SplitKeySettingsConfig(0, 0, 128, 4 * 1024 * 1024L, 0, 0, "FAIL", 5000),
                Path.of("data"), 1024, 300000, false,
                new MemoryInboxConfig(0, MemoryInboxSettings.DEFAULT_SWITCH_BYTES,
                        MemoryInboxSettings.DEFAULT_PARK_MILLIS));
        org.junit.jupiter.api.Assertions.assertEquals("INFO server: source=[5.0.14] -> target=[5.0.14]",
                precheck.compatibleVersions(task("{\"policyVersion\":\"v3\"}")).message());
        org.junit.jupiter.api.Assertions.assertTrue(assertThrows(IllegalStateException.class,
                () -> precheck.compatibleVersions(task("{\"policyVersion\":\"v2\"}")))
                .getMessage().endsWith("is outside the selected command policy compatibility range"));
        org.mockito.Mockito.when(endpoints.readServerVersion(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(target))).thenReturn("7.4.2");
        org.junit.jupiter.api.Assertions.assertEquals("INFO server: source=[5.0.14] -> target=[7.4.2]",
                precheck.compatibleVersions(task("{\"policyVersion\":\"v3\"}")).message());
        org.mockito.Mockito.when(endpoints.readServerVersion(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(source))).thenReturn("7.4.2");
        org.mockito.Mockito.when(endpoints.readServerVersion(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(target))).thenReturn("5.0.14");
        assertThrows(IllegalStateException.class,
                () -> precheck.compatibleVersions(task("{\"policyVersion\":\"v3\"}")));
    }

    @Test
    void rejectsUnknownPolicyBeforeReadingCredentials() {
        var task = task("{\"policyVersion\":\"v999\"}");
        var profiles = org.mockito.Mockito.mock(WorkerRedisConnectionProfilePort.class);
        var error = assertThrows(SyncBlockedException.class, () -> factory(profiles, 4, 10, 1).create(task, false));
        org.junit.jupiter.api.Assertions.assertEquals("BLOCKED_UNSUPPORTED_COMMAND_POLICY", error.reason());
        org.mockito.Mockito.verifyNoInteractions(profiles);
    }

    @Test
    void rejectsInvalidFullApplyConcurrency() {
        assertThrows(IllegalArgumentException.class, () -> factory(0, 10, 1));
        assertThrows(IllegalArgumentException.class, () -> factory(65, 100, 1));
    }

    @Test
    void rejectsQueueSmallerThanConcurrency() {
        assertThrows(IllegalArgumentException.class, () -> factory(4, 3, 1));
    }

    @Test
    void rejectsInvalidPipelineSize() {
        assertThrows(IllegalArgumentException.class, () -> factory(4, 10, 0));
        assertThrows(IllegalArgumentException.class, () -> factory(4, 10, 10_001));
    }

    @Test
    void rejectsInvalidIncrementalPipelineSize() {
        assertThrows(IllegalArgumentException.class, () -> factory(4, 10, 100, 0));
        assertThrows(IllegalArgumentException.class, () -> factory(4, 10, 100, 10_001));
    }

    @Test
    void selectsClusterRunnerWhenEitherSideUsesClusterMode() {
        assertInstanceOf(ClusterSyncTaskRunner.class,
                factory(profiles(WorkerClusterMode.CLUSTER, WorkerClusterMode.STANDALONE), 4, 10, 1)
                        .create(task(), false));
        assertInstanceOf(ClusterSyncTaskRunner.class,
                factory(profiles(WorkerClusterMode.STANDALONE, WorkerClusterMode.CLUSTER), 4, 10, 1)
                        .create(task(), false));
        assertInstanceOf(StandaloneSyncTaskRunner.class,
                factory(profiles(WorkerClusterMode.STANDALONE, WorkerClusterMode.STANDALONE), 4, 10, 1)
                        .create(task(), false));
    }

    @Test
    void rejectsInvalidFsyncPolicy() {
        assertThrows(IllegalArgumentException.class,
                () -> factory(4, 10, 1, 100, -1, 1048576L));
        assertThrows(IllegalArgumentException.class,
                () -> factory(4, 10, 1, 100, 200, 0L));
    }

    @Test
    void passesTheFsyncPolicyToBothRunners() {
        for (WorkerClusterMode mode : List.of(WorkerClusterMode.CLUSTER, WorkerClusterMode.STANDALONE)) {
            SyncTaskRunner runner = factory(
                    profiles(mode, WorkerClusterMode.STANDALONE), 4, 10, 1, 100, 0, 4096L).create(task(), false);
            assertEquals(0L, org.springframework.test.util.ReflectionTestUtils.getField(runner,
                    "fsyncIntervalMillis"));
            assertEquals(4096L, org.springframework.test.util.ReflectionTestUtils.getField(runner,
                    "fsyncBatchBytes"));
        }
    }

    @Test
    void validatesReplicationLimitsBoundariesAndInjectsThemIntoBothRunners() {
        ReplicationLimits defaults = ReplicationLimits.defaults();
        assertEquals(128 * 1024 * 1024, defaults.maxFrameBytes());
        assertEquals(1_048_576, defaults.maxArguments());
        assertEquals(100_000, defaults.transactionMaxCommands());
        assertEquals(128L * 1024 * 1024, defaults.transactionMaxBytes());
        assertEquals(4L * 1024 * 1024, defaults.incrementalBatchMaxBytes());
        assertEquals(128L * 1024 * 1024 + 56, defaults.spoolRecordReadLimitBytes());

        assertThrows(IllegalArgumentException.class, () -> new ReplicationLimits(1023, 100, 100, 1024, 1024));
        assertThrows(IllegalArgumentException.class,
                () -> new ReplicationLimits(512 * 1024 * 1024 + 1, 100, 100, 1024, 1024));
        assertThrows(IllegalArgumentException.class, () -> new ReplicationLimits(1024, 15, 100, 1024, 1024));
        assertThrows(IllegalArgumentException.class, () -> new ReplicationLimits(1024, 10_000_001, 100, 1024, 1024));
        assertThrows(IllegalArgumentException.class, () -> new ReplicationLimits(1024, 100, 0, 1024, 1024));
        assertThrows(IllegalArgumentException.class, () -> new ReplicationLimits(1024, 100, 1_000_001, 1024, 1024));
        assertThrows(IllegalArgumentException.class, () -> new ReplicationLimits(1024, 100, 100, 1023, 1024));
        assertThrows(IllegalArgumentException.class,
                () -> new ReplicationLimits(1024, 100, 100, 512L * 1024 * 1024 + 1, 1024));
        assertThrows(IllegalArgumentException.class, () -> new ReplicationLimits(1024, 100, 100, 1024, 1023));
        assertThrows(IllegalArgumentException.class,
                () -> new ReplicationLimits(1024, 100, 100, 1024, 512L * 1024 * 1024 + 1));

        ReplicationLimits custom = new ReplicationLimits(64 * 1024 * 1024, 200_000, 50_000, 32L * 1024 * 1024,
                2L * 1024 * 1024);
        var config = new ReplicationLimitsConfig(custom.maxFrameBytes(), custom.maxArguments(),
                custom.transactionMaxCommands(), custom.transactionMaxBytes(), custom.incrementalBatchMaxBytes(),
                16L * 1024 * 1024);
        assertEquals(custom, config.limits());

        for (WorkerClusterMode mode : List.of(WorkerClusterMode.CLUSTER, WorkerClusterMode.STANDALONE)) {
            var factory = new StandaloneSyncTaskRunnerFactory(profiles(mode, WorkerClusterMode.STANDALONE), null, null,
                    null, new RedisDataEndpointResolver(1000), new com.fasterxml.jackson.databind.ObjectMapper(),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry(), Path.of("data"), 1024, 200,
                    1048576L, 1000, 300000, 4, 10, 1, 100, 4 * 1024 * 1024L, 64 * 1024 * 1024L,
                    new SplitKeySettingsConfig(0, 0, 128, 4 * 1024 * 1024L, 0, 0, "FAIL", 5000), config.limits(),
                    2000, 1000, true, true, MemoryInboxSettings.defaults());
            SyncTaskRunner runner = factory.create(task(), false);
            assertEquals(custom,
                    org.springframework.test.util.ReflectionTestUtils.getField(runner, "replicationLimits"));
        }
    }

    @Test
    void resumePolicyReachesBothRunnersAndDefaultsOn() {
        for (WorkerClusterMode mode : List.of(WorkerClusterMode.CLUSTER, WorkerClusterMode.STANDALONE)) {
            // The legacy constructor: the policy is on, as it is without the setting.
            SyncTaskRunner legacy = factory(profiles(mode, WorkerClusterMode.STANDALONE), 4, 10, 1).create(task(),
                    false);
            assertEquals(true,
                    org.springframework.test.util.ReflectionTestUtils.getField(legacy, "freshFullOnResume"));
            for (boolean fresh : new boolean[]{true, false}) {
                SyncTaskRunner runner = factory(mode, fresh, true).create(task(), false);
                assertEquals(fresh,
                        org.springframework.test.util.ReflectionTestUtils.getField(runner, "freshFullOnResume"));
            }
        }
    }

    /** ADR-053: the absolute-expiry switch reaches both runners, and is on without the setting. */
    @Test
    void absoluteExpiryReachesBothRunnersAndDefaultsOn() {
        for (WorkerClusterMode mode : List.of(WorkerClusterMode.CLUSTER, WorkerClusterMode.STANDALONE)) {
            SyncTaskRunner legacy = factory(profiles(mode, WorkerClusterMode.STANDALONE), 4, 10, 1).create(task(),
                    false);
            assertEquals(true,
                    org.springframework.test.util.ReflectionTestUtils.getField(legacy, "absoluteExpiryEnabled"));
            for (boolean enabled : new boolean[]{true, false}) {
                SyncTaskRunner runner = factory(mode, true, enabled).create(task(), false);
                assertEquals(enabled,
                        org.springframework.test.util.ReflectionTestUtils.getField(runner, "absoluteExpiryEnabled"));
            }
        }
    }

    /**
     * ADR-055: a MEMORY task's runner gets the pool, the switch bytes and the park time; a SPOOL task's
     * runner gets none whatever the worker's settings; the legacy constructor gives a MEMORY task the
     * defaults.
     */
    @Test
    void memoryInboxReachesBothRunnersForMemoryTasksOnly() {
        MemoryInboxSettings settings = new MemoryInboxSettings(256L * 1024 * 1024, 4096, 5000);
        for (WorkerClusterMode mode : List.of(WorkerClusterMode.CLUSTER, WorkerClusterMode.STANDALONE)) {
            SyncTaskRunner memory = factory(mode, true, true, settings).create(task("{}", "MEMORY"), false);
            assertEquals(settings.budgetBytes(),
                    ((MemoryInboxPool) org.springframework.test.util.ReflectionTestUtils.getField(memory,
                            "memoryPool")).budgetBytes());
            assertEquals(settings.switchBytes(),
                    org.springframework.test.util.ReflectionTestUtils.getField(memory, "memorySwitchBytes"));
            assertEquals(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(settings.parkMillis()),
                    org.springframework.test.util.ReflectionTestUtils.getField(memory, "memoryParkNanos"));
            org.junit.jupiter.api.Assertions.assertNull(org.springframework.test.util.ReflectionTestUtils.getField(
                    factory(mode, true, true, settings).create(task(), false), "memoryPool"));
            SyncTaskRunner legacy = factory(profiles(mode, WorkerClusterMode.STANDALONE), 4, 10, 1)
                    .create(task("{}", "MEMORY"), false);
            assertEquals(MemoryInboxSettings.defaults().budgetBytes(),
                    ((MemoryInboxPool) org.springframework.test.util.ReflectionTestUtils.getField(legacy,
                            "memoryPool")).budgetBytes());
            org.junit.jupiter.api.Assertions.assertNull(
                    org.springframework.test.util.ReflectionTestUtils.getField(factory(profiles(mode,
                            WorkerClusterMode.STANDALONE), 4, 10, 1).create(task(), false), "memoryPool"));
        }
        assertEquals(MemoryInboxSettings.defaults().parkMillis(), MemoryInboxSettings.DEFAULT_PARK_MILLIS);
        assertEquals(Runtime.getRuntime().maxMemory() / MemoryInboxSettings.AUTO_BUDGET_SHARE,
                MemoryInboxSettings.defaults().budgetBytes());
        assertThrows(IllegalArgumentException.class, () -> new MemoryInboxSettings(1024, 32, 1000));
        assertThrows(IllegalArgumentException.class, () -> new MemoryInboxSettings(1024 * 1024, 0, 1000));
        assertThrows(IllegalArgumentException.class, () -> new MemoryInboxSettings(1024 * 1024, 32, 999));
    }

    private static StandaloneSyncTaskRunnerFactory factory(WorkerClusterMode mode, boolean freshFullOnResume,
            boolean absoluteExpiry) {
        return factory(mode, freshFullOnResume, absoluteExpiry, MemoryInboxSettings.defaults());
    }

    private static StandaloneSyncTaskRunnerFactory factory(WorkerClusterMode mode, boolean freshFullOnResume,
            boolean absoluteExpiry, MemoryInboxSettings memoryInbox) {
        return new StandaloneSyncTaskRunnerFactory(profiles(mode, WorkerClusterMode.STANDALONE), null, null, null,
                new RedisDataEndpointResolver(1000), new com.fasterxml.jackson.databind.ObjectMapper(),
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry(), Path.of("data"), 1024, 200,
                1048576L, 1000, 300000, 4, 10, 1, 100, 4 * 1024 * 1024L, 64 * 1024 * 1024L,
                new SplitKeySettingsConfig(0, 0, 128, 4 * 1024 * 1024L, 0, 0, "FAIL", 5000),
                new ReplicationLimitsConfig(1024, 100, 100, 1024, 1024, 1024).limits(), 2000, 1000,
                freshFullOnResume, absoluteExpiry, memoryInbox);
    }

    private static StandaloneSyncTaskRunnerFactory factory(int concurrency, int queueCapacity,
            int pipelineSize) {
        return factory(null, concurrency, queueCapacity, pipelineSize, 100);
    }

    private static StandaloneSyncTaskRunnerFactory factory(int concurrency, int queueCapacity, int pipelineSize,
            int incrementalPipelineSize, long fsyncIntervalMillis, long fsyncBatchBytes) {
        return factory(null, concurrency, queueCapacity, pipelineSize, incrementalPipelineSize, fsyncIntervalMillis,
                fsyncBatchBytes);
    }

    private static StandaloneSyncTaskRunnerFactory factory(WorkerRedisConnectionProfilePort profiles,
            int concurrency, int queueCapacity, int pipelineSize, int incrementalPipelineSize,
            long fsyncIntervalMillis, long fsyncBatchBytes) {
        return new StandaloneSyncTaskRunnerFactory(profiles, null, null, null,
                new RedisDataEndpointResolver(1000), new com.fasterxml.jackson.databind.ObjectMapper(),
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry(),
                Path.of("data"), 1024, fsyncIntervalMillis, fsyncBatchBytes, 1000, 300000, concurrency,
                queueCapacity, pipelineSize, incrementalPipelineSize,
                4 * 1024 * 1024L, 64 * 1024 * 1024L,
                new SplitKeySettingsConfig(0, 0, 128, 4 * 1024 * 1024L, 0, 0, "FAIL", 5000), 2000, 1000);
    }

    private static StandaloneSyncTaskRunnerFactory factory(int concurrency, int queueCapacity, int pipelineSize,
            int incrementalPipelineSize) {
        return factory(null, concurrency, queueCapacity, pipelineSize, incrementalPipelineSize);
    }

    private static StandaloneSyncTaskRunnerFactory factory(WorkerRedisConnectionProfilePort profiles,
            int concurrency, int queueCapacity, int pipelineSize) {
        return factory(profiles, concurrency, queueCapacity, pipelineSize, 100);
    }

    private static StandaloneSyncTaskRunnerFactory factory(WorkerRedisConnectionProfilePort profiles,
            int concurrency, int queueCapacity, int pipelineSize, int incrementalPipelineSize) {
        return factory(profiles, concurrency, queueCapacity, pipelineSize, incrementalPipelineSize, 200, 1048576L);
    }

    private static WorkerRedisConnectionProfilePort profiles(WorkerClusterMode source, WorkerClusterMode target) {
        return clusterId -> new WorkerRedisConnectionProfile(clusterId, clusterId == 1 ? source : target,
                List.of("127.0.0.1:6379"), null, null, "NONE", null);
    }

    private static WorkerSyncTask task() {
        return task("{}");
    }
    private static WorkerSyncTask task(String policy) {
        return task(policy, "SPOOL");
    }
    private static WorkerSyncTask task(String policy, String bufferMode) {
        Instant now = Instant.now();
        return new WorkerSyncTask(1L, "SYNC-1", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0,
                "[\"*\"]", "[]", policy, "PRESERVE", 50_000, 100_000_000, 1024 * 1024, 4, 8, 8, bufferMode, "START",
                true, "test", null, "epoch", null, null, 0, now, now, null);
    }
}
