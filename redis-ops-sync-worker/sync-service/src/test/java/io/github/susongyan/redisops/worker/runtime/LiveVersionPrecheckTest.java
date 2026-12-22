package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort;
import io.github.susongyan.redisops.worker.protocol.RedisErrorException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.Set;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class LiveVersionPrecheckTest {
    private final WorkerAssetReadPort assets = mock(WorkerAssetReadPort.class);
    private final RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
    private final RedisEndpoint source = new RedisEndpoint("source", 6379);
    private final RedisEndpoint extra = new RedisEndpoint("extra", 6379);
    private final RedisEndpoint target = new RedisEndpoint("target", 6379);
    /** FUNCTION LIST answers per source node; a node missing here has no library. */
    private final Map<RedisEndpoint, List<String>> libraries = new HashMap<>();
    /** Nodes whose FUNCTION LIST fails. */
    private final Map<RedisEndpoint, Exception> functionFailures = new HashMap<>();
    private final List<RedisEndpoint> functionQueries = new CopyOnWriteArrayList<>();

    /** Source masters on 5.0.14 and 6.2.6, target on 7.4.2: an upgrade, nothing to relax. */
    private SyncPrecheckExecutor fixture(WorkerClusterMode mode, boolean downgradeMigration) throws Exception {
        return fixture(mode, downgradeMigration, "5.0.14", "6.2.6", "7.4.2");
    }

    private SyncPrecheckExecutor fixture(WorkerClusterMode mode, boolean downgradeMigration, String sourceVersion,
            String extraVersion, String targetVersion) throws Exception {
        WorkerRedisConnectionProfilePort profiles = id -> new WorkerRedisConnectionProfile(id,
                id == 1 ? mode : WorkerClusterMode.STANDALONE, List.of("seed:6379"), "master", null, "NONE", null);
        doAnswer(call -> ((WorkerRedisConnectionProfile) call.getArgument(0)).clusterId() == 1 ? source : target)
                .when(endpoints).resolvePrimary(any());
        when(endpoints.resolveClusterMasters(any())).thenReturn(List.of(
                new RedisDataEndpointResolver.ClusterMaster(source, "one", 0, 4000),
                new RedisDataEndpointResolver.ClusterMaster(source, "one", 4001, 8000),
                new RedisDataEndpointResolver.ClusterMaster(extra, "two", 8001, 16383)));
        when(endpoints.readServerVersion(any(), eq(source))).thenReturn(sourceVersion);
        when(endpoints.readServerVersion(any(), eq(extra))).thenReturn(extraVersion);
        when(endpoints.readServerVersion(any(), eq(target))).thenReturn(targetVersion);
        functionQueries.clear();
        return new SyncPrecheckExecutor(assets, profiles, null, null, null, new ObjectMapper(), endpoints,
                new SplitKeySettingsConfig(67108864, 0, 512, 4194304, 503316480, 0, "FAIL", 5000),
                Path.of("data"), 1024, 30000, downgradeMigration,
                new MemoryInboxConfig(0, MemoryInboxSettings.DEFAULT_SWITCH_BYTES,
                        MemoryInboxSettings.DEFAULT_PARK_MILLIS)) {
            @Override
            List<String> functionLibraries(WorkerRedisConnectionProfile profile, RedisEndpoint node,
                    int database, long taskId) throws java.io.IOException {
                functionQueries.add(node);
                Exception failure = functionFailures.get(node);
                if (failure instanceof java.io.IOException io)
                    throw io;
                if (failure != null)
                    throw (RuntimeException) failure;
                return libraries.getOrDefault(node, List.of());
            }
        };
    }

    /** Source masters at 7.0.10, target at 5.0.7: the downgrade ADR-042 is about. */
    private SyncPrecheckExecutor downgrade(WorkerClusterMode mode, boolean switchOn) throws Exception {
        return fixture(mode, switchOn, "7.0.10", "7.0.10", "5.0.7");
    }

    private static WorkerSyncTask task(Long relation) {
        Instant now = Instant.now();
        return new WorkerSyncTask(1L, "SYNC", relation, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{\"policyVersion\":\"v3\"}",
                "PRESERVE", 50000, 100000000, 1048576, 4, 8, 8, "SPOOL", "START", true, "test", null, "epoch", null,
                null, 0,
                now, now, null);
    }

    private static SyncPrecheckExecutor.VersionVerdict check(SyncPrecheckExecutor executor, Long relation)
            throws Exception {
        return executor.compatibleVersions(task(relation));
    }

    @Test
    void clusterChecksAllDistinctMastersWithoutReadingAssetVersion() throws Exception {
        var executor = fixture(WorkerClusterMode.CLUSTER, false);
        assertTrue(check(executor, null).message().contains("source=[5.0.14, 6.2.6]"));
        verify(endpoints, times(1)).readServerVersion(any(), eq(source));
        verify(endpoints, times(1)).readServerVersion(any(), eq(extra));
        verify(endpoints, times(1)).readServerVersion(any(), eq(target));
        verifyNoInteractions(assets);
        when(endpoints.readServerVersion(any(), eq(extra))).thenReturn("7.5.0");
        var error = assertThrows(IllegalStateException.class, () -> check(executor, null));
        assertTrue(error.getMessage().contains("newer Redis"));
    }

    @Test
    void versionProbeRequiresANonemptyTopologyAndChecksEveryDistinctMaster() throws Exception {
        var executor = fixture(WorkerClusterMode.CLUSTER, false);
        int count = 257;
        var nodes = java.util.stream.IntStream.range(0, count)
                .mapToObj(i -> new RedisDataEndpointResolver.ClusterMaster(new RedisEndpoint("node", 7000 + i),
                        "master-" + i, i * 16384 / count, (i + 1) * 16384 / count - 1))
                .toList();
        when(endpoints.resolveClusterMasters(any())).thenReturn(nodes).thenReturn(List.of());
        when(endpoints.readServerVersion(any(), any())).thenReturn("7.0.10");
        assertFalse(check(executor, null).failed());
        verify(endpoints, times(count + 1)).readServerVersion(any(), any());
        assertThrows(IllegalStateException.class, () -> check(executor, null));
    }

    @Test
    void newerMigrationFailsWithTheSwitchOffAndPassesAsADowngradeWithItOn() throws Exception {
        var refused = assertThrows(IllegalStateException.class,
                () -> check(downgrade(WorkerClusterMode.CLUSTER, false), null));
        assertEquals("migration from newer Redis to older Redis is not certified: 7.0.10 -> 5.0.7",
                refused.getMessage());
        assertTrue(functionQueries.isEmpty());

        var verdict = check(downgrade(WorkerClusterMode.CLUSTER, true), null);
        assertTrue(verdict.downgrade());
        assertFalse(verdict.failed());
        assertEquals("INFO server: source=[7.0.10, 7.0.10] -> target=[5.0.7]"
                + "（降级迁移：全量按目标端版本重编码，增量阶段的风险见 DOWNGRADE_RISK）", verdict.message());
        assertEquals("7.0", verdict.sourceLabel());
        assertEquals("5.0", verdict.targetLabel());
        // Both distinct masters are read; the two slot ranges on one node are one query.
        assertEquals(2, functionQueries.size());
        assertEquals(Set.of(source, extra), Set.copyOf(functionQueries));

        // A disaster recovery task is not relaxed by the switch.
        var executor = downgrade(WorkerClusterMode.CLUSTER, true);
        var dr = assertThrows(IllegalStateException.class, () -> check(executor, 3L));
        assertTrue(dr.getMessage().startsWith("disaster recovery requires matching Redis major.minor versions"),
                dr.getMessage());
        assertTrue(functionQueries.isEmpty());
    }

    @Test
    void sameVersionAndUpgradeMigrationsAreNotDowngrades() throws Exception {
        var same = check(fixture(WorkerClusterMode.CLUSTER, true, "7.0.10", "7.0.10", "7.0.10"), null);
        assertFalse(same.downgrade());
        assertEquals("INFO server: source=[7.0.10, 7.0.10] -> target=[7.0.10]", same.message(),
                () -> "actual=[" + same.message() + "]");
        var upgrade = check(fixture(WorkerClusterMode.CLUSTER, true, "7.0.10", "7.0.10", "7.2.17"), null);
        assertFalse(upgrade.downgrade());
        assertTrue(functionQueries.isEmpty());
    }

    @Test
    void aFunctionLibraryOnA7SourceFailsADowngradeToATargetBefore7() throws Exception {
        libraries.put(extra, List.of("mylib"));
        var error = assertThrows(IllegalStateException.class,
                () -> check(downgrade(WorkerClusterMode.CLUSTER, true), null));
        assertEquals("source carries a Redis Function library (mylib), which target Redis 5.0 does not support: "
                + "Functions need Redis 7.0", error.getMessage());
        libraries.put(source, List.of("other"));
        libraries.put(extra, List.of("mylib", "mylib", "other"));
        var again = assertThrows(IllegalStateException.class,
                () -> check(downgrade(WorkerClusterMode.CLUSTER, true), null));
        assertTrue(again.getMessage().startsWith("source carries a Redis Function library (other, mylib), which"),
                again.getMessage());
    }

    @Test
    void functionLibrariesAreNotReadWhenTheTargetIsAtLeast7() throws Exception {
        libraries.put(source, List.of("mylib"));
        functionFailures.put(extra, new java.io.IOException("Connection reset"));
        var verdict = check(fixture(WorkerClusterMode.CLUSTER, true, "7.4.2", "7.4.2", "7.0.10"), null);
        assertTrue(verdict.downgrade());
        assertTrue(functionQueries.isEmpty());
        // Without the switch a downgrade is refused whatever the target version.
        assertThrows(IllegalStateException.class,
                () -> check(fixture(WorkerClusterMode.CLUSTER, false, "7.4.2", "7.4.2", "7.0.10"), null));
    }

    @Test
    void functionLibrariesAreNotReadWhenTheSourceIsBefore7() throws Exception {
        functionFailures.put(source, new java.io.IOException("Connection reset"));
        var verdict = check(fixture(WorkerClusterMode.CLUSTER, true, "6.2.6", "6.2.6", "5.0.14"), null);
        assertTrue(verdict.downgrade());
        assertEquals("6.2", verdict.sourceLabel());
        assertEquals("5.0", verdict.targetLabel());
        assertTrue(functionQueries.isEmpty());
    }

    @Test
    void anUnreadableFunctionListFailsTheDowngradeAndNamesTheNode() throws Exception {
        functionFailures.put(extra,
                new RedisErrorException("FUNCTION LIST",
                        "NOPARAM this user has no permissions to access the FUNCTION command"));
        var error = assertThrows(IllegalStateException.class,
                () -> check(downgrade(WorkerClusterMode.CLUSTER, true), null));
        assertEquals("source node extra:6379 Function library cannot be read: FUNCTION LIST failed: "
                + "NOPARAM this user has no permissions to access the FUNCTION command", error.getMessage());
        assertEquals(2, functionQueries.size());
        assertEquals(Set.of(source, extra), Set.copyOf(functionQueries));
    }

    @Test
    void sentinelUsesResolvedPrimaryAndDisasterRecoveryRequiresMatchingVersions() throws Exception {
        var executor = fixture(WorkerClusterMode.SENTINEL, false);
        assertTrue(check(executor, null).message().contains("5.0.14"));
        verify(endpoints, times(2)).resolvePrimary(any());
        assertThrows(IllegalStateException.class, () -> check(executor, 3L));
        when(endpoints.readServerVersion(any(), eq(target))).thenReturn("5.0.4");
        assertTrue(check(executor, 3L).message().contains("5.0.4"));
    }

    @Test
    void aStandaloneDowngradeReadsTheResolvedPrimary() throws Exception {
        libraries.put(source, List.of("mylib"));
        var error = assertThrows(IllegalStateException.class,
                () -> check(downgrade(WorkerClusterMode.SENTINEL, true), null));
        assertTrue(error.getMessage().contains("Redis Function library (mylib)"), error.getMessage());
        assertEquals(List.of(source), functionQueries);
    }

    @Test
    void nodeFailureDoesNotFallBackToMetadataOrLeakServerError() throws Exception {
        var executor = fixture(WorkerClusterMode.CLUSTER, false);
        when(endpoints.readServerVersion(any(), eq(extra))).thenThrow(new java.io.IOException("private-response"));
        var error = assertThrows(IllegalStateException.class, () -> check(executor, null));
        assertTrue(error.getMessage().contains("source node extra:6379"));
        assertFalse(error.getMessage().contains("private-response"));
        verifyNoInteractions(assets);
    }

    @Test
    void rejectsEmptyClusterTopology() throws Exception {
        var executor = fixture(WorkerClusterMode.CLUSTER, false);
        when(endpoints.resolveClusterMasters(any())).thenReturn(List.of());
        assertThrows(IllegalStateException.class, () -> check(executor, null));
    }

    @Test
    void aFailedLookupIsRetriedAndChangedRoutingDoesNotReuseAnOldPrimary() throws Exception {
        var masters = fixture(WorkerClusterMode.SENTINEL, false).new Masters();
        doThrow(new java.io.IOException("unavailable")).doReturn(source, extra)
                .when(endpoints).resolvePrimary(any());
        try (var original = new WorkerRedisConnectionProfile(1, WorkerClusterMode.SENTINEL, List.of("seed:6379"),
                "first", null, "NONE", null);
                var changed = new WorkerRedisConnectionProfile(1, WorkerClusterMode.SENTINEL, List.of("seed:6379"),
                        "second", null, "NONE", null)) {
            verify(endpoints, never()).resolvePrimary(any());
            assertThrows(java.io.IOException.class, () -> masters.get(original));
            assertEquals(List.of(source), masters.get(original));
            assertEquals(List.of(source), masters.get(original));
            assertEquals(List.of(extra), masters.get(changed));
            verify(endpoints, times(3)).resolvePrimary(any());
        }
    }
}
