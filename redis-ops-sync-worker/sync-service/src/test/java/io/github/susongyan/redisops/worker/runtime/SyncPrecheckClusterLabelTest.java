package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.times;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterView;
import io.github.susongyan.redisops.worker.domain.WorkerRedisNode;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort;
import io.github.susongyan.redisops.worker.persistence.WorkerTopologyPort;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The cluster checks name the assets as the platform does, the id kept next to the name. */
class SyncPrecheckClusterLabelTest {
    @TempDir
    Path data;
    private final AtomicInteger profilesRead = new AtomicInteger();
    private final WorkerAssetReadPort clusters = mock(WorkerAssetReadPort.class);
    private final WorkerTopologyPort topology = mock(WorkerTopologyPort.class);
    private final RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
    /** Closed local ports: the checks that open a session fail at once instead of hanging. */
    private final RedisEndpoint source = new RedisEndpoint("127.0.0.1", 1), target = new RedisEndpoint("127.0.0.1", 2);

    /** Two standalone assets of the given names; the topology read answers three nodes for either. */
    private SyncPrecheckExecutor fixture(String sourceName, String targetName) throws Exception {
        return fixture(sourceName, targetName, WorkerClusterMode.STANDALONE);
    }

    private SyncPrecheckExecutor fixture(String sourceName, String targetName, WorkerClusterMode mode)
            throws Exception {
        when(clusters.get(1L)).thenReturn(new WorkerClusterView(1, sourceName, mode, "7.0.10",
                "source", WorkerClusterStatus.ACTIVE));
        when(clusters.get(2L)).thenReturn(new WorkerClusterView(2, targetName, mode, "5.0.7",
                "target", WorkerClusterStatus.ACTIVE));
        when(topology.discover(any())).thenReturn(List.of(new WorkerRedisNode("10.0.0.1", 6379, "master"),
                new WorkerRedisNode("10.0.0.2", 6379, "master"), new WorkerRedisNode("10.0.0.3", 6379, "master")));
        doAnswer(call -> ((WorkerRedisConnectionProfile) call.getArgument(0)).clusterId() == 1 ? source : target)
                .when(endpoints).resolvePrimary(any());
        doReturn("7.0.10").when(endpoints).readServerVersion(any(), eq(source));
        doReturn("5.0.7").when(endpoints).readServerVersion(any(), eq(target));
        return new SyncPrecheckExecutor(clusters, id -> {
            profilesRead.incrementAndGet();
            return new WorkerRedisConnectionProfile(id, mode, List.of("127.0.0.1:" + (1 + id)), null, null, "NONE",
                    null);
        }, topology,
                null, new ObjectMapper(), endpoints,
                new SplitKeySettingsConfig(0, 0, 128, 4 * 1024 * 1024L, 0, 0, "FAIL", 0), data, 1024, 30000, true,
                new MemoryInboxConfig(0, MemoryInboxSettings.DEFAULT_SWITCH_BYTES,
                        MemoryInboxSettings.DEFAULT_PARK_MILLIS));
    }

    @Test
    void readsSourceTopologyOncePerRunAndRefreshesTheTargetForReservedKeyCleanup() throws Exception {
        var executor = fixture("source", "target", WorkerClusterMode.CLUSTER);
        AtomicInteger sourceReads = new AtomicInteger(), targetReads = new AtomicInteger();
        doAnswer(call -> {
            boolean fromSource = ((WorkerRedisConnectionProfile) call.getArgument(0)).clusterId() == 1;
            (fromSource ? sourceReads : targetReads).incrementAndGet();
            return List.of(new RedisDataEndpointResolver.ClusterMaster(fromSource ? source : target, "node", 0, 16383));
        }).when(endpoints).resolveClusterMasters(any());

        for (int run = 1; run <= 2; run++) {
            // Closed data ports fail checks as before and must not suppress the later probes.
            assertEquals("FAILED", executor.execute(task()).status());
            assertEquals(run, sourceReads.get());
            assertEquals(2 * run, targetReads.get());
            verify(clusters, times(run)).get(1L);
            verify(clusters, times(run)).get(2L);
            // Two live versions, the 7.x -> 5.x FUNCTION probe, history, size and the fresh namespace check.
            assertEquals(6 * run, profilesRead.get());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void theClusterChecksSayTheAssetNamesWithTheirIds() throws Exception {
        var report = new ObjectMapper().readValue(fixture("源集群", "目标集群").execute(task()).reportJson(),
                new TypeReference<Map<String, Object>>() {
                });
        Map<String, String> messages = new HashMap<>();
        for (Map<String, Object> check : (List<Map<String, Object>>) report.get("checks"))
            messages.put((String) check.get("name"), check.get("status") + " " + check.get("message"));
        assertEquals("PASSED 源集群 (1) -> 目标集群 (2)", messages.get("DISTINCT_CLUSTERS"));
        assertEquals("PASSED 源集群 (1) STANDALONE 7.0.10", messages.get("SOURCE_ASSET"));
        assertEquals("PASSED 目标集群 (2) STANDALONE 5.0.7", messages.get("TARGET_ASSET"));
        assertEquals("PASSED 源集群 (1): 3 nodes", messages.get("SOURCE_CONNECTION"));
        assertEquals("PASSED 目标集群 (2): 3 nodes", messages.get("TARGET_CONNECTION"));
    }

    @Test
    void aNamelessAssetFallsBackToTheWordCluster() throws Exception {
        var report = new ObjectMapper().readValue(fixture(null, "  ").execute(task()).reportJson(),
                new TypeReference<Map<String, Object>>() {
                });
        var checks = (List<Map<String, Object>>) report.get("checks");
        var distinct = checks.stream().filter(check -> "DISTINCT_CLUSTERS".equals(check.get("name"))).findFirst()
                .orElseThrow();
        assertEquals("cluster (1) -> cluster (2)", distinct.get("message"));
    }

    private static WorkerSyncTask task() {
        Instant now = Instant.now();
        return new WorkerSyncTask(1L, "SYNC", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{\"policyVersion\":\"v3\"}",
                "PRESERVE", 50000, 100000000, 1048576, 4, 8, 8, "SPOOL", "START", true, "test", null, "epoch", null,
                null, 0, now, now, null);
    }
}
