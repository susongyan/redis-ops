package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.domain.WorkerClusterStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterView;
import io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.cluster.RedisClusterClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Real-Redis verification for ADR-046: {@link TargetResetter#flush} queries live
 * {@code CLUSTER SLOTS} / standalone endpoints and actually empties every live master without
 * relying on the offline {@code redis_node} asset table. Disposable instances only.
 */
@EnabledIfEnvironmentVariable(named = "REDIS_SYNC_IT", matches = "true")
class TargetResetterRedisTest {
    private static List<Integer> targetClusterPorts() {
        String raw = System.getenv("SYNC_IT_TARGET_PORTS");
        if (raw == null || raw.isBlank())
            return List.of(7511, 7512, 7513);
        return Arrays.stream(raw.split(",")).map(String::trim).filter(s -> !s.isEmpty()).map(Integer::parseInt)
                .toList();
    }

    @Test
    void flushesEveryLiveClusterMasterWithoutAssetDiscoveryRows() {
        List<Integer> ports = targetClusterPorts();
        List<RedisURI> uris = ports.stream().map(port -> RedisURI.create("redis://127.0.0.1:" + port)).toList();
        RedisClusterClient clusterClient = RedisClusterClient.create(uris);
        try (var connection = clusterClient.connect()) {
            var sync = connection.sync();
            // Plant keys spread across all masters.
            for (int i = 0; i < 60; i++)
                sync.set("adr046:preexisting:" + i, "dirty-" + i);
            assertNotNull(sync.get("adr046:preexisting:0"));

            WorkerAssetReadPort clusters = mock(WorkerAssetReadPort.class);
            when(clusters.get(99L)).thenReturn(new WorkerClusterView(99L, "undiscovered-target",
                    WorkerClusterMode.CLUSTER, "7.0.10", "undiscovered-target", WorkerClusterStatus.ACTIVE));
            // Give only ONE seed endpoint: TargetResetter must discover all live masters via CLUSTER SLOTS.
            WorkerRedisConnectionProfilePort profiles = id -> new WorkerRedisConnectionProfile(id,
                    WorkerClusterMode.CLUSTER, List.of("127.0.0.1:" + ports.get(0)), null, null, "NONE", null);
            TargetResetter resetter = new TargetResetter(clusters, profiles, new RedisDataEndpointResolver(5000),
                    30, 60, 900);

            var lease = new LeaseGuard(Duration.ZERO);
            lease.grant(Duration.ofMinutes(1));
            List<TargetResetter.ResetResult> results = new ArrayList<>();
            resetter.flush(99L, 0, lease::assertValid, results::add);
            assertEquals(ports.size(), results.size(), "every live master must be flushed: " + results);
            assertTrue(results.stream().allMatch(TargetResetter.ResetResult::success), results.toString());

            // Verify every master actually has DBSIZE == 0.
            for (int port : ports) {
                RedisClient masterClient = RedisClient.create("redis://127.0.0.1:" + port);
                try (var master = masterClient.connect()) {
                    assertEquals(Long.valueOf(0L), master.sync().dbsize(), "master " + port + " must be empty");
                } finally {
                    masterClient.shutdown();
                }
            }
        } finally {
            clusterClient.shutdown();
        }
    }
}
