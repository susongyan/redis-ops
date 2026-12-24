package io.github.susongyan.redisops.platform.bootstrap;

import io.github.susongyan.redisops.platform.domain.asset.*;
import io.github.susongyan.redisops.platform.infrastructure.redis.LettuceRedisValidationAdapter;
import io.lettuce.core.RedisURI;
import io.lettuce.core.RedisClient;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.SlotHash;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "LAB_A_PID", matches = "[0-9]+")
@EnabledIfEnvironmentVariable(named = "LAB_REDIS_AUTH", matches = "[a-f0-9]{48}")
class TtlClusterLabTest {
    private RedisURI child(String name) {
        int port = Integer.parseInt(System.getenv(name));
        var uri = RedisURI.Builder.redis("127.0.0.1", port)
                .withPassword(System.getenv("LAB_REDIS_AUTH").toCharArray()).build();
        var client = RedisClient.create(uri);
        try (var connection = client.connect()) {
            assertTrue(connection.sync().info("server").lines()
                    .anyMatch(line -> line.equals("process_id:" + System.getenv(name + "_PID"))));
        } finally {
            client.shutdown();
        }
        return uri;
    }

    @Test
    @Timeout(45)
    void routesAcrossThreePrimariesAfterPromotionAndDoesNotTouchOtherCluster() {
        var a = child("LAB_A");
        var b = child("LAB_B");
        var first = RedisClusterClient.create(a);
        var second = RedisClusterClient.create(b);
        var adapter = new LettuceRedisValidationAdapter(id -> {
            assertEquals(1, id);
            return new RedisConnectionProfile(id, ClusterMode.CLUSTER, List.of("127.0.0.1:" + a.getPort()),
                    null, null, "PASSWORD", System.getenv("LAB_REDIS_AUTH").toCharArray());
        });
        try (var primary = first.connect(); var isolated = second.connect()) {
            assertEquals(3, adapter.scanShards(1, 0).size());
            List<String> keys = new ArrayList<>();
            for (int p = 0; p < 64; p++)
                keys.add("cluster:" + p);
            assertEquals(3, keys.stream().map(k -> first.getPartitions().getPartitionBySlot(SlotHash.getSlot(k))
                    .getNodeId()).distinct().count());
            for (String key : keys) {
                primary.sync().set(key, "fixture");
                isolated.sync().set(key, "fixture");
            }
            var batch = keys.stream().map(TtlLabFixture::bytes).toList();
            var applied = adapter.applyTtlIfUnchangedBatch(1, 0, batch, -1, 600);
            assertEquals(keys.size(), applied.size());
            assertTrue(applied.stream().allMatch(result -> result.applied()));
            for (String key : keys) {
                assertTrue(primary.sync().ttl(key) > 500);
                assertEquals(-1L, isolated.sync().ttl(key));
            }
        } finally {
            adapter.shutdown();
            first.shutdown();
            second.shutdown();
        }
    }
}
