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
@org.junit.jupiter.api.TestMethodOrder(org.junit.jupiter.api.MethodOrderer.OrderAnnotation.class)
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

    private LettuceRedisValidationAdapter adapter(RedisURI a) {
        return new LettuceRedisValidationAdapter(id -> {
            assertEquals(1, id);
            return new RedisConnectionProfile(id, ClusterMode.CLUSTER, List.of("127.0.0.1:" + a.getPort()),
                    null, null, "PASSWORD", System.getenv("LAB_REDIS_AUTH").toCharArray());
        });
    }

    @Test
    @Timeout(45)
    @org.junit.jupiter.api.Order(1)
    void routesAcrossThreePrimariesAfterPromotionAndDoesNotTouchOtherCluster() {
        var a = child("LAB_A");
        var b = child("LAB_B");
        var first = RedisClusterClient.create(a);
        var second = RedisClusterClient.create(b);
        var adapter = adapter(a);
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

    @Test
    @Timeout(45)
    @org.junit.jupiter.api.Order(2)
    void promotionBetweenScanAndApplyInvalidatesCursorAndPreservesBusinessExpiry() throws Exception {
        var a = child("LAB_A");
        var b = child("LAB_B");
        var primary = child("LAB_PRIMARY");
        var standby = child("LAB_STANDBY");
        var adapter = adapter(a);
        var client = RedisClient.create();
        var first = RedisClusterClient.create(a);
        var second = RedisClusterClient.create(b);
        try (var seed = client.connect(a);
                var old = client.connect(primary);
                var next = client.connect(standby);
                var cluster = first.connect();
                var control = second.connect()) {
            String id = old.sync().clusterMyId();
            var keys = java.util.stream.IntStream.range(0, 1000).mapToObj(i -> "promotion:" + i)
                    .filter(k -> first.getPartitions().getPartitionBySlot(SlotHash.getSlot(k)).getNodeId().equals(id))
                    .limit(32).toList();
            assertEquals(32, keys.size());
            for (String key : keys) {
                old.sync().set(key, "fixture");
                control.sync().set(key, "fixture");
            }
            var page = adapter.scan(1, 0, id, "0", 1);
            assertNotEquals("0", page.nextCursor());
            var scan = adapter.scan(1, 0, id, "0", 10000);
            assertEquals("0", scan.nextCursor());
            var observed = scan.keys().stream().map(k -> new String(k.bytes(), java.nio.charset.StandardCharsets.UTF_8))
                    .toList();
            assertTrue(observed.containsAll(keys));
            assertTrue(old.sync().expire(keys.getFirst(), 3600));
            assertEquals("OK", next.sync().clusterFailover(false));
            String promoted = next.sync().clusterMyId();
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(15);
            while (adapter.scanShards(1, 0).stream().noneMatch(shard -> shard.id().equals(promoted))) {
                assertTrue(System.nanoTime() < deadline, "promotion not visible to seed");
                Thread.sleep(50);
            }
            var former = seed.sync().clusterNodes().lines().filter(line -> line.startsWith(id + " "))
                    .findFirst().orElseThrow().split("\\s+");
            System.out.printf("lab formerMaster=%b slotFields=%d scanOwners=%d%n", former[2].contains("master"),
                    former.length - 8, adapter.scanShards(1, 0).size());
            assertEquals(3, adapter.scanShards(1, 0).size());
            assertThrows(IllegalStateException.class, () -> adapter.scan(1, 0, id, page.nextCursor(), 1));
            var batch = keys.stream().map(TtlLabFixture::bytes).toList();
            var results = adapter.applyTtlIfUnchangedBatch(1, 0, batch.subList(0, 2), -1, 600);
            assertTrue(results.getFirst().skipped());
            assertTrue(results.getLast().applied());
            assertEquals(List.of(true), adapter.unlinkIfPresentBatch(1, 0, List.of(batch.get(2))));
            assertTrue(next.sync().ttl(keys.getFirst()) > 3500);
            assertTrue(next.sync().ttl(keys.get(1)) > 550);
            assertEquals(-2L, next.sync().ttl(keys.get(2)));
            for (String key : keys)
                assertEquals(-1L, control.sync().ttl(key));
        } finally {
            adapter.shutdown();
            first.shutdown();
            second.shutdown();
            client.shutdown();
        }
    }

    @Test
    @org.junit.jupiter.api.Order(3)
    @Timeout(45)
    void migratingSlotRejectsStaleWritesAndStopsLaterGroups() {
        var source = child("LAB_A");
        var target = child("LAB_STANDBY");
        var client = RedisClient.create();
        var cluster = RedisClusterClient.create(source);
        var control = RedisClusterClient.create(child("LAB_B"));
        var adapter = adapter(source);
        try (var from = client.connect(source);
                var to = client.connect(target);
                var routes = cluster.connect();
                var other = control.connect()) {
            var a = from.sync();
            var b = to.sync();
            String src = a.clusterMyId(), dst = b.clusterMyId();
            var keys = java.util.stream.IntStream.range(0, 1000).mapToObj(i -> "move:" + i)
                    .filter(k -> cluster.getPartitions().getPartitionBySlot(SlotHash.getSlot(k)).getNodeId()
                            .equals(src))
                    .filter(k -> a.clusterCountKeysInSlot(SlotHash.getSlot(k)) == 0).limit(2).toList();
            assertEquals(2, keys.size());
            String moved = keys.getFirst(), prefix = keys.getLast();
            int slot = SlotHash.getSlot(moved);
            assertNotEquals(slot, SlotHash.getSlot(prefix));
            String later = java.util.stream.IntStream.range(0, 1000).mapToObj(i -> "later:" + i)
                    .filter(k -> cluster.getPartitions().getPartitionBySlot(SlotHash.getSlot(k)).getNodeId()
                            .equals(dst))
                    .findFirst().orElseThrow();
            a.set(moved, "fixture");
            a.set(prefix, "fixture");
            b.set(later, "fixture");
            other.sync().set(moved, "fixture");
            assertEquals("OK", b.clusterSetSlotImporting(slot, src));
            assertEquals("OK", a.clusterSetSlotMigrating(slot, dst));
            assertEquals("OK",
                    a.migrate("127.0.0.1", target.getPort(), 0, 3000, new io.lettuce.core.MigrateArgs<String>()
                            .auth(System.getenv("LAB_REDIS_AUTH").toCharArray()).key(moved)));
            var failure = assertThrows(
                    io.github.susongyan.redisops.platform.domain.validation.RedisValidationPort.UnlinkFailure.class,
                    () -> adapter.unlinkIfPresentBatch(1, 0, List.of(TtlLabFixture.bytes(prefix),
                            TtlLabFixture.bytes(moved), TtlLabFixture.bytes(later))));
            assertTrue(failure.getCause().getMessage().startsWith("ASK "));
            assertEquals(1, failure.confirmed());
            assertEquals(2, failure.unaffected());
            assertEquals(1, failure.unsent());
            assertEquals(0, failure.unknown());
            assertEquals(-2L, a.ttl(prefix));
            assertEquals(-1L, b.ttl(later));
            assertTrue(assertThrows(io.lettuce.core.RedisCommandExecutionException.class,
                    () -> adapter.applyTtlIfUnchanged(1, 0, TtlLabFixture.bytes(moved), -1, 600)).getMessage()
                    .startsWith("ASK "));
            assertEquals("OK", b.clusterSetSlotNode(slot, dst));
            assertEquals("OK", a.clusterSetSlotNode(slot, dst));
            assertTrue(assertThrows(io.lettuce.core.RedisCommandExecutionException.class, () -> a.unlink(moved))
                    .getMessage().startsWith("MOVED "));
            assertEquals(-1L, b.ttl(moved));
            assertTrue(b.expire(moved, 3600));
            assertTrue(adapter.applyTtlIfUnchanged(1, 0, TtlLabFixture.bytes(moved), -1, 600).skipped());
            assertTrue(b.ttl(moved) > 3500);
            assertEquals(-1L, other.sync().ttl(moved));
            System.out.println(
                    "lab migrated slot: ASK prefix=1 rejected=1 unsent=1; stale UNLINK MOVED; controls intact");
        } finally {
            adapter.shutdown();
            cluster.shutdown();
            control.shutdown();
            client.shutdown();
        }
    }
}
