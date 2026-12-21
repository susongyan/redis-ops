package io.github.susongyan.redisops.worker.runtime;

import io.lettuce.core.RedisClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code INFO replication} through the session, on the disposable instances only: 6390 is Redis 7.0.10,
 * 6391 is Redis 5.0.7. Read-only: the reply of an idle master is compared with what a second client sees.
 */
@EnabledIfEnvironmentVariable(named = "REDIS_SYNC_IT", matches = "true")
class TargetCommandSessionReplicationOffsetRedisTest {

    @Test
    void readsTheOffsetAMasterReportsOnRedis5AndRedis7() throws Exception {
        for (int port : new int[]{6390, 6391}) {
            WorkerRedisConnectionProfile profile = new WorkerRedisConnectionProfile(1L, WorkerClusterMode.STANDALONE,
                    List.of("127.0.0.1:" + port), null, null, "NONE", null);
            RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
            try (TargetCommandSession session = new TargetCommandSession(profile,
                    RedisEndpoint.parse("127.0.0.1:" + port),
                    0, 7, Duration.ofSeconds(2), Duration.ofSeconds(5));
                    var connection = client.connect()) {
                String server = connection.sync().info("server");
                String version = server.substring(server.indexOf("redis_version:") + "redis_version:".length()).lines()
                        .findFirst().orElse("?");
                SourceOffsetWatermark.MasterOffset offset = session.replicationOffset()
                        .orElseThrow(() -> new AssertionError("no offset on Redis " + version + ", port " + port));

                String info = connection.sync().info("replication");
                assertTrue(info.contains("master_replid:" + offset.replicationId()), info);
                assertTrue(info.contains("master_repl_offset:" + offset.offset()), info);
                assertEquals(40, offset.replicationId().length());
                assertTrue(offset.offset() >= 0);
                // Reading it again neither moves the offset nor fails: nothing was written.
                assertEquals(offset, session.replicationOffset().orElseThrow());
            } finally {
                client.shutdown();
            }
        }
    }
}
