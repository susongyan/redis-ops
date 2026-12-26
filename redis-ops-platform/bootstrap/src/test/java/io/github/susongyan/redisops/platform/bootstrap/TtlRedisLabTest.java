package io.github.susongyan.redisops.platform.bootstrap;

import io.github.susongyan.redisops.platform.domain.asset.*;
import io.github.susongyan.redisops.platform.infrastructure.redis.LettuceRedisValidationAdapter;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "LAB_REDIS_AUTH", matches = "[a-f0-9]{48}")
class TtlRedisLabTest extends TtlLabFixture {
    // Synthetic producer protocol only. A generation is trusted only if no writer can reuse it.
    @Test
    void atomicGenerationAndDeadlineDistinguishRecreationEvenWithIdenticalPayload() {
        String script = """
                local now = tonumber(redis.call('TIME')[1])
                if ARGV[1] == '' or now >= tonumber(ARGV[2]) then return 0 end
                if redis.call('HGET', KEYS[1], 'generation') ~= ARGV[1] then return 0 end
                return redis.call('UNLINK', KEYS[1])
                """;
        String key = "generation";
        java.util.function.BiFunction<String, String, Long> remove = (generation, expiry) -> commands.eval(script,
                io.lettuce.core.ScriptOutputType.INTEGER, new String[]{key}, generation, expiry);
        String future = Long.toString(Long.parseLong(commands.time().getFirst()) + 120);
        commands.hset(key, "payload", "same");
        assertEquals(0L, remove.apply("1", future));
        commands.hset(key, "generation", "1");
        assertEquals(0L, remove.apply("", future));
        assertEquals(0L, remove.apply("1", "1"));
        for (String value : List.of("same", "different")) {
            assertEquals(1L, commands.del(key));
            commands.hset(key, "generation", "2");
            commands.hset(key, "payload", value);
            assertEquals(0L, remove.apply("1", future));
            assertEquals(value, commands.hget(key, "payload"));
        }
        assertEquals(1L, remove.apply("2", future));
        assertEquals(0L, commands.exists(key));
    }

    @Test
    void noScriptPermissionNeverFallsBackToUnconditionalExpiry() {
        commands.set("acl-check", "fixture");
        var restricted = new LettuceRedisValidationAdapter(id -> new RedisConnectionProfile(
                id, ClusterMode.STANDALONE, List.of("127.0.0.1:" + System.getenv("LAB_REDIS_PORT")),
                null, "noeval", "PASSWORD", System.getenv("LAB_REDIS_AUTH").toCharArray()));
        try {
            var major = commands.info("server").lines().filter(line -> line.startsWith("redis_version:"))
                    .map(line -> Integer.parseInt(line.substring(14, line.indexOf('.')))).findFirst().orElseThrow();
            if (major >= 7) {
                assertTrue(restricted.applyTtlIfUnchanged(1, db, bytes("acl-check"), -1, 600).applied());
                assertTrue(commands.ttl("acl-check") > 550);
            } else {
                var error = assertThrows(RedisCommandExecutionException.class,
                        () -> restricted.applyTtlIfUnchanged(1, db, bytes("acl-check"), -1, 600));
                assertTrue(error.getMessage().startsWith("NOPERM"));
                assertEquals(-1L, commands.ttl("acl-check"));
            }
        } finally {
            restricted.shutdown();
        }
    }

    @Test
    void duplicateInOneScanPageMayOnlyApplyOnce() {
        var key = bytes("duplicate");
        commands.set("duplicate", "fixture");
        var replies = adapter.applyTtlIfUnchangedBatch(1, db, List.of(key, key), -1, 600);
        assertEquals(2, replies.size());
        assertTrue(replies.getFirst().applied());
        assertTrue(replies.getLast().skipped(), "second observation must not replace the first expiry");
        assertTrue(commands.ttl("duplicate") > 590);
    }

    @Test
    void preservesBusinessExpiryMissingKeysAndDatabaseBoundary() {
        commands.setex("protected", 3600, "fixture");
        commands.select(0);
        commands.set("protected", "fixture");
        commands.select(db);
        assertFalse(adapter.applyTtlIfUnchanged(1, db, bytes("protected"), -1, 60).applied());
        var result = adapter.applyTtlIfUnchangedBatch(1, db,
                List.of(bytes("missing"), bytes("protected")), -1, 60);
        assertEquals(-2, result.getFirst().observedTtlSeconds());
        assertTrue(result.stream().allMatch(r -> r.skipped() && !r.applied()));
        assertTrue(commands.ttl("protected") > 3500);
        commands.select(0);
        assertEquals(-1L, commands.ttl("protected"));
    }
}

abstract class TtlLabFixture {
    private RedisClient client;
    private StatefulRedisConnection<String, String> connection;
    RedisCommands<String, String> commands;
    RedisConnectionProfileProvider profiles;
    LettuceRedisValidationAdapter adapter;
    int db = 1;

    static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @BeforeEach
    void connectToChild() {
        int port = Integer.parseInt(System.getenv("LAB_REDIS_PORT"));
        var auth = System.getenv("LAB_REDIS_AUTH").toCharArray();
        var uri = RedisURI.Builder.redis("127.0.0.1", port).withPassword(auth).build();
        client = RedisClient.create(uri);
        connection = client.connect();
        commands = connection.sync();
        assertTrue(commands.info("server").lines()
                .anyMatch(line -> line.equals("process_id:" + System.getenv("LAB_REDIS_PID"))));
        commands.select(db);
        profiles = id -> {
            assertEquals(1, id);
            return new RedisConnectionProfile(id, ClusterMode.STANDALONE,
                    List.of("127.0.0.1:" + port), null, null, "PASSWORD", auth.clone());
        };
        adapter = new LettuceRedisValidationAdapter(profiles);
    }

    @AfterEach
    void disconnect() {
        if (adapter != null)
            adapter.shutdown();
        if (connection != null)
            connection.close();
        if (client != null)
            client.shutdown();
    }
}
