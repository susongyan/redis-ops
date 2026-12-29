package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncMetricSnapshot;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.lettuce.core.Consumer;
import io.lettuce.core.ExpireArgs;
import io.lettuce.core.LMoveArgs;
import io.lettuce.core.LettuceFutures;
import io.lettuce.core.Range;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.RedisURI;
import io.lettuce.core.RestoreArgs;
import io.lettuce.core.SetArgs;
import io.lettuce.core.XAddArgs;
import io.lettuce.core.XReadArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.output.IntegerOutput;
import io.lettuce.core.output.StatusOutput;
import io.lettuce.core.output.ValueOutput;
import io.lettuce.core.pubsub.RedisPubSubAdapter;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.ProtocolKeyword;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

@EnabledIfEnvironmentVariable(named = "REDIS_SYNC_IT", matches = "true")
class StandaloneSyncTaskRunnerIntegrationTest {
    @TempDir
    Path dataDirectory;

    /**
     * Writes the diskless test lands from the moment its replica attaches, for longer than the
     * master's fork and transfer take.
     */
    private static final int BUFFERED_WRITES = 6000;

    /**
     * The ADR-049 spill: thirty thousand commands in one burst, six seconds of work at a tenth of the default limit.
     */
    private static final int SPILLED = 30_000;
    private static final long SPILL_RATE = 5_000;

    @Test
    @EnabledIfEnvironmentVariable(named = "REDIS_SYNC_LEGACY_LUA_IT", matches = "true")
    void redis5VerbatimScriptsRemainBlockedWithoutTargetEffects() throws Exception {
        // Dedicated fixture on 6394 must use lua-replicate-commands no; never change a business instance.
        RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:6394");
        RedisClient targetClient = RedisClient.create("redis://127.0.0.1:6391");
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("baseline", "ready");
            var task = task(195, "epoch-verbatim");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6394 : 6391)),
                    null, null, "NONE", null);
            var runner = runner(task, false, profiles, "v1:" + Base64.getEncoder().encodeToString(new byte[32]));
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "ready".equals(target.sync().get("baseline")), runner);
                source.sync().eval("redis.call('INCR',KEYS[1]); redis.call('INCR',KEYS[2]); return 1",
                        io.lettuce.core.ScriptOutputType.INTEGER, new String[]{"raw:a", "raw:b"});
                await(() -> "BLOCKED".equals(runner.phase()), runner);
                assertNull(target.sync().get("raw:a"));
                assertNull(target.sync().get("raw:b"));
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "SYNC_IT_POLICY_VERSION", matches = "v3")
    void usesSameBusinessScopeForFullAndIncrementalAndBlocksMixedLua() throws Exception {
        RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:6390");
        RedisClient targetClient = RedisClient.create("redis://127.0.0.1:6391");
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("biz:base", "base");
            source.sync().set("other:base", "outside");
            source.sync().set("biz:private:base", "excluded");
            var task = task(194, "epoch-scoped", "[\"biz:*\"]", "[\"biz:private:*\"]");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            var runner = runner(task, false, profiles, "v1:" + Base64.getEncoder().encodeToString(new byte[32]));
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "base".equals(target.sync().get("biz:base")), runner);
                assertNull(target.sync().get("other:base"));
                assertNull(target.sync().get("biz:private:base"));
                source.sync().set("other:new", "outside");
                source.sync().set("biz:private:new", "excluded");
                source.sync().set("biz:new", "included");
                source.sync().rename("biz:new", "biz:renamed");
                source.sync().bitopOr("biz:result", "biz:base");
                await(() -> "base".equals(target.sync().get("biz:result"))
                        && "included".equals(target.sync().get("biz:renamed")), runner);
                assertNull(target.sync().get("other:new"));
                assertNull(target.sync().get("biz:private:new"));
                assertNull(target.sync().get("biz:new"));
                source.sync().eval("redis.call('INCR',KEYS[1]); redis.call('INCR',KEYS[2]); return 1",
                        io.lettuce.core.ScriptOutputType.INTEGER, new String[]{"biz:counter", "other:counter"});
                await(() -> "BLOCKED".equals(runner.phase()), runner);
                assertNull(target.sync().get("biz:counter"), "mixed-scope effects must not partially apply");
                assertNull(target.sync().get("other:counter"));
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void splitsOversizeKeysThroughTempKeysAndSkipsOverHardCap() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("small:str", "ok");
            // Above the split threshold but not splittable: the string falls back to RESTORE.
            source.sync().set("big:str", "x".repeat(8192));
            // Every collection below has a wire size above the 4KB threshold, below the 64KB hard cap.
            String member = "m".repeat(100);
            for (int i = 0; i < 60; i++)
                source.sync().rpush("big:list", member + ":" + i);
            source.sync().expire("big:list", 600);
            for (int i = 0; i < 30; i++)
                source.sync().hset("big:hash", "field:" + i, "v".repeat(200));
            for (int i = 0; i < 40; i++)
                source.sync().zadd("big:zset", i * 0.5, member + ":" + i);
            for (int i = 0; i < 50; i++)
                source.sync().sadd("big:set", member + ":" + i);
            // Routing sizes are WIRE sizes: a highly compressible 200KB string stays below the
            // threshold after LZF and rides the legacy RESTORE path with its compressed payload.
            source.sync().set("compressible:str", "h".repeat(200_000));
            // An incompressible value keeps its wire size over the hard cap: skipped with an alert.
            var random = new java.util.Random(42);
            var huge = new StringBuilder(200_000);
            String alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
            for (int i = 0; i < 200_000; i++)
                huge.append(alphabet.charAt(random.nextInt(alphabet.length())));
            source.sync().set("huge:str", huge.toString());

            var task = task(196, "epoch-split", "[\"*\"]", "[]", "{\"allowSafeSplit\":true}");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            byte[] masterKey = new byte[32];
            java.util.Arrays.fill(masterKey, (byte) 9);
            String keyRing = "v1:" + Base64.getEncoder().encodeToString(masterKey);
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            // 4KB restore threshold, 8-command batches, 64KB hard cap.
            var split = new SplitKeySettings(4096, 4096, 8, 65536, false);
            var runner = runner(task, sync, profiles, keyRing, split);
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();

                await(() -> "INCR_SYNCING".equals(runner.phase()) || "CAUGHT_UP".equals(runner.phase()), runner);
                // Small and fallback-RESTORE keys land byte-identical.
                assertEquals("ok", target.sync().get("small:str"));
                assertEquals(source.sync().get("big:str"), target.sync().get("big:str"));
                assertEquals(source.sync().get("compressible:str"), target.sync().get("compressible:str"));
                // Split collections keep element order, membership and TTL through the RENAME finalize.
                assertEquals(source.sync().lrange("big:list", 0, -1), target.sync().lrange("big:list", 0, -1));
                assertTrue(target.sync().pttl("big:list") > 0);
                assertEquals(source.sync().hgetall("big:hash"), target.sync().hgetall("big:hash"));
                assertEquals(source.sync().zrangeWithScores("big:zset", 0, -1),
                        target.sync().zrangeWithScores("big:zset", 0, -1));
                assertEquals(source.sync().smembers("big:set"), target.sync().smembers("big:set"));
                // The over-hard-cap key is skipped and listed, and no temp key is left behind.
                assertNull(target.sync().get("huge:str"));
                assertTrue(target.sync().keys("__ropstmppart__*").isEmpty());
                verify(sync).appendTaskEvent(eq(task.id()), eq("sync:split"),
                        contains("SPLIT_KEY_SKIPPED"));
                verify(sync).appendTaskEvent(eq(task.id()), eq("sync:split"), contains("reason=OVER_HARD_CAP"));

                // Splitting hands control back cleanly: incremental replication keeps working.
                source.sync().incr("counter");
                await(() -> "1".equals(target.sync().get("counter")), runner);
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"SPOOL", "HYBRID", "MEMORY"})
    void copiesFullRdbAndContinuesWithNonIdempotentCommands(String bufferMode) throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            String sourceVersion = infoField(source.sync().info("server"), "redis_version");
            String targetVersion = infoField(target.sync().info("server"), "redis_version");
            // The stream in this data cannot be re-encoded for a target older than 7.0 (ADR-041 §1).
            assumeTrue(major(sourceVersion) < 7 || major(targetVersion) >= 7,
                    "a 7.x source needs a 7.x target here, not " + sourceVersion + " -> " + targetVersion);
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("name", "redis-ops");
            source.sync().hset("hash", "field", "value");
            source.sync().rpush("items", "a", "b");
            source.sync().sadd("set", "x", "y");
            source.sync().zadd("scores", 1.5, "member");
            source.sync().psetex("expires", 60_000, "ttl");
            source.sync().xadd("events", Map.of("type", "created"));
            source.sync().xgroupCreate(XReadArgs.StreamOffset.from("events", "0-0"), "workers");
            for (int i = 0; i < 500; i++)
                source.sync().set("parallel:" + i, "value-" + i);
            source.sync().select(1);
            source.sync().set("other-db-full", "must-not-copy");
            source.sync().select(0);

            WorkerSyncTask task = withBuffer(task(), bufferMode);
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            byte[] masterKey = new byte[32];
            java.util.Arrays.fill(masterKey, (byte) 9);
            String keyRing = "v1:" + Base64.getEncoder().encodeToString(masterKey);
            var runner = runner(task, false, profiles, keyRing);
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();

                await(() -> "redis-ops".equals(target.sync().get("name"))
                        && "value".equals(target.sync().hget("hash", "field"))
                        && List.of("a", "b").equals(target.sync().lrange("items", 0, -1))
                        && "value-499".equals(target.sync().get("parallel:499")), runner);
                // RDB key order differs across versions; a few visible keys do not imply full completion.
                await(() -> "INCR_SYNCING".equals(runner.phase()) || "CAUGHT_UP".equals(runner.phase()), runner);
                assertEquals("value", target.sync().hget("hash", "field"));
                assertEquals(List.of("a", "b"), target.sync().lrange("items", 0, -1));
                assertTrue(target.sync().pttl("expires") > 0);
                assertEquals(1, target.sync().xlen("events"));
                assertFalse(target.sync().xinfoGroups("events").isEmpty());
                assertNull(target.sync().get("other-db-full"));
                assertEquals("value-0", target.sync().get("parallel:0"));
                assertEquals("value-249", target.sync().get("parallel:249"));
                assertEquals("value-499", target.sync().get("parallel:499"));

                source.sync().incr("counter");
                source.sync().lpush("items", "c");
                await(() -> "1".equals(target.sync().get("counter")), runner);
                await(() -> List.of("c", "a", "b").equals(target.sync().lrange("items", 0, -1)), runner);
                source.sync().select(1);
                source.sync().set("other-db-incremental", "must-not-copy");
                source.sync().select(0);
                source.sync().set("selected-db-incremental", "copied");
                await(() -> "copied".equals(target.sync().get("selected-db-incremental")), runner);
                assertNull(target.sync().get("other-db-incremental"));

                if (v3()) {
                    source.sync().multi();
                    source.sync().incr("v3:tx:a");
                    source.sync().incr("v3:tx:b");
                    source.sync().exec();
                    await(() -> "1".equals(target.sync().get("v3:tx:a")) && "1".equals(target.sync().get("v3:tx:b")),
                            runner);
                    source.sync().eval("redis.call('INCR',KEYS[1]); redis.call('INCR',KEYS[2]); return 1",
                            io.lettuce.core.ScriptOutputType.INTEGER, new String[]{"v3:tx:a", "v3:tx:b"});
                    await(() -> "2".equals(target.sync().get("v3:tx:a")) && "2".equals(target.sync().get("v3:tx:b")),
                            runner);
                }

                runner.pause();
                source.sync().incr("paused-counter");
                if (v3()) {
                    source.sync().multi();
                    source.sync().incr("v3:tx:a");
                    source.sync().incr("v3:tx:b");
                    source.sync().exec();
                }
                Thread.sleep(500);
                assertNull(target.sync().get("paused-counter"));
                if (v3())
                    assertEquals("2", target.sync().get("v3:tx:a"));
                runner.resume();
                await(() -> "1".equals(target.sync().get("paused-counter")), runner);
                if (v3())
                    await(() -> "3".equals(target.sync().get("v3:tx:a")) && "3".equals(target.sync().get("v3:tx:b")),
                            runner);
                // Wait for checkpoint confirmation, not merely visible business writes.
                runner.pause();
            } finally {
                runner.close();
            }

            var recovered = runner(task, true, profiles, keyRing);
            try {
                recovered.prepare();
                recovered.leaseAcquired(runtime(task.id(), 2));
                recovered.resume();
                Thread.sleep(500);
                assertEquals("1", target.sync().get("counter"),
                        "checkpoint recovery must not replay a committed INCR");
                if (v3()) {
                    assertEquals("3", target.sync().get("v3:tx:a"));
                    assertEquals("3", target.sync().get("v3:tx:b"));
                }
                source.sync().incr("counter");
                await(() -> "2".equals(target.sync().get("counter")), recovered);

                try (WorkerRedisConnectionProfile targetProfile = profiles.get(2);
                        TargetCommandSession targetSession = new TargetCommandSession(
                                targetProfile, 0, task.id(), Duration.ofSeconds(5), Duration.ofSeconds(10))) {
                    LeaseGuard validLease = new LeaseGuard(Duration.ZERO);
                    validLease.grant(Duration.ofSeconds(30));
                    TargetFence oldFence = new TargetFence(task.fullSyncEpoch(), 1,
                            "runtime-1", "worker", Instant.now());
                    assertThrows(TargetCommandSession.FencingException.class,
                            () -> targetSession.restoreBatch(List.of(
                                    new TargetCommandSession.RestoreRequest(
                                            "stale-full-write".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                                            0, new byte[]{1, 2, 3})),
                                    oldFence, 0, validLease));
                    assertNull(target.sync().get("stale-full-write"));

                    TargetCheckpoint current = targetSession.checkpoint().orElseThrow();
                    TargetFence currentFence = new TargetFence(task.fullSyncEpoch(), 2,
                            "runtime-2", "worker", Instant.now());
                    TargetCheckpoint nonRegressed = targetSession.apply(List.of(),
                            new TargetCheckpoint(task.fullSyncEpoch(), 2, current.replicationId(),
                                    current.appliedOffset() - 1, current.sourceDatabase(), Instant.now()),
                            currentFence, validLease);
                    assertTrue(nonRegressed.appliedOffset() >= current.appliedOffset(),
                            "an active runner may advance after the snapshot, but must never regress");
                    assertTrue(targetSession.checkpoint().orElseThrow().appliedOffset() >= current.appliedOffset(),
                            "a concurrently advancing replication stream must never regress the checkpoint");
                }
            } finally {
                recovered.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-041 §1: a source on 7.0 or newer hands the full sync's RDB in version 10 or newer, its
     * small collections in listpack encodings; a target older than 7.0 knows neither. The worker
     * re-encodes every value for the target, so the five plain types land with their TTLs, the
     * target rebuilds its own compact encodings, and incremental commands of the old syntax go on
     * on top. Disposable instances only (source 6390 on 7.x, target 6391 below 7.0).
     */
    @Test
    void reEncodesTheFullRdbForATargetOlderThan7() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            String sourceVersion = infoField(source.sync().info("server"), "redis_version");
            String targetVersion = infoField(target.sync().info("server"), "redis_version");
            assumeTrue(major(sourceVersion) >= 7 && major(targetVersion) < 7,
                    "a 7.x source and a pre-7.0 target are needed, not " + sourceVersion + " -> " + targetVersion);
            source.sync().flushall();
            target.sync().flushall();
            // Strings in both RDB forms — an integer and raw bytes — and one the RDB stores compressed.
            source.sync().set("dg:int", "1234567");
            source.sync().setex("dg:ttl", 600, "with a ttl");
            source.sync().set("dg:raw", "x".repeat(200));
            source.sync().set("dg:compressed", "c".repeat(100_000));
            // Small collections (listpack on 7.x) and large ones (plain containers), with TTLs.
            source.sync().rpush("dg:list:small", "a", "b", "c");
            source.sync().expire("dg:list:small", 600);
            for (int i = 0; i < 300; i++)
                source.sync().rpush("dg:list:big", "item:" + i);
            source.sync().hset("dg:hash:small", "field", "value");
            source.sync().expire("dg:hash:small", 600);
            Map<String, String> bigHash = new HashMap<>();
            for (int i = 0; i < 600; i++)
                bigHash.put("field:" + i, "value:" + i);
            source.sync().hset("dg:hash:big", bigHash);
            source.sync().zadd("dg:zset:small", 1.5, "one");
            source.sync().expire("dg:zset:small", 600);
            for (int i = 0; i < 200; i++)
                source.sync().zadd("dg:zset:big", i * 0.25, "member:" + i);
            source.sync().sadd("dg:set:small", "x", "y");
            source.sync().expire("dg:set:small", 600);
            for (int i = 0; i < 600; i++)
                source.sync().sadd("dg:set:big", "member:" + i);
            source.sync().sadd("dg:set:intset", "1", "2", "3");

            WorkerSyncTask task = task(197, "epoch-downgrade");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            byte[] masterKey = new byte[32];
            java.util.Arrays.fill(masterKey, (byte) 9);
            String keyRing = "v1:" + Base64.getEncoder().encodeToString(masterKey);
            var runner = runner(task, false, profiles, keyRing);
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();

                await(() -> "INCR_SYNCING".equals(runner.phase()) || "CAUGHT_UP".equals(runner.phase()), runner);
                for (String key : List.of("dg:int", "dg:ttl", "dg:raw", "dg:compressed"))
                    assertEquals(source.sync().get(key), target.sync().get(key), key);
                assertEquals(source.sync().lrange("dg:list:small", 0, -1),
                        target.sync().lrange("dg:list:small", 0, -1));
                assertEquals(source.sync().lrange("dg:list:big", 0, -1), target.sync().lrange("dg:list:big", 0, -1));
                assertEquals(source.sync().hgetall("dg:hash:small"), target.sync().hgetall("dg:hash:small"));
                assertEquals(source.sync().hgetall("dg:hash:big"), target.sync().hgetall("dg:hash:big"));
                assertEquals(source.sync().zrangeWithScores("dg:zset:small", 0, -1),
                        target.sync().zrangeWithScores("dg:zset:small", 0, -1));
                assertEquals(source.sync().zrangeWithScores("dg:zset:big", 0, -1),
                        target.sync().zrangeWithScores("dg:zset:big", 0, -1));
                assertEquals(source.sync().smembers("dg:set:small"), target.sync().smembers("dg:set:small"));
                assertEquals(source.sync().smembers("dg:set:big"), target.sync().smembers("dg:set:big"));
                assertEquals(source.sync().smembers("dg:set:intset"), target.sync().smembers("dg:set:intset"));
                for (String key : List.of("dg:ttl", "dg:list:small", "dg:hash:small", "dg:zset:small",
                        "dg:set:small")) {
                    assertTrue(target.sync().pttl(key) > 0, key + " lost its TTL");
                    assertTrue(target.sync().pttl(key) <= 600_000, key + " got the wrong TTL");
                }
                // The target rebuilt the compact encodings its own configuration asks for: a list
                // is a quicklist on 5.x whatever its size, a hash and a zset stay ziplist while
                // small, and a set that arrives as plain integers is loaded as an intset again.
                assertEquals("quicklist", target.sync().objectEncoding("dg:list:small"));
                assertEquals("quicklist", target.sync().objectEncoding("dg:list:big"));
                assertEquals("ziplist", target.sync().objectEncoding("dg:hash:small"));
                assertEquals("hashtable", target.sync().objectEncoding("dg:hash:big"));
                assertEquals("ziplist", target.sync().objectEncoding("dg:zset:small"));
                assertEquals("skiplist", target.sync().objectEncoding("dg:zset:big"));
                assertEquals("intset", target.sync().objectEncoding("dg:set:intset"));

                // The incremental stream goes on as commands, as the source propagated them: these
                // read the same on every version. A newer source rewrites some commands into syntax
                // an older target refuses (ADR-041 §1); the next tests take that case.
                source.sync().rpush("dg:list:small", "d");
                source.sync().hset("dg:hash:small", "field2", "value2");
                source.sync().zadd("dg:zset:small", 2.5, "two");
                source.sync().sadd("dg:set:small", "z");
                source.sync().incr("dg:counter");
                await(() -> List.of("a", "b", "c", "d").equals(target.sync().lrange("dg:list:small", 0, -1))
                        && "value2".equals(target.sync().hget("dg:hash:small", "field2"))
                        && "1".equals(target.sync().get("dg:counter")), runner);
                assertEquals(source.sync().zrangeWithScores("dg:zset:small", 0, -1),
                        target.sync().zrangeWithScores("dg:zset:small", 0, -1));
                assertEquals(source.sync().smembers("dg:set:small"), target.sync().smembers("dg:set:small"));
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-041 §1 / §2: a stream has no re-encoding for a target older than 7.0. The task fails on
     * it, and the record names the key and the type — not the target's verdict on a payload.
     * Disposable instances only (source 6390 on 7.x, target 6391 below 7.0).
     */
    @Test
    void aStreamFailsADowngradeWithItsKeyAndTypeInTheRecord() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            String sourceVersion = infoField(source.sync().info("server"), "redis_version");
            String targetVersion = infoField(target.sync().info("server"), "redis_version");
            assumeTrue(major(sourceVersion) >= 7 && major(targetVersion) < 7,
                    "a 7.x source and a pre-7.0 target are needed, not " + sourceVersion + " -> " + targetVersion);
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("plain", "copied");
            source.sync().xadd("events", Map.of("type", "created"));
            WorkerSyncTask task = task(198, "epoch-stream");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            byte[] masterKey = new byte[32];
            java.util.Arrays.fill(masterKey, (byte) 9);
            String keyRing = "v1:" + Base64.getEncoder().encodeToString(masterKey);
            SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
            var runner = new StandaloneSyncTaskRunner(task, false, profiles, mock(WorkerSyncExecutionPort.class),
                    reporter, new SpoolKeyProvider(keyRing), new RedisDataEndpointResolver(5000),
                    new ObjectMapper(), dataDirectory, 1024 * 1024, Duration.ofSeconds(5), Duration.ofSeconds(10),
                    4, 32, 8, 100, 4 * 1024 * 1024L, 64 * 1024 * 1024L, Duration.ofSeconds(2),
                    Duration.ofSeconds(1), splitSettings(),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();

                long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                while (!"FAILED".equals(runner.phase()) && System.nanoTime() < deadline)
                    Thread.sleep(50);
                assertEquals("FAILED", runner.phase(), runner.diagnostics());
                // Streams are type 19 up to 7.1 and type 21 from 7.2.
                String stream = "cannot deliver RDB type "
                        + (major(sourceVersion) == 7 && minor(sourceVersion) < 2 ? 19 : 21) + " (stream)";
                String targetName = "to target Redis " + major(targetVersion) + "." + minor(targetVersion)
                        + " (RDB version 9)";
                // last_error names the phase, the type and the key; the event carries the same chain.
                assertTrue(runner.lastFailure().startsWith("FULL_SYNCING: "), runner.lastFailure());
                assertTrue(runner.lastFailure().contains(stream), runner.lastFailure());
                assertTrue(runner.lastFailure().contains(targetName), runner.lastFailure());
                assertTrue(runner.lastFailure().contains("; key=events"), runner.lastFailure());
                verify(reporter).transition(eq(task.id()), eq(SyncContractStatus.FAILED), isNull(), isNull(),
                        eq(runner.lastFailure()),
                        startsWith("sync runner failed (FULL_SYNCING): " + stream));
                // A failed task is over: the runner asks for its target keys to be purged (the
                // janitor does it behind the reporter, mocked here).
                verify(reporter, timeout(10_000)).purgeTargetIfTerminal(task.id());
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-042 §4: a command the worker does not know blocks the task before anything is sent, and
     * the record names the command, its offset and how many arguments it carried — not the
     * arguments, which hold the key and the value. Disposable instances only (6390 → 6391).
     */
    @Test
    void anUnknownCommandIsBlockedWithItsArgumentCountInTheRecord() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("plain", "copied");
            // The strict policy, whatever SYNC_IT_POLICY_VERSION says: v3 knows MSETNX as a
            // conditional multi-key command and applies it.
            WorkerSyncTask task = task(201, "epoch-unknown-command", "[\"*\"]", "[]", "{}");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            var runner = new StandaloneSyncTaskRunner(task, false, profiles, sync, reporter,
                    new SpoolKeyProvider("v1:" + Base64.getEncoder().encodeToString(new byte[32])),
                    new RedisDataEndpointResolver(5000), new ObjectMapper(), dataDirectory, 1024 * 1024,
                    Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100, 4 * 1024 * 1024L,
                    64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1), splitSettings(),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("plain")), runner);

                source.sync().msetnx(Map.of("uk:secret-key", "secret-value"));
                await(() -> "BLOCKED".equals(runner.phase()), runner);
                // MSETNX key value: two arguments beside the name, and none of them in the
                // record — the name and the offset only.
                assertTrue(runner.lastFailure()
                        .matches(".+ command MSETNX at offset [0-9]+ [(]2 arguments[)] cannot be applied"),
                        runner.lastFailure());
                assertFalse(runner.lastFailure().contains("secret"), runner.lastFailure());
                verify(reporter).transition(eq(task.id()), eq(SyncContractStatus.BLOCKED), isNull(),
                        eq("BLOCKED_UNSUPPORTED_COMMAND"), eq(runner.lastFailure()),
                        startsWith("sync runner blocked ("));
                ArgumentCaptor<String> events = ArgumentCaptor.forClass(String.class);
                verify(sync, atLeastOnce()).appendTaskEvent(eq(task.id()), anyString(), events.capture());
                assertTrue(events.getAllValues().stream()
                        .anyMatch(line -> line.matches("BLOCKED generation=[0-9]+ reason=BLOCKED_UNSUPPORTED_COMMAND")),
                        events.getAllValues().toString());
                assertTrue(events.getAllValues().stream().noneMatch(line -> line.contains("secret")),
                        events.getAllValues().toString());
                assertNull(target.sync().get("uk:secret-key"), "the blocked command must not reach the target");
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-041 §1 & ADR-045: forms not covered by Class A rewriting are still forwarded as the
     * source propagated them. A 6.0+ master rewrites {@code INCRBYFLOAT} into
     * {@code SET key <new value> KEEPTTL} before it travels, and {@code KEEPTTL} exists from 6.0
     * only, so a 5.0 target refuses the command. The task blocks on it: the blocked reason,
     * {@code last_error} and the poison event name the key, the command as the source propagated it
     * and the error word, and the value never reaches the target. Disposable instances only (source
     * 6390 on 7.x, target 6391 before 6.0).
     */
    @Test
    void anIncrbyfloatA7xSourceRewroteBlocksATargetWithoutKeepttlWithTheRecord() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            String sourceVersion = infoField(source.sync().info("server"), "redis_version");
            String targetVersion = infoField(target.sync().info("server"), "redis_version");
            assumeTrue(major(sourceVersion) >= 7 && olderThan(targetVersion, 6, 0),
                    "a 7.x source and a target before 6.0 are needed, not " + sourceVersion + " -> "
                            + targetVersion);
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("plain", "copied");
            WorkerSyncTask task = task(199, "epoch-keepttl");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            var runner = new StandaloneSyncTaskRunner(task, false, profiles, sync, reporter,
                    new SpoolKeyProvider("v1:" + Base64.getEncoder().encodeToString(new byte[32])),
                    new RedisDataEndpointResolver(5000), new ObjectMapper(), dataDirectory, 1024 * 1024,
                    Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100, 4 * 1024 * 1024L,
                    64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1), splitSettings(),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("plain")), runner);

                source.sync().incrbyfloat("dg:float", 1.5);
                await(() -> "BLOCKED".equals(runner.phase()), runner);
                // The batch holds that one command, so nothing of it was applied. last_error is the
                // phase and the chain; the reason is the contract's; the poison event carries the
                // key, the command name as the source propagated it and the error word.
                String versions = TargetCommandRejectedException.parameterVersions("SET", "ERR");
                String refusal = "the target kept refusing a command of the batch: "
                        + "target rejected SET at index 0 (ERR, nothing applied)；参数版本：" + versions;
                assertTrue(runner.lastFailure().endsWith(": " + refusal), runner.lastFailure());
                verify(reporter).transition(eq(task.id()), eq(SyncContractStatus.BLOCKED), isNull(),
                        eq("BLOCKED_TARGET_COMMAND_REJECTED"), eq(runner.lastFailure()),
                        startsWith("sync runner blocked ("));
                verify(sync).appendTaskEvent(eq(task.id()), anyString(),
                        eq("TARGET_COMMAND_REJECTED key=dg:float command=SET error=ERR index=0 rejected=1"
                                + " 参数版本：" + versions));
                verify(sync).appendTaskEvent(eq(task.id()), anyString(), startsWith("BLOCKED generation="));
                assertNull(target.sync().get("dg:float"), "the refused command must not take effect");
                assertEquals("1.5", source.sync().get("dg:float"));
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-045 Class A: on a 7.x -&gt; &lt;6.2 downgrade, all four Class A rules ({@code SET PXAT/EXAT}
     * including {@code SETEX/PSETEX/SET EX/PX}, {@code XADD NOMKSTREAM}, {@code LMOVE RIGHT LEFT},
     * and compatible {@code RESTORE} payloads) automatically succeed both outside and inside
     * {@code MULTI/EXEC}, while an unconvertible {@code RESTORE} (7.x stream type 19) still blocks
     * with {@code BLOCKED_UNSUPPORTED_TARGET_ENCODING}. Disposable instances only (source 6390 on
     * 7.x, target 6391 before 6.2).
     */
    @Test
    void classARewritesSucceedOnADowngradeTargetAndUnconvertibleRestoreBlocks() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            String sourceVersion = infoField(source.sync().info("server"), "redis_version");
            String targetVersion = infoField(target.sync().info("server"), "redis_version");
            assumeTrue(major(sourceVersion) >= 7 && olderThan(targetVersion, 6, 2),
                    "a 7.x source and a target before 6.2 are needed, not " + sourceVersion + " -> "
                            + targetVersion);
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("plain", "copied");
            // Seed structures on source so incremental NOMKSTREAM, LMOVE and DUMP/RESTORE use real 7.x encodings.
            source.sync().rpush("dg:lsrc", "a", "b", "c");
            source.sync().hset("dg:src-hash", Map.of("f1", "v1", "f2", "v2"));
            source.sync().zadd("dg:src-zset", 1.5, "m1", 2.5, "m2");
            source.sync().rpush("dg:src-list", "x1", "x2");
            source.sync().set("dg:src-str", "hello");
            WorkerSyncTask task = task(206, "epoch-class-a", "[\"*\"]", "[]",
                    "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            var runner = new StandaloneSyncTaskRunner(task, false, profiles, sync, reporter,
                    new SpoolKeyProvider("v1:" + Base64.getEncoder().encodeToString(new byte[32])),
                    new RedisDataEndpointResolver(5000), new ObjectMapper(), dataDirectory, 1024 * 1024,
                    Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100, 4 * 1024 * 1024L,
                    64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1), splitSettings(),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("plain")), runner);

                // 1. SETEX / PSETEX / SET EX / PX / EXAT / PXAT -> SET + PEXPIREAT/EXPIREAT
                long futureSec = Instant.now().getEpochSecond() + 600;
                long futureMs = Instant.now().toEpochMilli() + 600_000;
                source.sync().setex("dg:setex", 600, "v-setex");
                source.sync().psetex("dg:psetex", 600_000, "v-psetex");
                source.sync().set("dg:ex", "v-ex", SetArgs.Builder.ex(600));
                source.sync().set("dg:px", "v-px", SetArgs.Builder.px(600_000));
                source.sync().set("dg:exat", "v-exat", SetArgs.Builder.exAt(futureSec));
                source.sync().set("dg:pxat", "v-pxat", SetArgs.Builder.pxAt(futureMs));

                // 2. XADD NOMKSTREAM (including a field literally named NOMKSTREAM)
                source.sync().xadd("dg:stream", Map.of("init", "1"));
                source.sync().xadd("dg:stream", new XAddArgs().nomkstream(), Map.of("f", "v"));
                source.sync().xadd("dg:stream", new XAddArgs().nomkstream(), Map.of("NOMKSTREAM", "kept"));

                // 3. LMOVE RIGHT LEFT -> RPOPLPUSH
                assertEquals("c", source.sync().lmove("dg:lsrc", "dg:ldst", LMoveArgs.Builder.rightLeft()));

                // 4. RESTORE of v10 listpack hash/zset/list & string dumps -> re-encoded to v9
                byte[] hashDump = source.sync().dump("dg:src-hash");
                byte[] zsetDump = source.sync().dump("dg:src-zset");
                byte[] listDump = source.sync().dump("dg:src-list");
                byte[] strDump = source.sync().dump("dg:src-str");
                source.sync().restore("dg:rest-hash", hashDump, new RestoreArgs().ttl(600_000).replace(true));
                source.sync().restore("dg:rest-zset", zsetDump, new RestoreArgs().ttl(600_000).replace(true));
                source.sync().restore("dg:rest-list", listDump, new RestoreArgs().ttl(600_000).replace(true));
                source.sync().restore("dg:rest-str", strDump, new RestoreArgs().ttl(600_000).replace(true));

                // 5. MULTI/EXEC mixing rewritten commands (v3 policy executes source transactions)
                source.sync().multi();
                source.sync().setex("dg:tx-setex", 600, "v-tx");
                source.sync().lmove("dg:lsrc", "dg:ldst", LMoveArgs.Builder.rightLeft());
                source.sync().xadd("dg:stream", new XAddArgs().nomkstream(), Map.of("tx", "yes"));
                source.sync().exec();

                await(() -> "v-tx".equals(target.sync().get("dg:tx-setex"))
                        && "hello".equals(target.sync().get("dg:rest-str")), runner);

                for (String key : List.of("dg:setex", "dg:psetex", "dg:ex", "dg:px", "dg:exat", "dg:pxat",
                        "dg:tx-setex")) {
                    assertNotNull(target.sync().get(key), key);
                    assertTrue(target.sync().pttl(key) > 0, key + " must carry a positive TTL");
                }
                assertEquals(List.of("a"), target.sync().lrange("dg:lsrc", 0, -1));
                assertEquals(List.of("b", "c"), target.sync().lrange("dg:ldst", 0, -1));
                var streamEntries = target.sync().xrange("dg:stream", Range.unbounded());
                assertEquals(4, streamEntries.size());
                assertEquals(Map.of("NOMKSTREAM", "kept"), streamEntries.get(2).getBody());
                assertEquals(Map.of("tx", "yes"), streamEntries.get(3).getBody());
                assertEquals(Map.of("f1", "v1", "f2", "v2"), target.sync().hgetall("dg:rest-hash"));
                assertTrue(target.sync().pttl("dg:rest-hash") > 0);
                assertEquals(List.of("m1", "m2"), target.sync().zrange("dg:rest-zset", 0, -1));
                assertEquals(List.of("x1", "x2"), target.sync().lrange("dg:rest-list", 0, -1));

                // 6. Unconvertible 7.x stream dump (RDB type 19) blocks with BLOCKED_UNSUPPORTED_TARGET_ENCODING.
                byte[] streamDump = source.sync().dump("dg:stream");
                source.sync().restore("dg:restore-stream", streamDump, new RestoreArgs().ttl(0).replace(true));
                await(() -> "BLOCKED".equals(runner.phase()), runner);
                verify(reporter).transition(eq(task.id()), eq(SyncContractStatus.BLOCKED), isNull(),
                        eq("BLOCKED_UNSUPPORTED_TARGET_ENCODING"), eq(runner.lastFailure()),
                        startsWith("sync runner blocked ("));
                assertTrue(runner.lastFailure().endsWith("; key=dg:restore-stream"), runner.lastFailure());
                assertEquals(0L, target.sync().exists("dg:restore-stream"));
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-042 §2, the row restored on 2026-12-08: a 7.x master keeps the {@code NX / XX / GT / LT}
     * of an {@code EXPIRE} when it rewrites it into {@code PEXPIREAT key <ms> <condition>}, and a
     * target below 7.0 takes {@code PEXPIREAT} with exactly three arguments. The task blocks on it,
     * the record names the release of the option, and the key keeps no TTL on the target while the
     * source has one. Disposable instances only (source 6390 on 7.x, target 6391 before 7.0).
     */
    @Test
    void aConditionalExpireA7xSourceKeptBlocksATargetBelow70WithTheRecord() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            String sourceVersion = infoField(source.sync().info("server"), "redis_version");
            String targetVersion = infoField(target.sync().info("server"), "redis_version");
            assumeTrue(major(sourceVersion) >= 7 && olderThan(targetVersion, 7, 0),
                    "a 7.x source and a target before 7.0 are needed, not " + sourceVersion + " -> "
                            + targetVersion);
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("plain", "copied");
            WorkerSyncTask task = task(203, "epoch-expire-nx");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            var runner = new StandaloneSyncTaskRunner(task, false, profiles, sync, reporter,
                    new SpoolKeyProvider("v1:" + Base64.getEncoder().encodeToString(new byte[32])),
                    new RedisDataEndpointResolver(5000), new ObjectMapper(), dataDirectory, 1024 * 1024,
                    Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100, 4 * 1024 * 1024L,
                    64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1), splitSettings(),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("plain")), runner);

                source.sync().set("dg:nx", "to expire");
                await(() -> "to expire".equals(target.sync().get("dg:nx")), runner);
                assertEquals(Boolean.TRUE, source.sync().expire("dg:nx", 600, ExpireArgs.Builder.nx()));
                await(() -> "BLOCKED".equals(runner.phase()), runner);
                // The batch holds that one command, so nothing of it was applied; the refusal is an
                // ERR, so the record names the release of the option the source left in the command.
                String versions = "条件参数 NX / XX / GT / LT 7.0 起（7.0 起的源端把 EXPIRE / PEXPIRE / EXPIREAT "
                        + "改写成 PEXPIREAT 再传播，条件原样保留）";
                String refusal = "the target kept refusing a command of the batch: "
                        + "target rejected PEXPIREAT at index 0 (ERR, nothing applied)；参数版本：" + versions;
                assertTrue(runner.lastFailure().endsWith(": " + refusal), runner.lastFailure());
                verify(reporter).transition(eq(task.id()), eq(SyncContractStatus.BLOCKED), isNull(),
                        eq("BLOCKED_TARGET_COMMAND_REJECTED"), eq(runner.lastFailure()),
                        startsWith("sync runner blocked ("));
                verify(sync).appendTaskEvent(eq(task.id()), anyString(),
                        eq("TARGET_COMMAND_REJECTED key=dg:nx command=PEXPIREAT error=ERR index=0 rejected=1"
                                + " 参数版本：" + versions));
                assertEquals(-1L, target.sync().ttl("dg:nx"), "the refused command must not take effect");
                assertTrue(source.sync().ttl("dg:nx") > 0, "the source keeps the TTL the target lost");
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-042 §2, the rows added on 2026-12-08: a 7.x master propagates a {@code XREADGROUP … NOACK}
     * that meets a new consumer as one transaction, {@code XGROUP CREATECONSUMER} (6.2) and
     * {@code XGROUP SETID key group id ENTRIESREAD n} (7.0), and a target before 6.2 refuses both at
     * EXEC with an {@code ERR}. Under the v3 policy, which replays a source transaction, the task
     * blocks on it, nothing took effect, the record counts both refusals and names the first with the
     * releases of its arguments, and the consumer stays on the source. Disposable instances only
     * (source 6390 on 7.x, target 6391 before 6.2).
     */
    @Test
    void anoackReadThatMeetsANewConsumerBlocksATargetBefore62WithTheRecord() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            String sourceVersion = infoField(source.sync().info("server"), "redis_version");
            String targetVersion = infoField(target.sync().info("server"), "redis_version");
            assumeTrue(major(sourceVersion) >= 7 && olderThan(targetVersion, 6, 2),
                    "a 7.x source and a target before 6.2 are needed, not " + sourceVersion + " -> "
                            + targetVersion);
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("plain", "copied");
            Wired wired = wired(205, "epoch-xgroup-noack", "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}");
            var runner = wired.runner();
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(205, 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("plain")), runner);

                // The stream and its group reach the target: XADD with the id the master generated
                // and XGROUP CREATE without ENTRIESREAD are forms 5.0.7 reads.
                source.sync().xadd("dg:st", Map.of("f", "one"));
                await(() -> Long.valueOf(1L).equals(target.sync().xlen("dg:st")), runner);
                source.sync().xgroupCreate(XReadArgs.StreamOffset.from("dg:st", "0-0"), "g");
                await(() -> target.sync().xinfoGroups("dg:st").size() == 1, runner);
                assertTrue(target.sync().xinfoConsumers("dg:st", "g").isEmpty());
                // The application wrote none of the 6.2 / 7.0 syntax: the master adds it when it
                // serves the read (7.0.10 t_stream.c, streamPropagateConsumerCreation and
                // streamPropagateGroupID).
                source.sync().xreadgroup(Consumer.from("g", "dg-consumer-77f1"), XReadArgs.Builder.noack(),
                        XReadArgs.StreamOffset.lastConsumed("dg:st"));
                await(() -> "BLOCKED".equals(runner.phase()), runner);
                // Both commands of the transaction were refused at EXEC: nothing took effect, both
                // are counted, and the first is named with the releases of its arguments.
                String versions = "CREATECONSUMER 6.2 起；CREATE / SETID 的 ENTRIESREAD 7.0 起";
                String refusal = "the target kept refusing a command of the batch: "
                        + "target rejected XGROUP at index 0 (ERR, nothing applied)；参数版本：" + versions;
                assertTrue(runner.lastFailure().endsWith(": " + refusal), runner.lastFailure());
                verify(wired.reporter()).transition(eq(205L), eq(SyncContractStatus.BLOCKED), isNull(),
                        eq("BLOCKED_TARGET_COMMAND_REJECTED"), eq(runner.lastFailure()),
                        startsWith("sync runner blocked ("));
                verify(wired.sync()).appendTaskEvent(eq(205L), anyString(),
                        eq("TARGET_COMMAND_REJECTED key=dg:st command=XGROUP error=ERR index=0 rejected=2"
                                + " 参数版本：" + versions));
                // The consumer exists on the source only. Its name is an argument, not a key: no
                // record repeats it.
                assertEquals(1, source.sync().xinfoConsumers("dg:st", "g").size());
                assertTrue(target.sync().xinfoConsumers("dg:st", "g").isEmpty());
                var events = ArgumentCaptor.<String>captor();
                verify(wired.sync(), atLeastOnce()).appendTaskEvent(eq(205L), anyString(), events.capture());
                assertTrue(events.getAllValues().stream().noneMatch(line -> line.contains("dg-consumer-77f1")),
                        events.getAllValues().toString());
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * The same read under a policy that replays no source transaction (v1, v2): the worker refuses
     * the {@code MULTI} the master wrapped the two commands in, before either {@code XGROUP} form
     * reaches the target. The task blocks all the same, with the other record: an unsupported
     * command named {@code MULTI} with its argument count, no version sentence, nothing refused on
     * the target. Disposable instances only (source 6390 on 7.x, target 6391 before 6.2).
     */
    @Test
    void theSameReadBlocksOnTheMultiItselfUnderAPolicyWithoutTransactions() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            String sourceVersion = infoField(source.sync().info("server"), "redis_version");
            String targetVersion = infoField(target.sync().info("server"), "redis_version");
            assumeTrue(major(sourceVersion) >= 7 && olderThan(targetVersion, 6, 2),
                    "a 7.x source and a target before 6.2 are needed, not " + sourceVersion + " -> "
                            + targetVersion);
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("plain", "copied");
            Wired wired = wired(207, "epoch-xgroup-noack-v1", "{}");
            var runner = wired.runner();
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(207, 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("plain")), runner);
                source.sync().xadd("dg:st", Map.of("f", "one"));
                await(() -> Long.valueOf(1L).equals(target.sync().xlen("dg:st")), runner);
                source.sync().xgroupCreate(XReadArgs.StreamOffset.from("dg:st", "0-0"), "g");
                await(() -> target.sync().xinfoGroups("dg:st").size() == 1, runner);
                source.sync().xreadgroup(Consumer.from("g", "dg-consumer-77f1"), XReadArgs.Builder.noack(),
                        XReadArgs.StreamOffset.lastConsumed("dg:st"));
                await(() -> "BLOCKED".equals(runner.phase()), runner);
                assertTrue(runner.lastFailure().matches(".+: command MULTI at offset [0-9]+ \\(0 arguments\\) "
                        + "cannot be applied"), runner.lastFailure());
                verify(wired.reporter()).transition(eq(207L), eq(SyncContractStatus.BLOCKED), isNull(),
                        eq("BLOCKED_UNSUPPORTED_COMMAND"), eq(runner.lastFailure()),
                        startsWith("sync runner blocked ("));
                var events = ArgumentCaptor.<String>captor();
                verify(wired.sync(), atLeastOnce()).appendTaskEvent(eq(207L), anyString(), events.capture());
                assertTrue(events.getAllValues().stream().noneMatch(line -> line.contains("参数版本")),
                        events.getAllValues().toString());
                assertEquals(1, source.sync().xinfoConsumers("dg:st", "g").size());
                assertTrue(target.sync().xinfoConsumers("dg:st", "g").isEmpty());
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /** A task {@code id} on the standalone pair 6390 → 6391 under the given command policy. */
    private record Wired(StandaloneSyncTaskRunner runner, SyncRunnerStateReporter reporter,
            WorkerSyncExecutionPort sync) {
    }

    private Wired wired(long taskId, String epoch, String policy) {
        WorkerSyncTask task = task(taskId, epoch, "[\"*\"]", "[]", policy);
        WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                null, null, "NONE", null);
        SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
        WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
        return new Wired(new StandaloneSyncTaskRunner(task, false, profiles, sync, reporter,
                new SpoolKeyProvider("v1:" + Base64.getEncoder().encodeToString(new byte[32])),
                new RedisDataEndpointResolver(5000), new ObjectMapper(), dataDirectory, 1024 * 1024,
                Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100, 4 * 1024 * 1024L,
                64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1), splitSettings(),
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry()), reporter, sync);
    }

    /**
     * ADR-042 §2, the row added on 2026-12-08: an {@code XSETID} with {@code ENTRIESADDED} /
     * {@code MAXDELETEDID} travels as the application wrote it (7.0.10 {@code t_stream.c} rewrites
     * nothing of it), and a target below 7.0 takes {@code XSETID} with exactly three arguments. The
     * task blocks on it and the record names the release of the options. Disposable instances only
     * (source 6390 on 7.x, target 6391 before 7.0).
     */
    @Test
    void anXsetidWithThe70OptionsBlocksATargetBelow70WithTheRecord() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            String sourceVersion = infoField(source.sync().info("server"), "redis_version");
            String targetVersion = infoField(target.sync().info("server"), "redis_version");
            assumeTrue(major(sourceVersion) >= 7 && olderThan(targetVersion, 7, 0),
                    "a 7.x source and a target before 7.0 are needed, not " + sourceVersion + " -> "
                            + targetVersion);
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("plain", "copied");
            WorkerSyncTask task = task(206, "epoch-xsetid");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            var runner = new StandaloneSyncTaskRunner(task, false, profiles, sync, reporter,
                    new SpoolKeyProvider("v1:" + Base64.getEncoder().encodeToString(new byte[32])),
                    new RedisDataEndpointResolver(5000), new ObjectMapper(), dataDirectory, 1024 * 1024,
                    Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100, 4 * 1024 * 1024L,
                    64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1), splitSettings(),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("plain")), runner);

                // The stream itself arrives first: an XADD with an explicit id is the same on 5.0.7.
                source.sync().xadd("dg:xs", new XAddArgs().id("1-0"), Map.of("f", "one"));
                await(() -> Long.valueOf(1L).equals(target.sync().xlen("dg:xs")), runner);
                // The entries_added of a stream with one entry is 1: 7.0.10 accepts the option.
                assertEquals("OK", source.sync().dispatch(RawKeyword.XSETID, new StatusOutput<>(StringCodec.UTF8),
                        new CommandArgs<String, String>(StringCodec.UTF8).addKey("dg:xs").add("1-0")
                                .add("ENTRIESADDED").add(1L)));
                await(() -> "BLOCKED".equals(runner.phase()), runner);
                String versions = "ENTRIESADDED / MAXDELETEDID 7.0 起";
                String refusal = "the target kept refusing a command of the batch: "
                        + "target rejected XSETID at index 0 (ERR, nothing applied)；参数版本：" + versions;
                assertTrue(runner.lastFailure().endsWith(": " + refusal), runner.lastFailure());
                verify(reporter).transition(eq(task.id()), eq(SyncContractStatus.BLOCKED), isNull(),
                        eq("BLOCKED_TARGET_COMMAND_REJECTED"), eq(runner.lastFailure()),
                        startsWith("sync runner blocked ("));
                verify(sync).appendTaskEvent(eq(task.id()), anyString(),
                        eq("TARGET_COMMAND_REJECTED key=dg:xs command=XSETID error=ERR index=0 rejected=1"
                                + " 参数版本：" + versions));
                assertEquals(Long.valueOf(1L), target.sync().xlen("dg:xs"), "the stream arrived before");
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-044: commands added to SINGLE_KEY, CONDITIONAL_MULTI_KEY and KEYLESS_FORWARD replicate
     * end-to-end on standalone targets (6390 → 6391) under v3 policy, including real Pub/Sub
     * delivery and Redis 7.0+ {@code FUNCTION LOAD} when both ends support it.
     */
    @Test
    void adr044CommandsReplicateEndToEndOnStandalone() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect();
                var target = targetClient.connect();
                var targetSub = targetClient.connectPubSub()) {
            String sourceVersion = infoField(source.sync().info("server"), "redis_version");
            String targetVersion = infoField(target.sync().info("server"), "redis_version");
            boolean bothAtLeast62 = !olderThan(sourceVersion, 6, 2) && !olderThan(targetVersion, 6, 2);
            boolean bothAtLeast70 = major(sourceVersion) >= 7 && major(targetVersion) >= 7;
            source.sync().flushall();
            target.sync().flushall();
            if (major(sourceVersion) >= 7)
                source.sync().dispatch(RawKeyword.FUNCTION, new StatusOutput<>(StringCodec.UTF8),
                        new CommandArgs<String, String>(StringCodec.UTF8).add("FLUSH"));
            if (major(targetVersion) >= 7)
                target.sync().dispatch(RawKeyword.FUNCTION, new StatusOutput<>(StringCodec.UTF8),
                        new CommandArgs<String, String>(StringCodec.UTF8).add("FLUSH"));

            source.sync().set("adr:str", "hello world");
            source.sync().lpush("adr:list", "mid");
            source.sync().zadd("adr:zset", 1.0, "m1", 2.0, "m2", 3.0, "m3");
            source.sync().geoadd("adr:geo", 13.361389, 38.115556, "Palermo", 15.087269, 37.502669, "Catania");

            List<String> receivedPubSub = new CopyOnWriteArrayList<>();
            targetSub.addListener(new RedisPubSubAdapter<>() {
                @Override
                public void message(String channel, String message) {
                    receivedPubSub.add(channel + "=" + message);
                }
            });
            targetSub.sync().subscribe("adr:chan");

            Wired wired = wired(208, "epoch-adr044-standalone", "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}");
            var runner = wired.runner();
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(208, 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "hello world".equals(target.sync().get("adr:str")), runner);

                // SINGLE_KEY additions: SETRANGE, LPUSHX, RPUSHX, ZPOPMIN, ZPOPMAX, XCLAIM (via XREADGROUP)
                source.sync().setrange("adr:str", 6, "redis");
                source.sync().lpushx("adr:list", "head");
                source.sync().rpushx("adr:list", "tail");
                source.sync().zpopmin("adr:zset");
                source.sync().zpopmax("adr:zset");

                String streamId = source.sync().xadd("adr:stream", Map.of("k", "v"));
                source.sync().xgroupCreate(XReadArgs.StreamOffset.from("adr:stream", "0-0"), "grp");
                source.sync().xreadgroup(Consumer.from("grp", "c1"), XReadArgs.StreamOffset.lastConsumed("adr:stream"));
                source.sync().xclaim("adr:stream", Consumer.from("grp", "c2"), 0L, streamId);

                // CONDITIONAL_MULTI_KEY: GEORADIUS ... STORE (+ ZRANGESTORE & GEOSEARCHSTORE on 6.2+)
                source.sync().dispatch(RawKeyword.GEORADIUS, new IntegerOutput<>(StringCodec.UTF8),
                        new CommandArgs<String, String>(StringCodec.UTF8).addKey("adr:geo")
                                .add(15.0).add(37.0).add(200.0).add("km").add("ASC").add("STORE").addKey("adr:geodst"));
                if (bothAtLeast62) {
                    source.sync().zadd("adr:zsrc", 1.0, "a", 2.0, "b");
                    source.sync().dispatch(RawKeyword.ZRANGESTORE, new IntegerOutput<>(StringCodec.UTF8),
                            new CommandArgs<String, String>(StringCodec.UTF8).addKey("adr:zdst").addKey("adr:zsrc")
                                    .add(0).add(-1));
                    source.sync().dispatch(RawKeyword.GEOSEARCHSTORE, new IntegerOutput<>(StringCodec.UTF8),
                            new CommandArgs<String, String>(StringCodec.UTF8).addKey("adr:gsdst").addKey("adr:geo")
                                    .add("FROMLONLAT").add(15.0).add(37.0).add("BYRADIUS").add(200.0).add("km")
                                    .add("ASC"));
                }

                // KEYLESS_FORWARD: PUBLISH (delivered to live subscriber on standalone target)
                source.sync().publish("adr:chan", "hello-pubsub");

                // KEYLESS_FORWARD: FUNCTION LOAD (on 7.0 -> 7.0)
                if (bothAtLeast70) {
                    String lib = "#!lua name=adr044lib\n"
                            + "redis.register_function('adr044echo', function(keys, args) return args[1] end)";
                    source.sync().dispatch(RawKeyword.FUNCTION, new ValueOutput<>(StringCodec.UTF8),
                            new CommandArgs<String, String>(StringCodec.UTF8).add("LOAD").add(lib));
                }

                source.sync().set("adr:done", "yes");
                await(() -> "yes".equals(target.sync().get("adr:done"))
                        && receivedPubSub.contains("adr:chan=hello-pubsub"), runner);

                assertEquals("hello redis", target.sync().get("adr:str"));
                assertEquals(List.of("head", "mid", "tail"), target.sync().lrange("adr:list", 0, -1));
                assertEquals(List.of("m2"), target.sync().zrange("adr:zset", 0, -1));
                assertEquals(1, target.sync().xpending("adr:stream", "grp").getCount());
                assertEquals(Long.valueOf(1L),
                        target.sync().xpending("adr:stream", "grp").getConsumerMessageCount().get("c2"));
                // STORE (without STOREDIST) stores the 52-bit geohash as ZSET score: Palermo < Catania.
                assertEquals(List.of("Palermo", "Catania"), target.sync().zrange("adr:geodst", 0, -1));
                assertTrue(receivedPubSub.contains("adr:chan=hello-pubsub"),
                        "PUBLISH must reach standalone target subscribers: " + receivedPubSub);
                if (bothAtLeast62) {
                    assertEquals(List.of("a", "b"), target.sync().zrange("adr:zdst", 0, -1));
                    assertEquals(List.of("Palermo", "Catania"), target.sync().zrange("adr:gsdst", 0, -1));
                }
                if (bothAtLeast70) {
                    String echoed = target.sync().dispatch(RawKeyword.FCALL, new ValueOutput<>(StringCodec.UTF8),
                            new CommandArgs<String, String>(StringCodec.UTF8).add("adr044echo").add(0)
                                    .add("from-target"));
                    assertEquals("from-target", echoed);
                }
            } finally {
                runner.close();
                if (major(sourceVersion) >= 7)
                    source.sync().dispatch(RawKeyword.FUNCTION, new StatusOutput<>(StringCodec.UTF8),
                            new CommandArgs<String, String>(StringCodec.UTF8).add("FLUSH"));
                if (major(targetVersion) >= 7)
                    target.sync().dispatch(RawKeyword.FUNCTION, new StatusOutput<>(StringCodec.UTF8),
                            new CommandArgs<String, String>(StringCodec.UTF8).add("FLUSH"));
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-044 §8: a master puts {@code SCRIPT LOAD} / {@code SCRIPT FLUSH} into the replication
     * stream verbatim (Redis 5+). The runner skips them: the task stays CAUGHT_UP, a script's writes
     * land on the target as their effects, and the target keeps its own script cache — a script
     * pre-loaded on the target survives the source's FLUSH and the source's script is never loaded
     * there.
     */
    @Test
    void adr044ScriptLoadAndFlushAreSkippedWhileScriptWritesReplicate() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("adr:script", "ready");
            String targetOnly = loadScript(target, "return 'target-only'");

            var runner = wired(210, "epoch-adr044-script", "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}")
                    .runner();
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(210, 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "ready".equals(target.sync().get("adr:script")) && "CAUGHT_UP".equals(runner.phase()),
                        runner);

                String sourceSha = loadScript(source, "return 42");
                Long written = source.sync().eval(
                        "redis.replicate_commands() redis.call('SET', KEYS[1], ARGV[1]) return 1",
                        io.lettuce.core.ScriptOutputType.INTEGER, new String[]{"adr:lua"}, "from-lua");
                source.sync().dispatch(RawKeyword.SCRIPT, new StatusOutput<>(StringCodec.UTF8),
                        new CommandArgs<String, String>(StringCodec.UTF8).add("FLUSH"));
                source.sync().set("adr:after-flush", "yes");

                await(() -> "yes".equals(target.sync().get("adr:after-flush")) && "CAUGHT_UP".equals(runner.phase()),
                        runner);
                assertEquals(1L, written);
                assertEquals("from-lua", target.sync().get("adr:lua"));
                assertEquals("target-only",
                        target.sync().evalsha(targetOnly, io.lettuce.core.ScriptOutputType.VALUE));
                assertThrows(RedisCommandExecutionException.class,
                        () -> target.sync().evalsha(sourceSha, io.lettuce.core.ScriptOutputType.VALUE));
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    private static String loadScript(StatefulRedisConnection<String, String> connection, String script) {
        return connection.sync().dispatch(RawKeyword.SCRIPT, new ValueOutput<>(StringCodec.UTF8),
                new CommandArgs<String, String>(StringCodec.UTF8).add("LOAD").add(script));
    }

    /**
     * ADR-044 §3: when the source is Redis 7.0+ and the target is older than 7.0, a replicated
     * {@code FUNCTION LOAD} blocks before reaching the target with
     * {@code BLOCKED_UNSUPPORTED_REDIS_VERSION}, and script source never appears in any record.
     */
    @Test
    void adr044FunctionLoadBlocksWhenTargetIsBelow70() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            String sourceVersion = infoField(source.sync().info("server"), "redis_version");
            String targetVersion = infoField(target.sync().info("server"), "redis_version");
            assumeTrue(major(sourceVersion) >= 7 && olderThan(targetVersion, 7, 0),
                    "a 7.x source and a target before 7.0 are needed, not " + sourceVersion + " -> "
                            + targetVersion);
            source.sync().flushall();
            target.sync().flushall();
            source.sync().dispatch(RawKeyword.FUNCTION, new StatusOutput<>(StringCodec.UTF8),
                    new CommandArgs<String, String>(StringCodec.UTF8).add("FLUSH"));
            source.sync().set("plain", "copied");

            Wired wired = wired(209, "epoch-adr044-fn-block", "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}");
            var runner = wired.runner();
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(209, 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("plain")), runner);

                String secretLib = "#!lua name=adr044secret\n"
                        + "redis.register_function('f1', function() return 'top-secret-body' end)";
                source.sync().dispatch(RawKeyword.FUNCTION, new ValueOutput<>(StringCodec.UTF8),
                        new CommandArgs<String, String>(StringCodec.UTF8).add("LOAD").add(secretLib));
                await(() -> "BLOCKED".equals(runner.phase()), runner);
                verify(wired.reporter()).transition(eq(209L), eq(SyncContractStatus.BLOCKED), isNull(),
                        eq("BLOCKED_UNSUPPORTED_REDIS_VERSION"), eq(runner.lastFailure()),
                        startsWith("sync runner blocked ("));
                assertFalse(runner.lastFailure().contains("top-secret-body"), runner.lastFailure());
                var events = ArgumentCaptor.<String>captor();
                verify(wired.sync(), atLeastOnce()).appendTaskEvent(eq(209L), anyString(), events.capture());
                assertTrue(events.getAllValues().stream().noneMatch(line -> line.contains("top-secret-body")),
                        events.getAllValues().toString());
            } finally {
                runner.close();
                source.sync().dispatch(RawKeyword.FUNCTION, new StatusOutput<>(StringCodec.UTF8),
                        new CommandArgs<String, String>(StringCodec.UTF8).add("FLUSH"));
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /** Commands this Lettuce has no typed method for or needs raw argument layout for. */
    private enum RawKeyword implements ProtocolKeyword {
        XSETID, GEORADIUS, GEOSEARCHSTORE, ZRANGESTORE, FUNCTION, FCALL, SCRIPT;

        @Override
        public byte[] getBytes() {
            return name().getBytes(StandardCharsets.US_ASCII);
        }
    }

    /** The major version of a {@code redis_version} value such as {@code 7.0.10}. */
    private static int major(String redisVersion) {
        return Integer.parseInt(redisVersion.substring(0, redisVersion.indexOf('.')));
    }

    private static int minor(String redisVersion) {
        return Integer.parseInt(redisVersion.substring(redisVersion.indexOf('.') + 1, redisVersion.lastIndexOf('.')));
    }

    /** Whether a {@code redis_version} is older than {@code major.minor}, such as {@code 6.2}. */
    private static boolean olderThan(String redisVersion, int atMajor, int atMinor) {
        return major(redisVersion) < atMajor || major(redisVersion) == atMajor && minor(redisVersion) < atMinor;
    }

    /**
     * A diskless source: the full-sync RDB comes without a length and ends at its EOF marker, and
     * the writes landing while it streams stay off the link until the worker acknowledges the full
     * sync's offset. A writer starts when the worker's replica attaches and keeps writing past the
     * master's fork and the transfer, so its writes land before the fork (in the RDB), while it
     * streams (buffered on the master) and behind it (live): the target must end up with all of
     * them, once.
     */
    @Test
    void copiesADisklessFullSyncWithTheWritesBufferedDuringTheTransfer() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var control = source.sync();
            String diskless = control.configGet("repl-diskless-sync").get("repl-diskless-sync");
            String delay = control.configGet("repl-diskless-sync-delay").get("repl-diskless-sync-delay");
            Thread writer = null;
            try {
                // No wait for further replicas: the fork comes at the master's next cron tick.
                control.configSet("repl-diskless-sync", "yes");
                control.configSet("repl-diskless-sync-delay", "0");
                control.flushall();
                target.sync().flushall();
                // Large enough that streaming the RDB takes longer than a batch of writes.
                var random = new Random(43);
                Map<String, String> base = new HashMap<>();
                for (int i = 0; i < 12_000; i++)
                    base.put("diskless:" + i, randomValue(random, 600));
                control.mset(base);

                WorkerSyncTask task = task(183, "epoch-diskless");
                WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                        WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                        null, null, "NONE", null);
                byte[] masterKey = new byte[32];
                java.util.Arrays.fill(masterKey, (byte) 9);
                String keyRing = "v1:" + Base64.getEncoder().encodeToString(masterKey);
                var runner = runner(task, false, profiles, keyRing);
                AtomicReference<Throwable> writerFailure = new AtomicReference<>();
                try {
                    runner.prepare();
                    runner.leaseAcquired(runtime(task.id(), 1));
                    runner.prepareFreshTarget();
                    runner.start();
                    writer = new Thread(() -> bufferedWriter(sourceClient, writerFailure), "diskless-writer");
                    writer.start();

                    await(() -> "CAUGHT_UP".equals(runner.phase()), runner);
                    await(() -> caughtUpWithSource(runner, source), runner);
                    // The burst outlasts a full sync that is quick about it: what the target ends
                    // up with is judged once the writer is done, not on the sample above.
                    writer.join(Duration.ofSeconds(10).toMillis());
                    assertFalse(writer.isAlive(), "the writer must land its whole burst");
                    assertNull(writerFailure.get(), "the writer must land its whole burst");
                    await(() -> caughtUpWithSource(runner, source), runner);

                    Set<String> sourceKeys = new HashSet<>(source.sync().keys("*"));
                    Set<String> targetKeys = new HashSet<>(target.sync().keys("*"));
                    sourceKeys.removeIf(key -> key.startsWith("__redis_ops_sync_"));
                    targetKeys.removeIf(key -> key.startsWith("__redis_ops_sync_"));
                    assertEquals(sourceKeys, targetKeys, "the target must hold exactly the source's keys");
                    assertEquals(12_000 + BUFFERED_WRITES, sourceKeys.size());
                    List<String> sorted = new ArrayList<>(sourceKeys);
                    java.util.Collections.sort(sorted);
                    for (int start = 0; start < sorted.size(); start += 500) {
                        String[] batch = sorted.subList(start, Math.min(sorted.size(), start + 500))
                                .toArray(new String[0]);
                        assertEquals(source.sync().mget(batch), target.sync().mget(batch), "values from " + start);
                    }

                    source.sync().set("after-diskless", "copied");
                    await(() -> "copied".equals(target.sync().get("after-diskless")), runner);
                } finally {
                    if (writer != null) {
                        writer.interrupt();
                        writer.join(Duration.ofSeconds(10).toMillis());
                    }
                    runner.close();
                }
            } finally {
                control.configSet("repl-diskless-sync", diskless);
                control.configSet("repl-diskless-sync-delay", delay);
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * 6000 SETs in batches of ten from the moment a replica attaches: the master forks about a
     * second later, and the burst outlasts its transfer.
     */
    private static void bufferedWriter(RedisClient sourceClient, AtomicReference<Throwable> failure) {
        try (StatefulRedisConnection<String, String> writer = sourceClient.connect()) {
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (!"1".equals(infoField(writer.sync().info("replication"), "connected_slaves"))) {
                if (System.nanoTime() >= deadline)
                    throw new IllegalStateException("the worker's replica did not attach");
                Thread.sleep(5);
            }
            writer.setAutoFlushCommands(false);
            List<RedisFuture<?>> replies = new ArrayList<>();
            for (int i = 0; i < BUFFERED_WRITES; i++) {
                replies.add(writer.async().set("buffered:" + i, "v".repeat(150)));
                if (i % 10 == 9) {
                    writer.flushCommands();
                    Thread.sleep(2);
                }
            }
            writer.flushCommands();
            if (!LettuceFutures.awaitAll(Duration.ofSeconds(20), replies.toArray(new RedisFuture[0])))
                throw new IllegalStateException("the master did not take the burst");
        } catch (Throwable error) {
            failure.compareAndSet(null, error);
        }
    }

    /** One sample on which the runner took and applied everything the source had propagated. */
    private static boolean caughtUpWithSource(StandaloneSyncTaskRunner runner,
            StatefulRedisConnection<String, String> source) {
        var progress = java.util.regex.Pattern.compile("received=(\\d+), applied=(\\d+)")
                .matcher(runner.diagnostics());
        assertTrue(progress.find(), runner.diagnostics());
        long master = masterOffset(source.sync());
        return Long.parseLong(progress.group(1)) == master && Long.parseLong(progress.group(2)) == master;
    }

    /** Incompressible: the RDB stays large enough for the transfer to outlast a batch of writes. */
    private static String randomValue(Random random, int length) {
        String alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        StringBuilder value = new StringBuilder(length);
        for (int i = 0; i < length; i++)
            value.append(alphabet.charAt(random.nextInt(alphabet.length())));
        return value.toString();
    }

    /**
     * ADR-040 §3: a batch whose every command is skipped (keys outside the include patterns)
     * advances the in-memory offset but writes no cursor; five idle seconds produce exactly one
     * write carrying everything deferred, and a drain writes whatever is still deferred before it
     * returns. The test works in the five seconds right after a flush.
     */
    @Test
    @EnabledIfEnvironmentVariable(named = "SYNC_IT_POLICY_VERSION", matches = "v3")
    void fullySkippedBatchesDeferTheCursorUntilIdleOrDrain() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("kept:full", "copied");
            WorkerSyncTask task = task(93, "epoch-defer", "[\"kept:*\"]", "[]");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            byte[] masterKey = new byte[32];
            String keyRing = "v1:" + Base64.getEncoder().encodeToString(masterKey);
            var runner = runner(task, false, profiles, keyRing);
            try (var cursor = new TargetCommandSession(profiles.get(2), 0, task.id(), Duration.ofSeconds(5),
                    Duration.ofSeconds(10))) {
                try {
                    runner.prepare();
                    runner.leaseAcquired(runtime(task.id(), 1));
                    runner.prepareFreshTarget();
                    runner.start();
                    await(() -> "copied".equals(target.sync().get("kept:full"))
                            && ("INCR_SYNCING".equals(runner.phase()) || "CAUGHT_UP".equals(runner.phase())), runner);
                    source.sync().set("kept:incremental", "copied");
                    await(() -> "copied".equals(target.sync().get("kept:incremental")), runner);
                    long confirmed = awaitAppliedPast(runner, -1);

                    // Skipped commands start the idle clock: within five seconds one cursor write
                    // has carried them, and the target saw no SET but that one.
                    for (int i = 0; i < 10; i++)
                        source.sync().set("skipped:" + i, "must-not-copy");
                    long inMemory = awaitAppliedPast(runner, confirmed);
                    assertTrue(inMemory > confirmed);
                    long writes = targetSets(target);
                    await(() -> cursorOffset(cursor).appliedOffset() > confirmed, runner);
                    long flushed = cursorOffset(cursor).appliedOffset();
                    assertTrue(flushed >= inMemory, "flushed=" + flushed + ", applied=" + inMemory);
                    assertEquals(writes + 1, targetSets(target), "one deferred write for the skipped commands");
                    assertNull(target.sync().get("skipped:9"));
                    // ADR-043: nothing writes a heartbeat any more, on the source or the target.
                    assertTrue(source.sync().keys("__redis_ops_sync_hb__*").isEmpty());
                    assertTrue(target.sync().keys("__redis_ops_sync_hb__*").isEmpty());

                    // Right after a flush nothing is deferred and the next flush is five seconds
                    // away: fifty more skipped commands leave the cursor exactly where it is.
                    long before = flushed;
                    for (int i = 10; i < 60; i++)
                        source.sync().set("skipped:" + i, "must-not-copy");
                    inMemory = awaitAppliedPast(runner, flushed);
                    assertEquals(before, cursorOffset(cursor).appliedOffset(),
                            "a fully skipped batch must not write the cursor");
                    assertEquals(writes + 1, targetSets(target), "fifty skipped commands, no cursor write");
                    assertNull(target.sync().get("skipped:59"));

                    // A drain writes the deferred cursor — once — before it returns.
                    assertTrue(runner.drain(Duration.ofSeconds(10)));
                    assertTrue(cursorOffset(cursor).appliedOffset() >= inMemory,
                            "a drain must write the deferred cursor");
                    assertEquals(writes + 2, targetSets(target), "the drain's single cursor write");
                } finally {
                    runner.close();
                }
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-040 §3: the incremental batch size is the task row's (5 here), read again for every batch, so a
     * row pushed through updateLimits (8) applies to the very next batch and a row without a size falls
     * back to the worker default (100 here) without a restart. The cursor is written once per batch and
     * nothing else in the window is a SET, so cursor writes count batches: forty INCRs queued while the
     * applier are eight batches of five, five of eight, then one of forty. The upper bound of every
     * count leaves room for a cursor write that is not the burst's (the idle flush of a deferred
     * cursor).
     */
    @Test
    void incrementalBatchSizeComesFromTheTaskRowAndChangesApplyLive() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("base", "copied");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            var runner = runner(task(94, "epoch-batch", 5), false, profiles,
                    "v1:" + Base64.getEncoder().encodeToString(new byte[32]));
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(94, 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("base"))
                        && ("INCR_SYNCING".equals(runner.phase()) || "CAUGHT_UP".equals(runner.phase())), runner);
                long applied = awaitAppliedPast(runner, -1);

                Burst five = burst(runner, source, target, "five", applied);
                assertTrue(five.cursorWrites() >= 8 && five.cursorWrites() <= 10, "batches of five: " + five);
                // The platform's limits update reaches the runner as a new task row.
                runner.updateLimits(task(94, "epoch-batch", 8));
                Burst eight = burst(runner, source, target, "eight", five.applied());
                assertTrue(eight.cursorWrites() >= 5 && eight.cursorWrites() <= 7, "batches of eight: " + eight);
                // A row that names no size: the worker default of 100 applies from the next batch on.
                runner.updateLimits(task(94, "epoch-batch", 0));
                Burst workerDefault = burst(runner, source, target, "default", eight.applied());
                assertTrue(workerDefault.cursorWrites() >= 1 && workerDefault.cursorWrites() <= 3,
                        "one batch of forty: " + workerDefault);
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-049: the applier is held to 5,000 commands a second and thirty thousand arrive in one burst.
     * The reader used to wait for room once its inbox was full, and the difference piled up in the
     * source's replica buffer; it now puts every command on the spool and reads on (since ADR-054 the
     * only path), so the whole burst is read while most of it is still to be applied. The applier takes
     * the difference from the spool at its own pace, and the target ends with exactly the source's keys.
     */
    @Test
    void spillsABurstIntoTheSpoolWhileTheApplierIsRateLimited() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        WorkerSyncTask task = task(215, "epoch-spill", "[\"*\"]", "[]",
                v3() ? "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}" : "{}", 100, SPILL_RATE);
        WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                null, null, "NONE", null);
        WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var control = source.sync();
            control.flushall();
            target.sync().flushall();
            control.set("spill:full", "copied");
            var runner = new StandaloneSyncTaskRunner(task, false, profiles, sync,
                    mock(SyncRunnerStateReporter.class),
                    new SpoolKeyProvider("v1:" + Base64.getEncoder().encodeToString(new byte[32])),
                    new RedisDataEndpointResolver(5000), new ObjectMapper(), dataDirectory, 1024 * 1024,
                    Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100, 4 * 1024 * 1024L,
                    64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1), splitSettings(),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("spill:full"))
                        && "CAUGHT_UP".equals(runner.phase()), runner);

                int reserved = target.sync().keys("__redis_ops_sync_*").size();
                long before = masterOffset(control);
                long started = System.nanoTime();
                source.setAutoFlushCommands(false);
                List<RedisFuture<?>> replies = new ArrayList<>();
                for (int i = 0; i < SPILLED; i++)
                    replies.add(source.async().set("spill:" + i, "value-" + i));
                source.flushCommands();
                assertTrue(LettuceFutures.awaitAll(Duration.ofSeconds(20), replies.toArray(new RedisFuture[0])),
                        "the source did not take the burst");
                source.setAutoFlushCommands(true);
                long burstEnd = masterOffset(control);
                // Read whole while most of it is still to be applied: the reader did not wait for the
                // applier, which has about six seconds of the burst left at its rate.
                long backlog = awaitReceivedPast(runner, burstEnd);
                assertTrue(backlog > (burstEnd - before) / 2, "the applier must lag the read burst: "
                        + backlog + " bytes of " + (burstEnd - before));
                await(() -> target.sync().dbsize() == source.sync().dbsize() + reserved, runner);
                assertTrue(System.nanoTime() - started >= Duration.ofSeconds(4).toNanos(),
                        "the catch-up from the spool stays within the rate limit: "
                                + (System.nanoTime() - started) / 1e9 + " s for " + SPILLED + " commands");

                // One more write behind the backlog: handed out from the spool like the rest.
                control.set("spill:after", "copied");
                await(() -> "copied".equals(target.sync().get("spill:after")), runner);
                Set<String> sourceKeys = new HashSet<>(control.keys("*"));
                Set<String> targetKeys = new HashSet<>(target.sync().keys("*"));
                targetKeys.removeIf(key -> key.startsWith("__redis_ops_sync_"));
                assertEquals(sourceKeys, targetKeys, "the target must hold exactly the source's keys");
                assertEquals(SPILLED + 2, sourceKeys.size());
                List<String> sorted = new ArrayList<>(sourceKeys);
                java.util.Collections.sort(sorted);
                for (int start = 0; start < sorted.size(); start += 500) {
                    String[] batch = sorted.subList(start, Math.min(sorted.size(), start + 500))
                            .toArray(new String[0]);
                    assertEquals(control.mget(batch), target.sync().mget(batch), "values from " + start);
                }
                assertTrue("INCR_SYNCING".equals(runner.phase()) || "CAUGHT_UP".equals(runner.phase()),
                        runner.phase());
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * A spool limit under the segment size (ADR-053, the live finding of 2026-12-19): the reader waits
     * at nine tenths of it, and the room it waits for comes back only as the applier deletes closed
     * segments behind itself. The active segment used to close only when the next record did not fit
     * it, so under a limit that low the one segment held the spool over the line for good: received
     * froze at the line, nothing failed, and the task looked alive. The wait now seals the active
     * segment - never inside a transaction, whose commands are applied as a whole - and the idle
     * applier prunes behind itself; the burst gets through in several rounds of wait and resume at
     * the applier's rate, and the spool never passes its limit.
     */
    @Test
    void waitsOutASmallSpoolLimitAndReadsOnAsTheApplierFreesIt() throws Exception {
        long spoolLimit = 512 * 1024L; // half the segment size: a seal is the only way its room comes back
        int plain = 30_000;
        int transactions = 300;
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        WorkerSyncTask task = task(221, "epoch-spool-limit", "[\"*\"]", "[]",
                v3() ? "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}" : "{}", 100, 10_000, spoolLimit);
        WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                null, null, "NONE", null);
        WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var control = source.sync();
            control.flushall();
            target.sync().flushall();
            control.set("limit:full", "copied");
            var runner = new StandaloneSyncTaskRunner(task, false, profiles, sync,
                    mock(SyncRunnerStateReporter.class),
                    new SpoolKeyProvider("v1:" + Base64.getEncoder().encodeToString(new byte[32])),
                    new RedisDataEndpointResolver(5000), new ObjectMapper(), dataDirectory, 1024 * 1024,
                    Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100, 4 * 1024 * 1024L,
                    64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1), splitSettings(),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("limit:full"))
                        && "CAUGHT_UP".equals(runner.phase()), runner);

                int reserved = target.sync().keys("__redis_ops_sync_*").size();
                long before = masterOffset(control);
                long started = System.nanoTime();
                source.setAutoFlushCommands(false);
                List<RedisFuture<?>> replies = new ArrayList<>();
                for (int i = 0; i < plain; i++)
                    replies.add(source.async().set("limit:" + i, "value-" + i));
                // Small transactions between the plain writes: the reader reads each one through to
                // its EXEC even past the line, and the rest of the burst waits outside them.
                for (int t = 0; t < transactions; t++) {
                    source.async().multi();
                    for (int i = 0; i < 10; i++)
                        source.async().set("limit:tx:" + t + ":" + i, "value-" + i);
                    replies.add(source.async().exec());
                }
                source.flushCommands();
                assertTrue(LettuceFutures.awaitAll(Duration.ofSeconds(20), replies.toArray(new RedisFuture[0])),
                        "the source did not take the burst");
                source.setAutoFlushCommands(true);
                long burstEnd = masterOffset(control);
                // Three times the limit on the wire, half as much again in the spool (32 bytes a record more).
                assertTrue(burstEnd - before > 2 * spoolLimit, "the burst must fill the spool several times over: "
                        + (burstEnd - before) + " bytes against a limit of " + spoolLimit);
                AtomicLong peak = new AtomicLong();
                await(() -> {
                    peak.accumulateAndGet(runner.spoolBytes(), Math::max);
                    return target.sync().dbsize() == source.sync().dbsize() + reserved;
                }, runner);
                long seconds = (System.nanoTime() - started) / 1_000_000_000;
                assertTrue(peak.get() >= spoolLimit * 9 / 10, "the reader must have waited on the limit: the spool "
                        + "peaked at " + peak.get() + " bytes, the line is " + spoolLimit * 9 / 10);
                assertTrue(peak.get() <= spoolLimit, "the spool passed its limit: " + peak.get() + " bytes");
                assertTrue(seconds >= 2, "the catch-up runs at the applier's rate: " + seconds + " s");
                Set<String> sourceKeys = new HashSet<>(control.keys("*"));
                Set<String> targetKeys = new HashSet<>(target.sync().keys("*"));
                targetKeys.removeIf(key -> key.startsWith("__redis_ops_sync_"));
                assertEquals(sourceKeys, targetKeys, "the target must hold exactly the source's keys");
                assertEquals(plain + 10 * transactions + 1, sourceKeys.size());
                assertEquals(control.mget("limit:0", "limit:" + (plain - 1), "limit:tx:0:0",
                        "limit:tx:" + (transactions - 1) + ":9"),
                        target.sync().mget("limit:0", "limit:" + (plain - 1), "limit:tx:0:0",
                                "limit:tx:" + (transactions - 1) + ":9"));
                assertTrue("INCR_SYNCING".equals(runner.phase()) || "CAUGHT_UP".equals(runner.phase()),
                        runner.phase());
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * The limit is hard where the wait leaves it: a record that does not fit under it blocks the task
     * once, with a reason, and is neither written nor counted (ADR-053, 2026-12-19). The check used to
     * come after the write, as an IllegalStateException: the reader's reconnect PSYNCed at the offset it
     * had not advanced and appended the same record again, for as long as the disk lasted. Here it is
     * the rest of a transaction that outruns the tenth of the limit: the reader reads a transaction
     * through to its EXEC, as its commands are applied as a whole.
     */
    @Test
    void aRecordThatDoesNotFitUnderTheSpoolLimitBlocksTheTaskOnce() throws Exception {
        long spoolLimit = 512 * 1024L;
        String large = "x".repeat(230 * 1024);
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        WorkerSyncTask task = task(222, "epoch-spool-limit-exceeded", "[\"*\"]", "[]",
                v3() ? "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}" : "{}", 100, 10_000, spoolLimit);
        WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                null, null, "NONE", null);
        SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
        WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var control = source.sync();
            control.flushall();
            target.sync().flushall();
            control.set("limit:full", "copied");
            var runner = new StandaloneSyncTaskRunner(task, false, profiles, sync, reporter,
                    new SpoolKeyProvider("v1:" + Base64.getEncoder().encodeToString(new byte[32])),
                    new RedisDataEndpointResolver(5000), new ObjectMapper(), dataDirectory, 1024 * 1024,
                    Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100, 4 * 1024 * 1024L,
                    64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1), splitSettings(),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("limit:full"))
                        && "CAUGHT_UP".equals(runner.phase()), runner);

                // 5,000 small records, about 400 KB in the spool and so under the line, then one of 230 KB.
                control.multi();
                for (int i = 0; i < 5_000; i++)
                    control.set("limit:tx:" + i, "value-" + i);
                control.set("limit:large", large);
                control.exec();
                await(() -> "BLOCKED".equals(runner.phase()), runner);
                assertTrue(runner.lastFailure().matches(".+: sync spool limit exceeded: [0-9]+ bytes are held and a "
                        + "record of [0-9]+ bytes does not fit under " + spoolLimit), runner.lastFailure());
                verify(reporter).transition(eq(task.id()), eq(SyncContractStatus.BLOCKED), isNull(),
                        eq("BLOCKED_SPOOL_LIMIT_EXCEEDED"), anyString(), anyString());
                long held = runner.spoolBytes();
                assertTrue(held <= spoolLimit, "nothing of the record was written: " + held + " bytes");
                assertNull(target.sync().get("limit:large"), "a transaction without its EXEC is not applied");

                // Once: the reader is done and stays done; nothing reconnects to append the record again.
                long received = receivedOffset(runner);
                Thread.sleep(1000);
                assertEquals(received, receivedOffset(runner), "the received offset must not move again");
                assertEquals(held, runner.spoolBytes(), "the spool must not grow again");
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /** What the reader had taken, as the runner's diagnostics report it. */
    private static long receivedOffset(StandaloneSyncTaskRunner runner) {
        java.util.regex.Matcher progress = java.util.regex.Pattern.compile("received=(\\d+), applied=(\\d+)")
                .matcher(runner.diagnostics());
        assertTrue(progress.find(), runner.diagnostics());
        return Long.parseLong(progress.group(1));
    }

    /**
     * Waits until the reader has taken everything the source had replicated at {@code through}, and
     * returns how far the applier is behind that in replication bytes.
     */
    private static long awaitReceivedPast(StandaloneSyncTaskRunner runner, long through) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (true) {
            java.util.regex.Matcher progress = java.util.regex.Pattern.compile("received=(\\d+), applied=(\\d+)")
                    .matcher(runner.diagnostics());
            assertTrue(progress.find(), runner.diagnostics());
            long received = Long.parseLong(progress.group(1));
            long applied = Long.parseLong(progress.group(2));
            if (received >= through)
                return received - applied;
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for the reader; " + runner.diagnostics());
            Thread.sleep(5);
        }
    }

    /**
     * A runner that consumed nothing after its full sync cannot PSYNC its way back: Redis refuses a
     * partial resync before the first byte of the backlog, and a backlog is created one byte past the
     * offset the full resync was requested at. Recovery at that offset used to be
     * BLOCKED_REQUIRES_FULL_RESYNC. A FULLRESYNC that names the task's replication id and starts
     * exactly at the offset the task stopped at means nothing was written on the source since, so the
     * RDB is what the target already holds: the runner drains it and continues, and the first write
     * after the recovery replicates. The attempt is repeated when the source moved its offset while
     * the first runner was attached (before ADR-043 that was the runner's own heartbeat, written once
     * a second on an idle link).
     */
    @Test
    void recoversWhenNothingWasConsumedAfterTheFullSync() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            WorkerSyncTask task = task(181, "epoch-nothing-consumed");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            String keyRing = "v1:" + Base64.getEncoder().encodeToString(new byte[32]);
            boolean quiet = false;
            for (int attempt = 1; attempt <= 3 && !quiet; attempt++)
                quiet = primeAtRest(task, profiles, keyRing, sourceCommands, targetCommands);
            assertTrue(quiet, "the source moved its offset while the first runner was attached");

            var recovered = runner(task, true, profiles, keyRing);
            try {
                recovered.prepare();
                recovered.leaseAcquired(runtime(task.id(), 2));
                recovered.resume();
                // Caught up means the source was PSYNCed again. A write before that lands after the
                // task's offset but before the backlog's first byte, where no PSYNC can resume.
                await(() -> "CAUGHT_UP".equals(recovered.phase()), recovered);
                sourceCommands.set("after-recovery", "copied");
                await(() -> "copied".equals(targetCommands.get("after-recovery")), recovered);
            } finally {
                recovered.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * The same recovery, with the source written to while the task was down. The write lands after the
     * task's offset and before the backlog's first byte, so the source cannot resume from that offset
     * and answers FULLRESYNC - at the new offset, under the same replication id. Nothing is missing
     * (the backlog starts one byte past the task's offset), so recovery PSYNCs again for the next byte,
     * continues, and the write replicates. It used to be BLOCKED_REQUIRES_FULL_RESYNC, which on a
     * diskless source also hit tasks that had missed nothing: the full resync's reply is written when
     * the child forks, and the master's periodic PING can move the offset in between.
     */
    @Test
    void copiesTheWritesTheSourceTookWhileTheTaskWasDownAfterAFullSync() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            WorkerSyncTask task = task(184, "epoch-written-while-down");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            String keyRing = "v1:" + Base64.getEncoder().encodeToString(new byte[32]);
            boolean quiet = false;
            for (int attempt = 1; attempt <= 3 && !quiet; attempt++)
                quiet = primeAtRest(task, profiles, keyRing, sourceCommands, targetCommands);
            assertTrue(quiet, "the source moved its offset while the first runner was attached");

            // The write the task missed: in the backlog, past the task's offset.
            sourceCommands.set("while-down", "copied");
            var recovered = runner(task, true, profiles, keyRing);
            try {
                recovered.prepare();
                recovered.leaseAcquired(runtime(task.id(), 2));
                recovered.resume();
                await(() -> "copied".equals(targetCommands.get("while-down"))
                        && "CAUGHT_UP".equals(recovered.phase()), recovered);
                sourceCommands.set("after-recovery", "copied");
                await(() -> "copied".equals(targetCommands.get("after-recovery")), recovered);
            } finally {
                recovered.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"SPOOL", "HYBRID"})
    void recoversAMissingInteriorSegmentFromTheConfirmedCursor(String mode) throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        var task = withBuffer(task(220, "missing-segment"), mode);
        WorkerRedisConnectionProfilePort profiles = id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (id == 1 ? 6390 : 6391)),
                null, null, "NONE", null);
        var sync = mock(WorkerSyncExecutionPort.class);
        var reporter = mock(SyncRunnerStateReporter.class);
        var held = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        // Freeze the applier just after the baseline, leaving the independent reader active.
        doAnswer(call -> {
            held.countDown();
            if (!release.await(20, java.util.concurrent.TimeUnit.SECONDS))
                throw new IllegalStateException("test did not release the applier");
            return null;
        }).when(reporter).transition(eq(task.id()), eq(SyncContractStatus.CAUGHT_UP), any(),
                isNull(), isNull(), anyString());
        try (var source = sourceClient.connect();
                var target = targetClient.connect();
                var runner = new StandaloneSyncTaskRunner(task, false, profiles, sync, reporter,
                        new SpoolKeyProvider("", "NONE"), new RedisDataEndpointResolver(5000),
                        new ObjectMapper(), dataDirectory, 1024, Duration.ofSeconds(5), Duration.ofSeconds(10),
                        4, 32, 8, 100, 4 * 1024 * 1024L, 64 * 1024 * 1024L, Duration.ofSeconds(2),
                        Duration.ofSeconds(1), splitSettings(),
                        new io.micrometer.core.instrument.simple.SimpleMeterRegistry())) {
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("counter", "10");
            long full = fullSyncs(source.sync());
            long partial = Long.parseLong(infoField(source.sync().info("stats"), "sync_partial_ok"));
            runner.prepare();
            runner.leaseAcquired(runtime(task.id(), 1));
            runner.prepareFreshTarget();
            runner.start();
            try {
                assertTrue(held.await(15, java.util.concurrent.TimeUnit.SECONDS), runner.diagnostics());
                for (int i = 0; i < 64; i++)
                    source.sync().incr("counter");
                awaitReceived(runner, source.sync().info("replication"));
                var spool = (EncryptedSpool) org.springframework.test.util.ReflectionTestUtils.getField(runner,
                        "spool");
                spool.flushDurable();
                assertTrue(Files.exists(spool.directory().resolve("commands-00000002.pseg")));
                Files.delete(spool.directory().resolve("commands-00000001.pseg"));
                assertEquals("10", target.sync().get("counter"));
            } finally {
                release.countDown();
            }
            await(() -> "74".equals(target.sync().get("counter")) && "CAUGHT_UP".equals(runner.phase()), runner);
            assertEquals(full + 1, fullSyncs(source.sync()));
            assertEquals(partial + 1, Long.parseLong(infoField(source.sync().info("stats"), "sync_partial_ok")));
            verify(reporter).transition(eq(task.id()), eq(SyncContractStatus.INCR_SYNCING), isNull(), isNull(),
                    isNull(), eq("incremental source disconnected"));
            verify(sync, atLeastOnce()).updateTaskRpo(eq(task.id()), isNull());
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void hybridWaitsForTheFinalRestoreAndRecoversALostFirstAckFromTheTarget() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        var progress = mock(WorkerSyncExecutionPort.class);
        var task = withBuffer(task(219, "hybrid-first-ack"), "HYBRID");
        WorkerRedisConnectionProfilePort profiles = id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (id == 1 ? 6390 : 6391)),
                null, null, "NONE", null);
        try (var source = sourceClient.connect();
                var target = targetClient.connect();
                var runner = runner(task, false, progress, profiles,
                        "v1:" + Base64.getEncoder().encodeToString(new byte[32]))) {
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("baseline", "one");
            var parsed = new java.util.concurrent.CountDownLatch(1);
            var cut = new java.util.concurrent.atomic.AtomicBoolean();
            var link = new AtomicReference<SourceReplicationSession>();
            doAnswer(call -> {
                io.github.susongyan.redisops.worker.domain.WorkerSyncFullProgress row = call.getArgument(0);
                if (row.totalKeys() != null && row.totalKeys() == 1 && "RESTORING".equals(row.stage()))
                    parsed.countDown();
                if ("COMPLETED".equals(row.status()) && cut.compareAndSet(false, true)) {
                    // Target has committed. Lose the link and this observational update before ACK.
                    link.get().close();
                    throw new IllegalStateException("simulated progress outage");
                }
                return null;
            }).when(progress).upsertFullProgress(any());
            runner.prepare();
            runner.leaseAcquired(runtime(task.id(), 1));
            runner.prepareFreshTarget();
            runner.pause();
            long requests = fullSyncs(source.sync());
            long restores = targetRestores(target);
            runner.start();
            assertTrue(parsed.await(10, java.util.concurrent.TimeUnit.SECONDS), runner.diagnostics());
            link.set((SourceReplicationSession) org.springframework.test.util.ReflectionTestUtils
                    .getField(runner, "source"));
            source.sync().incr("after-snapshot");
            assertTrue(link.get().lastAckOffset() < 0);
            assertEquals(0, runner.spoolBytes());
            assertNull(target.sync().get("baseline"));
            assertNull(target.sync().get("after-snapshot"));
            assertFalse(cut.get());

            runner.resume();
            await(() -> cut.get() && "CAUGHT_UP".equals(runner.phase())
                    && "1".equals(target.sync().get("after-snapshot")), runner);
            assertEquals("one", target.sync().get("baseline"));
            assertEquals(requests + 1, fullSyncs(source.sync()));
            assertEquals(restores + 1, targetRestores(target));
            assertTrue(link.get().lastAckOffset() < 0, "the original connection never sent its first ACK");
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /** ADR-085. No disk artifact can replace the missing target baseline. */
    @Test
    void blocksAnUnconfirmedFullEvenAfterTheSourceBacklogExpires() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            WorkerSyncTask task = task(217, "epoch-redo-off");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            String keyRing = "v1:" + Base64.getEncoder().encodeToString(new byte[32]);
            stopBehindTheRdb(task, profiles, keyRing, sourceCommands, targetCommands);
            releaseReplicationBacklog(sourceCommands);
            sourceCommands.set("while-down", "copied");

            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            var recovered = runner(task, true, sync, profiles, keyRing);
            try {
                recovered.prepare();
                recovered.leaseAcquired(runtime(task.id(), 2));
                long restores = targetRestores(target);
                recovered.resume();
                awaitPhase("BLOCKED", recovered);
                assertTrue(recovered.lastFailure().contains("full checkpoint missing"),
                        recovered.lastFailure());
                verify(sync).appendTaskEvent(eq(217L), anyString(),
                        eq("FULL_RESYNC_REQUIRED generation=2 reason=BLOCKED_REQUIRES_FULL_RESYNC"));
                verify(sync, never()).deleteFullProgress(anyLong(), anyString(), anyString());
                verify(sync, never()).upsertFullProgress(any());
                assertEquals(restores, targetRestores(target), "no RESTORE may reach the target behind the probe");
                assertNull(targetCommands.get("redo:0"));
                assertNull(targetCommands.get("while-down"));
            } finally {
                recovered.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void blockedTakeoverNeitherReplaysNorDownloadsAFreshRdb() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            WorkerSyncTask task = task(218, "epoch-takeover-redo");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            String keyRing = "v1:" + Base64.getEncoder().encodeToString(new byte[32]);
            stopBehindTheRdb(task, profiles, keyRing, sourceCommands, targetCommands);
            // The redo is decided before any PSYNC: the source keeps its backlog here.
            sourceCommands.set("while-down", "copied");

            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            var recovered = runner(task, true, sync, profiles, keyRing);
            try (EncryptedSpool holder = new EncryptedSpool(dataDirectory, task.id(), null, task.fullSyncEpoch(),
                    true, null, SpoolEncryption.NONE, 1024, 64L * 1024 * 1024)) {
                holder.prepare();
                recovered.prepare();
                recovered.leaseAcquired(runtime(task.id(), 2));
                long restores = targetRestores(target);
                long fullSyncs = fullSyncs(sourceCommands);
                recovered.resume();
                awaitPhase("BLOCKED", recovered);
                assertEquals(restores, targetRestores(target));
                assertEquals(fullSyncs, fullSyncs(sourceCommands));
                assertNull(targetCommands.get("redo:499"));
                assertNull(targetCommands.get("while-down"));
                verify(sync, never()).deleteFullProgress(anyLong(), anyString(), anyString());
            } finally {
                recovered.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * Runs a first runner of {@code task} until its RDB is spooled with nothing applied to the target
     * (the applier is paused before the start), then closes it: the target has no cursor, and the
     * spool on disk holds the RDB and the metadata of the attempt - what a worker that died behind
     * the RDB leaves.
     */
    private void stopBehindTheRdb(WorkerSyncTask task, WorkerRedisConnectionProfilePort profiles, String keyRing,
            RedisCommands<String, String> source, RedisCommands<String, String> target) throws Exception {
        source.flushall();
        target.flushall();
        releaseReplicationBacklog(source);
        for (int i = 0; i < 500; i++)
            source.set("redo:" + i, "value-" + i);
        var first = runner(task, false, profiles, keyRing);
        try {
            first.prepare();
            first.leaseAcquired(runtime(task.id(), 1));
            first.prepareFreshTarget();
            first.pause();
            first.start();
            var current = (EncryptedSpool) org.springframework.test.util.ReflectionTestUtils.getField(first, "spool");
            awaitFile(current.directory().resolve("full.meta"));
            // Simulate a crashed process retaining its entire old directory.
            Path retained = Files.createDirectory(current.directory().resolveSibling("run-crashed"));
            try (var files = Files.list(current.directory())) {
                for (Path file : files.toList())
                    if (!file.getFileName().toString().equals(".owner.lock"))
                        Files.copy(file, retained.resolve(file.getFileName()));
            }
            assertNull(target.get("redo:0"), "no key may reach the target behind the pause");
        } finally {
            first.close();
        }
    }

    private static void awaitFile(Path file) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!Files.exists(file)) {
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for " + file);
            Thread.sleep(50);
        }
    }

    /** RESTORE calls the target counted so far: what a re-applied RDB shows. */
    private static long targetRestores(StatefulRedisConnection<String, String> target) {
        java.util.regex.Matcher matcher = java.util.regex.Pattern.compile("cmdstat_restore:calls=(\\d+)")
                .matcher(target.sync().info("commandstats"));
        return matcher.find() ? Long.parseLong(matcher.group(1)) : 0;
    }

    private static long fullSyncs(RedisCommands<String, String> source) {
        return source.info("stats").lines().filter(line -> line.startsWith("sync_full:"))
                .mapToLong(line -> Long.parseLong(line.substring("sync_full:".length()))).findFirst().orElseThrow();
    }

    /** Waits for one phase; a FAILED runner, or a BLOCKED one on the way to another phase, ends the wait. */
    private static void awaitPhase(String phase, StandaloneSyncTaskRunner runner) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!phase.equals(runner.phase())) {
            if ("FAILED".equals(runner.phase()) || "BLOCKED".equals(runner.phase()) && !"BLOCKED".equals(phase))
                fail("runner entered " + runner.phase() + " instead of " + phase + ": " + runner.lastFailure());
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for phase " + phase + "; phase=" + runner.phase() + ", error="
                        + runner.lastFailure());
            Thread.sleep(50);
        }
    }

    /**
     * One full sync from a master without a backlog, so that the backlog the task gets is created
     * at its own full resync and holds nothing; the runner is closed as soon as the data is on the
     * target. Returns whether the source did not move its offset meanwhile.
     */
    private boolean primeAtRest(WorkerSyncTask task, WorkerRedisConnectionProfilePort profiles, String keyRing,
            RedisCommands<String, String> source, RedisCommands<String, String> target) throws Exception {
        source.flushall();
        target.flushall();
        releaseReplicationBacklog(source);
        source.set("full", "copied");
        long before = masterOffset(source);
        var first = runner(task, false, profiles, keyRing);
        try {
            first.prepare();
            first.leaseAcquired(runtime(task.id(), 1));
            first.prepareFreshTarget();
            first.start();
            await(() -> "copied".equals(target.get("full"))
                    && ("INCR_SYNCING".equals(first.phase()) || "CAUGHT_UP".equals(first.phase())), first);
        } finally {
            first.close();
        }
        return before == masterOffset(source);
    }

    /**
     * A master answers a partial resync with "+CONTINUE <id>\r\n" and then replays its backlog from
     * the requested offset itself, not from the byte after it: the one byte the reader already
     * counted, the final newline of a frame. While nothing is written it is the only byte that
     * follows, and it belongs to no frame. The reader used to count it as consumed when the next
     * read timed out, took the link for half a frame and reconnected; every reconnect was answered
     * the same way, so a resumed task on an idle source PSYNCed once a second for good. After the
     * fix an idle resumed link sees no new connection and still carries the next write.
     */
    @Test
    void anIdleResumedLinkIsNotReconnectedEverySecond() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            WorkerSyncTask task = task(182, "epoch-idle-continue");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                    null, null, "NONE", null);
            String keyRing = "v1:" + Base64.getEncoder().encodeToString(new byte[32]);
            sourceCommands.flushall();
            targetCommands.flushall();
            sourceCommands.set("in-rdb", "copied");
            var first = runner(task, false, profiles, keyRing);
            try {
                first.prepare();
                first.leaseAcquired(runtime(task.id(), 1));
                first.prepareFreshTarget();
                first.start();
                await(() -> "CAUGHT_UP".equals(first.phase()), first);
                // One propagated write behind the RDB: the resume continues from inside the backlog.
                sourceCommands.set("streamed", "copied");
                await(() -> "copied".equals(targetCommands.get("streamed")) && "CAUGHT_UP".equals(first.phase()),
                        first);
                // The resume has to land at the source's current offset, so that nothing follows the
                // re-sent byte: the runner writes nothing to the source (ADR-043), so its offsets
                // are the source's as soon as it has read the last write back.
                await(() -> {
                    long offset = masterOffset(sourceCommands);
                    return first.diagnostics().startsWith("received=" + offset + ", applied=" + offset + ",");
                }, first);
            } finally {
                first.close();
            }

            var recovered = runner(task, true, profiles, keyRing);
            try {
                recovered.prepare();
                recovered.leaseAcquired(runtime(task.id(), 2));
                // Counted behind prepare(), which opens no connection to the source: an idle resumed
                // link needs exactly two, the resume's PSYNC and the offset watermark's one connection
                // (ADR-043), opened on the first read timeout and kept.
                long before = connectionsReceived(sourceCommands);
                recovered.resume();
                Thread.sleep(3500);
                assertEquals(before + 2, connectionsReceived(sourceCommands),
                        "the idle link reconnected or reopened the watermark: " + recovered.lastFailure());
                await(() -> "CAUGHT_UP".equals(recovered.phase()), recovered);
                sourceCommands.set("after", "copied");
                await(() -> "copied".equals(targetCommands.get("after")), recovered);
            } finally {
                recovered.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-043: the worker writes nothing to the source. A caught-up task reports an RPO of zero only
     * from the offset watermark - a fresh {@code INFO replication} reading that the applied offset
     * covers - and keeps reporting it on an idle link, where the reader takes its readings from the
     * read-timeout branch; a reading more than three seconds old proves nothing.
     */
    @Test
    void aCaughtUpTaskReportsRpoZeroFromTheOffsetWatermarkAndWritesNothingToTheSource() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                null, null, "NONE", null);
        WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
        List<WorkerSyncMetricSnapshot> metrics = new CopyOnWriteArrayList<>();
        doAnswer(invocation -> {
            metrics.add(invocation.getArgument(0));
            return null;
        }).when(sync).saveMetric(any());
        List<Long> taskRpo = new CopyOnWriteArrayList<>();
        doAnswer(invocation -> {
            taskRpo.add(invocation.getArgument(1));
            return null;
        }).when(sync).updateTaskRpo(anyLong(), any());
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("base", "copied");
            var runner = runner(task(185, "epoch-offset-watermark"), sync, profiles,
                    "v1:" + Base64.getEncoder().encodeToString(new byte[32]), splitSettings());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(185, 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("base")) && "CAUGHT_UP".equals(runner.phase()),
                        runner);
                WorkerSyncMetricSnapshot caughtUp = awaitMetric(metrics, 0, metric -> metric.rpoSeconds() != null);
                assertEquals(0L, caughtUp.rpoSeconds());
                assertEquals("OFFSET_WATERMARK", caughtUp.rpoMethod());
                assertEquals("HIGH", caughtUp.confidence());
                assertEquals(0L, caughtUp.replicationOffsetGap());

                // The idle link keeps proving it: samples keep coming and none falls back. (Well
                // inside the source's repl-ping-slave-period, so that no propagated PING can
                // move the offset in the window.)
                int samples = metrics.size();
                Thread.sleep(4000);
                assertTrue(metrics.size() >= samples + 3, metrics.toString());
                assertTrue(metrics.subList(samples, metrics.size()).stream()
                        .allMatch(metric -> Long.valueOf(0L).equals(metric.rpoSeconds())
                                && "OFFSET_WATERMARK".equals(metric.rpoMethod())),
                        metrics.toString());
                // The task carries what the samples conclude (ADR-043), not the zero of its catch-up
                // transition for as long as it runs.
                assertEquals(0L, taskRpo.get(taskRpo.size() - 1), taskRpo.toString());

                // Nothing was written to the source, and neither side holds a heartbeat key.
                assertTrue(source.sync().keys("__redis_ops_sync_hb__*").isEmpty());
                assertTrue(target.sync().keys("__redis_ops_sync_hb__*").isEmpty());
                long master = masterOffset(source.sync());
                assertTrue(runner.diagnostics().startsWith("received=" + master + ", applied=" + master + ","),
                        runner.diagnostics());
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /** ADR-087: a detached pause cannot keep reporting the last observed RPO. */
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"SPOOL", "HYBRID", "MEMORY"})
    void aPausedTaskDisconnectsAndClearsRpoBeforeTheSourceMoves(String mode) throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                null, null, "NONE", null);
        WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
        List<WorkerSyncMetricSnapshot> metrics = new CopyOnWriteArrayList<>();
        doAnswer(invocation -> {
            metrics.add(invocation.getArgument(0));
            return null;
        }).when(sync).saveMetric(any());
        List<Long> taskRpo = new CopyOnWriteArrayList<>();
        doAnswer(invocation -> {
            taskRpo.add(invocation.getArgument(1));
            return null;
        }).when(sync).updateTaskRpo(anyLong(), any());
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("base", "copied");
            var runner = runner(withBuffer(task(186, "epoch-paused-rpo"), mode), sync, profiles,
                    "v1:" + Base64.getEncoder().encodeToString(new byte[32]), splitSettings());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(186, 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("base")) && "CAUGHT_UP".equals(runner.phase()),
                        runner);
                awaitMetric(metrics, 0, metric -> metric.rpoSeconds() != null);
                await(() -> !taskRpo.isEmpty() && taskRpo.get(taskRpo.size() - 1) != null, runner);

                runner.pause();
                assertNull(taskRpo.getLast(), "a disconnected reader cannot claim zero RPO");
                long before = runner.spoolBytes();
                source.sync().set("while-paused", "waiting for the resume");
                Thread.sleep(300);
                assertEquals(before, runner.spoolBytes());
                assertTrue(source.sync().info("replication").contains("connected_slaves:0"));
                assertNull(target.sync().get("while-paused"));
                int resumed = taskRpo.size();
                runner.resume();
                await(() -> "waiting for the resume".equals(target.sync().get("while-paused"))
                        && "CAUGHT_UP".equals(runner.phase()), runner);
                await(() -> taskRpo.subList(resumed, taskRpo.size()).contains(0L), runner);
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-040 §3, the revision of 2026-12-08: the resume clears the catch-up flag, so an idle task
     * reports CAUGHT_UP again. Before, nothing made the applier leave its catch-up when the queue was
     * empty at the resume, and the task stayed in the INCR_SYNCING of the resume (the runner itself
     * in PAUSED) until the next command arrived. The PINGs of the source are silenced for the test so
     * that nothing arrives.
     */
    @Test
    void aResumeOfAnIdleTaskReportsCaughtUpAgain() throws Exception {
        RedisClient sourceClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        RedisClient targetClient = RedisClient.create(RedisURI.create("redis://127.0.0.1:6391"));
        WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : 6391)),
                null, null, "NONE", null);
        WorkerSyncTask task = task(204, "epoch-resume-idle");
        SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
        WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var control = source.sync();
            String pingPeriod = control.configGet("repl-ping-replica-period").get("repl-ping-replica-period");
            control.configSet("repl-ping-replica-period", "3600");
            control.flushall();
            target.sync().flushall();
            control.set("plain", "copied");
            var runner = new StandaloneSyncTaskRunner(task, false, profiles, sync, reporter,
                    new SpoolKeyProvider("v1:" + Base64.getEncoder().encodeToString(new byte[32])),
                    new RedisDataEndpointResolver(5000), new ObjectMapper(), dataDirectory, 1024 * 1024,
                    Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100, 4 * 1024 * 1024L,
                    64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1), splitSettings(),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(target.sync().get("plain")) && "CAUGHT_UP".equals(runner.phase()),
                        runner);

                // Nothing is pending and nothing arrives: only the resume itself can move the task back.
                runner.pause();
                assertEquals("PAUSED", runner.phase());
                clearInvocations(reporter);

                runner.resume();
                await(() -> "CAUGHT_UP".equals(runner.phase()), runner);
                // The coordinator moves the task to INCR_SYNCING for the resume; only the runner can move
                // it back.
                verify(reporter).transition(eq(task.id()), eq(SyncContractStatus.CAUGHT_UP), eq(0L), isNull(),
                        isNull(), any());
            } finally {
                runner.close();
                control.configSet("repl-ping-replica-period", pingPeriod);
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /** INFO stats {@code total_connections_received}: every reconnect of the replication link is one. */
    private static long connectionsReceived(RedisCommands<String, String> source) {
        return Long.parseLong(infoField(source.info("stats"), "total_connections_received"));
    }

    /** What the source propagated so far: the number a FULLRESYNC starts at. */
    private static long masterOffset(RedisCommands<String, String> source) {
        return Long.parseLong(infoField(source.info("replication"), "master_repl_offset"));
    }

    /**
     * Frees the replication backlog an earlier test's replica left on the source, so that the next
     * full sync creates its own: a master keeps its backlog for {@code repl-backlog-ttl} seconds
     * after the last replica leaves, and every write is counted into it meanwhile. The TTL is
     * lowered for the wait and restored; freeing also changes the replication id, so a task can
     * never continue at an offset counted before its own full sync.
     */
    private static void releaseReplicationBacklog(RedisCommands<String, String> source) throws Exception {
        String ttl = source.configGet("repl-backlog-ttl").get("repl-backlog-ttl");
        source.configSet("repl-backlog-ttl", "1");
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (!"0".equals(infoField(source.info("replication"), "repl_backlog_active"))) {
                if (System.nanoTime() >= deadline)
                    fail("the source still keeps a replication backlog: a replica is still attached");
                Thread.sleep(100);
            }
        } finally {
            source.configSet("repl-backlog-ttl", ttl);
        }
    }

    private static String infoField(String info, String field) {
        var matcher = java.util.regex.Pattern.compile("^" + field + ":(.+)$", java.util.regex.Pattern.MULTILINE)
                .matcher(info);
        assertTrue(matcher.find(), field + " missing from INFO");
        return matcher.group(1).trim();
    }

    private record Burst(long cursorWrites, long applied) {
        @Override
        public String toString() {
            return cursorWrites + " cursor writes, applied offset " + applied;
        }
    }

    /**
     * Pauses the applier, queues forty INCRs ({@code prefix}:0..39) behind whatever is queued already,
     * resumes, and returns the cursor writes the burst needed - one per batch - with the offset the
     * runner reached once the burst is in.
     */
    private static Burst burst(StandaloneSyncTaskRunner runner, StatefulRedisConnection<String, String> source,
            StatefulRedisConnection<String, String> target, String prefix, long appliedAfter) throws Exception {
        // Hold only the writer gate for this batching test. User PAUSE disconnects PSYNC.
        assertTrue(runner.drain(Duration.ofSeconds(5)));
        for (int i = 0; i < 40; i++)
            source.sync().incr(prefix + ":" + i);
        awaitReceived(runner, source.sync().info("replication"));
        long before = targetSets(target);
        runner.resume();
        long reached = awaitAppliedPast(runner, appliedAfter);
        for (int i = 0; i < 40; i++)
            assertEquals("1", target.sync().get(prefix + ":" + i), prefix + ":" + i + " must be copied once");
        return new Burst(targetSets(target) - before, reached);
    }

    /** Waits until the reader has taken everything the source had replicated when {@code info} was read. */
    private static void awaitReceived(StandaloneSyncTaskRunner runner, String info) throws Exception {
        java.util.regex.Matcher offset = java.util.regex.Pattern.compile("master_repl_offset:(\\d+)").matcher(info);
        assertTrue(offset.find(), info);
        long target = Long.parseLong(offset.group(1));
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        java.util.regex.Pattern progress = java.util.regex.Pattern.compile("received=(\\d+)");
        while (true) {
            java.util.regex.Matcher received = progress.matcher(runner.diagnostics());
            assertTrue(received.find(), runner.diagnostics());
            if (Long.parseLong(received.group(1)) >= target)
                break;
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for the reader; " + runner.diagnostics());
            Thread.sleep(20);
        }
        // received advances just before the command is queued: let the reader finish that put.
        Thread.sleep(200);
    }

    /** The target cursor as the runner leaves it; the test's own session never writes. */
    private static TargetCheckpoint cursorOffset(TargetCommandSession cursor) {
        try {
            return cursor.checkpoint().orElseThrow();
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Waits until the runner's in-memory offset passed {@code after} and equals what it received,
     * and stayed there for two polls: the source has nothing left to send.
     */
    private static long awaitAppliedPast(StandaloneSyncTaskRunner runner, long after) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        long stable = -1;
        while (true) {
            java.util.regex.Matcher matcher = java.util.regex.Pattern.compile("received=(\\d+), applied=(\\d+)")
                    .matcher(runner.diagnostics());
            assertTrue(matcher.find(), runner.diagnostics());
            long applied = Long.parseLong(matcher.group(2));
            long received = Long.parseLong(matcher.group(1));
            if (applied > after && applied == received) {
                if (applied == stable)
                    return applied;
                stable = applied;
                Thread.sleep(300);
                continue;
            }
            stable = -1;
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for the runner to consume the source traffic; " + runner.diagnostics());
            Thread.sleep(50);
        }
    }

    /** SET calls the target counted so far: the cursor write is the only SET a skipped batch can cause. */
    private static long targetSets(StatefulRedisConnection<String, String> target) {
        // INFO commandstats → "cmdstat_set:calls=12,usec=…"
        java.util.regex.Matcher matcher = java.util.regex.Pattern.compile("cmdstat_set:calls=(\\d+)")
                .matcher(target.sync().info("commandstats"));
        assertTrue(matcher.find(), "cmdstat_set missing from INFO commandstats");
        return Long.parseLong(matcher.group(1));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "REDIS_SYNC_ACL_IT", matches = "true")
    void copiesWithAclAuthentication() throws Exception {
        RedisURI sourceUri = RedisURI.builder().withHost("127.0.0.1").withPort(6392)
                .withAuthentication("sync", "sync-secret".toCharArray()).build();
        RedisURI targetUri = RedisURI.builder().withHost("127.0.0.1").withPort(6393)
                .withAuthentication("sync", "sync-secret".toCharArray()).build();
        RedisClient sourceClient = RedisClient.create(sourceUri);
        RedisClient targetClient = RedisClient.create(targetUri);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().flushall();
            target.sync().flushall();
            source.sync().set("acl-key", "full");
            WorkerSyncTask task = task(92, "epoch-acl");
            WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6392 : 6393)),
                    null, "sync", "ACL", "sync-secret".toCharArray());
            byte[] masterKey = new byte[32];
            String keyRing = "v1:" + Base64.getEncoder().encodeToString(masterKey);
            var runner = runner(task, false, profiles, keyRing);
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "full".equals(target.sync().get("acl-key")), runner);
                source.sync().incr("acl-counter");
                await(() -> "1".equals(target.sync().get("acl-counter")), runner);
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /** The first sample from {@code from} on that satisfies the condition; fails when none comes. */
    private static WorkerSyncMetricSnapshot awaitMetric(List<WorkerSyncMetricSnapshot> metrics, int from,
            Predicate<WorkerSyncMetricSnapshot> condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (true) {
            for (int i = from; i < metrics.size(); i++)
                if (condition.test(metrics.get(i)))
                    return metrics.get(i);
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for a metric sample; the last one is "
                        + (metrics.isEmpty() ? "none" : metrics.get(metrics.size() - 1)));
            Thread.sleep(50);
        }
    }

    private static void await(Check check, StandaloneSyncTaskRunner runner) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!check.done()) {
            if ("FAILED".equals(runner.phase()) || "BLOCKED".equals(runner.phase()))
                fail("runner entered " + runner.phase() + ": " + runner.lastFailure());
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for replication; phase=" + runner.phase() + ", error="
                        + runner.lastFailure() + ", " + runner.diagnostics());
            Thread.sleep(50);
        }
    }

    private static WorkerSyncTask withBuffer(WorkerSyncTask t, String mode) {
        return new WorkerSyncTask(t.id(), t.taskNo(), t.relationId(), t.sourceClusterId(), t.targetClusterId(),
                t.purpose(), t.syncMode(), t.status(), t.toolType(), t.sourceDb(), t.targetDb(),
                t.includePatternsJson(),
                t.excludePatternsJson(), t.commandPolicyJson(), t.resetMode(), t.rateLimitOps(),
                t.bandwidthLimitBytesPerSecond(),
                t.spoolLimitBytes(), t.fullApplyConcurrency(), t.fullApplyPipelineSize(),
                t.incrementalApplyPipelineSize(),
                mode, t.desiredAction(), t.writeFenced(), t.writeFenceNote(), t.blockedReason(), t.fullSyncEpoch(),
                t.lastRpoSeconds(), t.lastError(), t.version(), t.createdAt(), t.updatedAt(), t.finishedAt());
    }

    private static WorkerSyncTask task() {
        return task(91, "epoch-it");
    }

    private static WorkerSyncTask task(long id, String epoch) {
        return task(id, epoch, "[\"*\"]", "[]");
    }

    private static WorkerSyncTask task(long id, String epoch, String includes, String excludes) {
        return task(id, epoch, includes, excludes,
                v3() ? "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}" : "{}");
    }

    private static WorkerSyncTask task(long id, String epoch, String includes, String excludes, String policy) {
        return task(id, epoch, includes, excludes, policy, 100);
    }

    /** {@code incrementalApplyPipelineSize} 0 stands for a row that names no size (worker default). */
    private static WorkerSyncTask task(long id, String epoch, String includes, String excludes, String policy,
            int incrementalApplyPipelineSize) {
        return task(id, epoch, includes, excludes, policy, incrementalApplyPipelineSize, 50_000);
    }

    private static WorkerSyncTask task(long id, String epoch, String includes, String excludes, String policy,
            int incrementalApplyPipelineSize, long rateLimitOps) {
        return task(id, epoch, includes, excludes, policy, incrementalApplyPipelineSize, rateLimitOps,
                50 * 1024 * 1024L);
    }

    private static WorkerSyncTask task(long id, String epoch, String includes, String excludes, String policy,
            int incrementalApplyPipelineSize, long rateLimitOps, long spoolLimitBytes) {
        Instant now = Instant.now();
        return new WorkerSyncTask(id, "SYNC-IT-" + id, null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0,
                includes, excludes, policy, "PRESERVE",
                rateLimitOps,
                100_000_000, spoolLimitBytes, 4, 8, incrementalApplyPipelineSize, "SPOOL", "START", true, "integration",
                null, epoch, null, null, 0, now, now, null);
    }

    private static WorkerSyncTask task(long id, String epoch, int incrementalApplyPipelineSize) {
        return task(id, epoch, "[\"*\"]", "[]",
                v3() ? "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}" : "{}", incrementalApplyPipelineSize);
    }

    private StandaloneSyncTaskRunner runner(WorkerSyncTask task, boolean recovery,
            WorkerRedisConnectionProfilePort profiles, String keyRing) {
        return new StandaloneSyncTaskRunner(task, recovery, profiles, mock(WorkerSyncExecutionPort.class),
                mock(SyncRunnerStateReporter.class), new SpoolKeyProvider(keyRing),
                new RedisDataEndpointResolver(5000), new ObjectMapper(),
                dataDirectory, 1024 * 1024, Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100,
                4 * 1024 * 1024L, 64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1),
                splitSettings(), new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
    }

    /** A runner over an owned sync port, to read what the runner reports (ADR-052); recovery or start as given. */
    private StandaloneSyncTaskRunner runner(WorkerSyncTask task, boolean recovery, WorkerSyncExecutionPort sync,
            WorkerRedisConnectionProfilePort profiles, String keyRing) {
        return new StandaloneSyncTaskRunner(task, recovery, profiles, sync,
                mock(SyncRunnerStateReporter.class), new SpoolKeyProvider(keyRing),
                new RedisDataEndpointResolver(5000), new ObjectMapper(),
                dataDirectory, 1024 * 1024, Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100,
                4 * 1024 * 1024L, 64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1),
                splitSettings(), new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
    }

    /** Split-flavoured runner: same wiring as above with an owned sync port and split settings. */
    private StandaloneSyncTaskRunner runner(WorkerSyncTask task, WorkerSyncExecutionPort sync,
            WorkerRedisConnectionProfilePort profiles, String keyRing, SplitKeySettings split) {
        return new StandaloneSyncTaskRunner(task, false, profiles, sync,
                mock(SyncRunnerStateReporter.class), new SpoolKeyProvider(keyRing),
                new RedisDataEndpointResolver(5000), new ObjectMapper(),
                dataDirectory, 1024 * 1024, Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100,
                4 * 1024 * 1024L, 64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1),
                split, new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
    }

    /** Splitting disabled: keeps the legacy single-argument parser path in these tests. */
    private static SplitKeySettings splitSettings() {
        return new SplitKeySettings(0, 64 * 1024, 128, 0, false);
    }

    private static boolean v3() {
        return "v3".equals(System.getenv("SYNC_IT_POLICY_VERSION"));
    }

    private static WorkerSyncRuntime runtime(long taskId, long generation) {
        return new WorkerSyncRuntime(taskId, "runtime-" + generation, "worker", Instant.now().plusSeconds(30),
                generation, "CLAIMED", Instant.now(), 0, null, null, 0,
                null, null, Instant.now(), Instant.now());
    }

    @FunctionalInterface
    private interface Check {
        boolean done();
    }
}
