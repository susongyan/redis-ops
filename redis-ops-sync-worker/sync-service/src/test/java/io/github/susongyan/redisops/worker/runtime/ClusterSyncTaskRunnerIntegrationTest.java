package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncChannelCheckpoint;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.RedisSlot;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.api.StatefulRedisConnection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.invocation.Invocation;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.verify;

/**
 * Disposable instances only: every test FLUSHes its source and target. The Cluster masters come
 * from {@code SYNC_IT_CLUSTER_SOURCE_PORTS} and {@code SYNC_IT_CLUSTER_TARGET_PORTS} (three each,
 * by ascending slot range), the standalone instances of the mixed-topology cases from
 * {@code SYNC_IT_CLUSTER_STANDALONE_SOURCE} and {@code SYNC_IT_CLUSTER_STANDALONE_TARGET}; the
 * defaults are the local dev clusters of the first author. {@code SYNC_IT_POLICY_VERSION=v3}
 * switches the task policy to the multi-key protocol.
 */
@EnabledIfEnvironmentVariable(named = "REDIS_SYNC_CLUSTER_IT", matches = "true")
class ClusterSyncTaskRunnerIntegrationTest {
    private static final List<Integer> SOURCE_PORTS = ports("SYNC_IT_CLUSTER_SOURCE_PORTS", "7101,7102,7103");
    private static final List<Integer> TARGET_PORTS = ports("SYNC_IT_CLUSTER_TARGET_PORTS", "7201,7202,7203");
    private static final int STANDALONE_SOURCE = port("SYNC_IT_CLUSTER_STANDALONE_SOURCE", 7301);
    private static final int STANDALONE_TARGET = port("SYNC_IT_CLUSTER_STANDALONE_TARGET", 7302);

    @TempDir
    Path dataDirectory;

    @Test
    void copiesAllSourceMastersAndRecoversFromClusterCheckpoints() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("{orders}:one", "order-1");
            sourceCommands.hset("{accounts}:profile", "name", "redis-ops");
            sourceCommands.rpush("{events}:queue", "created", "paid");
            sourceCommands.set("{binary}:value", "payload");
            for (int i = 0; i < 300; i++)
                sourceCommands.set("cluster-full:" + i, "value-" + i);

            WorkerSyncTask task = task(193, 1, 2, "epoch-cluster-it");
            WorkerRedisConnectionProfilePort profiles = clusterProfiles();
            String keyRing = keyRing();
            ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing);
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.start();
                await(() -> "order-1".equals(targetCommands.get("{orders}:one"))
                        && "redis-ops".equals(targetCommands.hget("{accounts}:profile", "name"))
                        && List.of("created", "paid").equals(targetCommands.lrange("{events}:queue", 0, -1))
                        && "value-299".equals(targetCommands.get("cluster-full:299")), runner);

                sourceCommands.incr("{orders}:counter");
                sourceCommands.lpush("{events}:queue", "received");
                sourceCommands.set("{accounts}:incremental", "copied");
                await(() -> "1".equals(targetCommands.get("{orders}:counter"))
                        && List.of("received", "created", "paid")
                                .equals(targetCommands.lrange("{events}:queue", 0, -1))
                        && "copied".equals(targetCommands.get("{accounts}:incremental")), runner);

                runner.pause();
                sourceCommands.incr("{orders}:paused");
                if (v3())
                    sourceCommands.eval("redis.call('INCR',KEYS[1]); redis.call('INCR',KEYS[2]); return 1",
                            io.lettuce.core.ScriptOutputType.INTEGER, new String[]{"{orders}:tx-a", "{orders}:tx-b"});
                Thread.sleep(500);
                assertEquals(null, targetCommands.get("{orders}:paused"));
                if (v3())
                    assertEquals(null, targetCommands.get("{orders}:tx-a"));
                runner.resume();
                await(() -> "1".equals(targetCommands.get("{orders}:paused")), runner);
                if (v3())
                    await(() -> "1".equals(targetCommands.get("{orders}:tx-a"))
                            && "1".equals(targetCommands.get("{orders}:tx-b")), runner);
                // Business values may be visible before checkpoint confirmation. This is the
                // confirmed-boundary recovery test; interrupted pending is tested separately.
                runner.pause();
            } finally {
                runner.close();
            }

            ClusterSyncTaskRunner recovered = runner(task, true, profiles, keyRing);
            try {
                recovered.prepare();
                recovered.leaseAcquired(runtime(task.id(), 2));
                recovered.resume();
                Thread.sleep(500);
                assertEquals("1", targetCommands.get("{orders}:counter"),
                        "checkpoint recovery must not replay a committed INCR");
                if (v3()) {
                    assertEquals("1", targetCommands.get("{orders}:tx-a"));
                    assertEquals("1", targetCommands.get("{orders}:tx-b"));
                }
                sourceCommands.incr("{orders}:counter");
                sourceCommands.lpush("{events}:queue", "recovered");
                await(() -> "2".equals(targetCommands.get("{orders}:counter"))
                        && "recovered".equals(targetCommands.lindex("{events}:queue", 0)), recovered);
            } finally {
                recovered.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void convertsStandaloneToClusterAndSplitsSafeMultiKeyWrites() throws Exception {
        flushStandalone(STANDALONE_SOURCE);
        flushMasters(TARGET_PORTS);
        RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:" + STANDALONE_SOURCE);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().mset(Map.of("{north}:one", "n1", "{south}:one", "s1"));
            source.sync().set("{west}:full", "w1");
            WorkerSyncTask task = task(194, 3, 2, "epoch-standalone-cluster");
            WorkerRedisConnectionProfilePort profiles = clusterId -> {
                if (clusterId == 3)
                    return new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.STANDALONE,
                            List.of("127.0.0.1:" + STANDALONE_SOURCE), null, null, "NONE", null);
                return new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.CLUSTER, endpoints(TARGET_PORTS),
                        null, null, "NONE", null);
            };
            ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.start();
                await(() -> "n1".equals(target.sync().get("{north}:one"))
                        && "s1".equals(target.sync().get("{south}:one"))
                        && "w1".equals(target.sync().get("{west}:full")), runner);

                source.sync().mset(Map.of("{north}:two", "n2", "{south}:two", "s2"));
                await(() -> "n2".equals(target.sync().get("{north}:two"))
                        && "s2".equals(target.sync().get("{south}:two")), runner);
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void mergesClusterMasterChannelsIntoStandalone() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushStandalone(STANDALONE_TARGET);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClient targetClient = RedisClient.create("redis://127.0.0.1:" + STANDALONE_TARGET);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().set("{alpha}:full", "a1");
            source.sync().hset("{beta}:hash", "field", "b1");
            source.sync().rpush("{gamma}:list", "g1", "g2");
            WorkerSyncTask task = task(195, 1, 4, "epoch-cluster-standalone");
            WorkerRedisConnectionProfilePort profiles = clusterId -> {
                if (clusterId == 1)
                    return new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.CLUSTER,
                            endpoints(SOURCE_PORTS),
                            null, null, "NONE", null);
                return new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.STANDALONE,
                        List.of("127.0.0.1:" + STANDALONE_TARGET), null, null, "NONE", null);
            };
            ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.start();
                await(() -> "a1".equals(target.sync().get("{alpha}:full"))
                        && "b1".equals(target.sync().hget("{beta}:hash", "field"))
                        && List.of("g1", "g2").equals(target.sync().lrange("{gamma}:list", 0, -1)), runner);

                source.sync().incr("{alpha}:counter");
                source.sync().hset("{beta}:hash", "next", "b2");
                await(() -> "1".equals(target.sync().get("{alpha}:counter"))
                        && "b2".equals(target.sync().hget("{beta}:hash", "next")), runner);
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void splitsOversizeKeysThroughSlotSafeTempKeys() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("small:str", "ok");
            sourceCommands.set("big:str", "x".repeat(8192));
            // One key per temp-naming case (§6.1): hash-tagged, untagged, untagged with '}'.
            String member = "m".repeat(100);
            for (int i = 0; i < 60; i++)
                sourceCommands.rpush("{bigtag}:list", member + ":" + i);
            sourceCommands.expire("{bigtag}:list", 600);
            for (int i = 0; i < 30; i++)
                sourceCommands.hset("big:plain:hash", "field:" + i, "v".repeat(200));
            for (int i = 0; i < 60; i++)
                sourceCommands.rpush("weird}big:list", member + ":" + i);
            // Incompressible value over the hard cap: skipped with an alert, never applied.
            var random = new java.util.Random(42);
            var huge = new StringBuilder(200_000);
            String alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
            for (int i = 0; i < 200_000; i++)
                huge.append(alphabet.charAt(random.nextInt(alphabet.length())));
            sourceCommands.set("huge:str", huge.toString());

            var task = task(197, 1, 2, "epoch-cluster-split", "{\"allowSafeSplit\":true}");
            WorkerRedisConnectionProfilePort profiles = clusterProfiles();
            String keyRing = keyRing();
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            // 4KB restore threshold, 8-command batches, 64KB hard cap.
            var split = new SplitKeySettings(4096, 4096, 8, 65536, false);
            ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing, sync, split);
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.start();

                await(() -> "ok".equals(targetCommands.get("small:str"))
                        && sourceCommands.get("big:str").equals(targetCommands.get("big:str"))
                        && sourceCommands.lrange("{bigtag}:list", 0, -1)
                                .equals(targetCommands.lrange("{bigtag}:list", 0, -1))
                        && sourceCommands.hgetall("big:plain:hash")
                                .equals(targetCommands.hgetall("big:plain:hash"))
                        && sourceCommands.lrange("weird}big:list", 0, -1)
                                .equals(targetCommands.lrange("weird}big:list", 0, -1)),
                        runner);
                assertTrue(targetCommands.pttl("{bigtag}:list") > 0, "TTL must survive the RENAME finalize");
                assertNull(targetCommands.get("huge:str"), "over-hard-cap key must be skipped");
                for (int port : TARGET_PORTS)
                    assertTrue(nodeKeys(port, "*ropstmppart*").isEmpty(),
                            "no split temp key residue on 127.0.0.1:" + port);
                verify(sync).appendTaskEvent(eq(task.id()), eq("sync:split"),
                        contains("SPLIT_KEY_SKIPPED"));

                // Splitting hands control back cleanly: incremental replication keeps working.
                sourceCommands.incr("{bigtag}:counter");
                await(() -> "1".equals(targetCommands.get("{bigtag}:counter")), runner);
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-040 §3 on a Cluster target: a channel whose batch is entirely skipped (keys outside the
     * include patterns) advances in memory only, and a drain writes the deferred anchor cursor —
     * once — before it returns. The channel's own heartbeat key sits on its anchor slot and is a
     * carrying batch once a second, so the test works in the second right after one of them; the
     * five-second idle flush is covered by the standalone runner, whose heartbeat is skipped.
     */
    @Test
    @EnabledIfEnvironmentVariable(named = "SYNC_IT_POLICY_VERSION", matches = "v3")
    void fullySkippedBatchesDeferTheChannelCursorUntilDrain() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("kept:{defer}:full", "copied");
            WorkerSyncTask task = task(196, 1, 2, "epoch-cluster-defer",
                    "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}", "[\"kept:*\"]");
            WorkerRedisConnectionProfilePort profiles = clusterProfiles();
            var resolver = new RedisDataEndpointResolver(5000);
            int slot = RedisSlot.of("kept:{defer}:full");
            var sourceRange = resolver.resolveClusterMasters(profiles.get(1)).stream()
                    .filter(range -> range.slotStart() <= slot && slot <= range.slotEnd()).findFirst()
                    .orElseThrow();
            int anchorSlot = sourceRange.slotStart();
            String channel = "master-" + (sourceRange.endpoint().host() + "-" + sourceRange.endpoint().port())
                    .replaceAll("[^A-Za-z0-9._-]", "_");
            RedisEndpoint anchorNode = resolver.resolveClusterMasters(profiles.get(2)).stream()
                    .filter(range -> range.slotStart() <= anchorSlot && anchorSlot <= range.slotEnd())
                    .map(RedisDataEndpointResolver.ClusterMaster::endpoint).findFirst().orElseThrow();
            RedisClient sourceNodeClient = RedisClient
                    .create("redis://" + sourceRange.endpoint().host() + ":" + sourceRange.endpoint().port());
            RedisClient anchorNodeClient = RedisClient.create("redis://" + anchorNode.host() + ":" + anchorNode.port());
            try (var sourceNode = sourceNodeClient.connect(); var anchor = anchorNodeClient.connect()) {
                ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing());
                try {
                    runner.prepare();
                    runner.leaseAcquired(runtime(task.id(), 1));
                    runner.start();
                    await(() -> "copied".equals(targetCommands.get("kept:{defer}:full")), runner);
                    sourceCommands.set("kept:{defer}:incremental", "copied");
                    await(() -> "copied".equals(targetCommands.get("kept:{defer}:incremental")), runner);
                    long before = channelCursor(anchor, task.id(), channel, anchorSlot).appliedOffset();
                    assertTrue(before > 0, "the carrying batch must have written the cursor");

                    // The next heartbeat batch writes the cursor again; right after it the channel
                    // sees nothing but this test's traffic for a second.
                    long heartbeat = before;
                    await(() -> channelCursor(anchor, task.id(), channel, anchorSlot).appliedOffset() > heartbeat,
                            runner);
                    long carried = channelCursor(anchor, task.id(), channel, anchorSlot).appliedOffset();
                    long writes = sets(anchor);

                    // Fifty skipped keys: no cursor write while they are consumed.
                    for (int i = 0; i < 50; i++)
                        sourceCommands.set("skipped:{defer}:" + i, "must-not-copy");
                    long sourceOffset = masterOffset(sourceNode);
                    Thread.sleep(300);
                    assertEquals(carried, channelCursor(anchor, task.id(), channel, anchorSlot).appliedOffset(),
                            "a fully skipped batch must not write the cursor");
                    assertEquals(writes, sets(anchor), "no SET on the anchor node for a skipped batch");
                    assertNull(targetCommands.get("skipped:{defer}:49"));

                    // A drain writes what they deferred — once — before it returns.
                    assertTrue(runner.drain(Duration.ofSeconds(10)));
                    assertTrue(channelCursor(anchor, task.id(), channel, anchorSlot).appliedOffset() >= sourceOffset,
                            "a drain must write the deferred cursor");
                    assertEquals(writes + 1, sets(anchor), "the drain's single cursor write");
                } finally {
                    runner.close();
                }
            } finally {
                sourceNodeClient.shutdown();
                anchorNodeClient.shutdown();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-040 §3 on a cluster channel: the task row's batch size (5) bounds the commands in one pipeline
     * round and with it one cursor write; a row pushed through updateLimits that names no size returns the
     * channel to the worker default (100) from the next batch on. Forty INCRs on one hash tag - one source
     * master, one channel - queued while the channels are paused are at least eight batches of five and
     * then one batch of forty. Every batch with target commands starts with the anchor read-check, so
     * WATCH calls on the anchor node count batches; the channel's own heartbeat is a carrying batch once
     * a second, so each count allows for a heartbeat or two.
     */
    @Test
    void channelBatchesFollowTheTaskRowIncrementalBatchSize() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("{batch}:full", "copied");
            String policy = v3() ? "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}" : "{}";
            WorkerSyncTask task = task(197, 1, 2, "epoch-cluster-batch", policy, "[\"*\"]", 5);
            WorkerRedisConnectionProfilePort profiles = clusterProfiles();
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            var resolver = new RedisDataEndpointResolver(5000);
            var sourceRange = resolver.resolveClusterMasters(profiles.get(1)).stream()
                    .filter(range -> range.slotStart() <= RedisSlot.of("{batch}:full")
                            && RedisSlot.of("{batch}:full") <= range.slotEnd())
                    .findFirst().orElseThrow();
            int anchorSlot = sourceRange.slotStart();
            String channel = "master-" + (sourceRange.endpoint().host() + "-" + sourceRange.endpoint().port())
                    .replaceAll("[^A-Za-z0-9._-]", "_");
            RedisEndpoint anchorNode = resolver.resolveClusterMasters(profiles.get(2)).stream()
                    .filter(range -> range.slotStart() <= anchorSlot && anchorSlot <= range.slotEnd())
                    .map(RedisDataEndpointResolver.ClusterMaster::endpoint).findFirst().orElseThrow();
            RedisClient sourceNodeClient = RedisClient
                    .create("redis://" + sourceRange.endpoint().host() + ":" + sourceRange.endpoint().port());
            RedisClient anchorNodeClient = RedisClient.create("redis://" + anchorNode.host() + ":" + anchorNode.port());
            try (var sourceNode = sourceNodeClient.connect(); var anchor = anchorNodeClient.connect()) {
                ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing(), sync,
                        new SplitKeySettings(0, 64 * 1024, 128, 0, false));
                try {
                    runner.prepare();
                    runner.leaseAcquired(runtime(task.id(), 1));
                    runner.start();
                    await(() -> "copied".equals(targetCommands.get("{batch}:full")), runner);

                    long five = queuedBatches(runner, sync, sourceCommands, targetCommands, sourceNode, anchor,
                            channel, "five");
                    assertTrue(five >= 8 && five <= 10, "batches of five: " + five);
                    // The platform's limits update reaches the runner as a new task row without a size.
                    runner.updateLimits(task(197, 1, 2, "epoch-cluster-batch", policy, "[\"*\"]", 0));
                    long workerDefault = queuedBatches(runner, sync, sourceCommands, targetCommands, sourceNode,
                            anchor, channel, "default");
                    assertTrue(workerDefault >= 1 && workerDefault <= 3, "one batch of forty: " + workerDefault);
                } finally {
                    runner.close();
                }
            } finally {
                sourceNodeClient.shutdown();
                anchorNodeClient.shutdown();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * Pauses the channels, queues forty INCRs on the hash tag's source master, waits until that channel
     * has received them, resumes and returns the WATCH calls the anchor node counted in between: the
     * read-check of every batch the applier needed for the burst.
     */
    private static long queuedBatches(ClusterSyncTaskRunner runner, WorkerSyncExecutionPort sync,
            io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands<String, String> sourceCommands,
            io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands<String, String> targetCommands,
            StatefulRedisConnection<String, String> sourceNode, StatefulRedisConnection<String, String> anchor,
            String channel, String prefix) throws Exception {
        runner.pause();
        for (int i = 0; i < 40; i++)
            sourceCommands.incr("{batch}:" + prefix + ":" + i);
        awaitChannelReceived(sync, channel, masterOffset(sourceNode));
        long before = watches(anchor);
        runner.resume();
        await(() -> {
            for (int i = 0; i < 40; i++)
                if (!"1".equals(targetCommands.get("{batch}:" + prefix + ":" + i)))
                    return false;
            return true;
        }, runner);
        return watches(anchor) - before;
    }

    /** Waits until the channel reported having received everything its master had replicated at {@code offset}. */
    private static void awaitChannelReceived(WorkerSyncExecutionPort sync, String channel, long offset)
            throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (channelReceived(sync, channel) < offset) {
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for channel " + channel + " to receive offset " + offset);
            Thread.sleep(50);
        }
        // The report is throttled to once a second and precedes the queue put by a hair: let it settle.
        Thread.sleep(200);
    }

    private static long channelReceived(WorkerSyncExecutionPort sync, String channel) {
        return mockingDetails(sync).getInvocations().stream()
                .filter(invocation -> invocation.getMethod().getName().equals("upsertChannel"))
                .map(Invocation::getArguments)
                .map(args -> (WorkerSyncChannelCheckpoint) args[0])
                .filter(checkpoint -> checkpoint.channelId().equals(channel))
                .mapToLong(WorkerSyncChannelCheckpoint::receivedOffset).max().orElse(-1);
    }

    /** WATCH calls the node counted so far: the anchor read-check opens every batch with target commands. */
    private static long watches(StatefulRedisConnection<String, String> node) {
        var matcher = java.util.regex.Pattern.compile("cmdstat_watch:calls=(\\d+)")
                .matcher(node.sync().info("commandstats"));
        assertTrue(matcher.find(), "cmdstat_watch missing from INFO commandstats");
        return Long.parseLong(matcher.group(1));
    }

    /**
     * The channel's cursor as the runner leaves it, read directly from the target master owning its
     * anchor slot; the test's own connection never writes.
     */
    private static TargetCheckpoint channelCursor(StatefulRedisConnection<String, String> node, long taskId,
            String channel, int anchorSlot) {
        String key = new String(ClusterSlotKeyspace.cursor(taskId, channel, anchorSlot),
                java.nio.charset.StandardCharsets.US_ASCII);
        String value = node.sync().get(key);
        assertNotNull(value, "channel cursor missing on the anchor node");
        return TargetCheckpoint.decode(value.getBytes(java.nio.charset.StandardCharsets.US_ASCII));
    }

    /** The source master's replication offset: what the channel has to consume to be current. */
    private static long masterOffset(StatefulRedisConnection<String, String> master) {
        var matcher = java.util.regex.Pattern.compile("master_repl_offset:(\\d+)")
                .matcher(master.sync().info("replication"));
        assertTrue(matcher.find(), "master_repl_offset missing from INFO replication");
        return Long.parseLong(matcher.group(1));
    }

    /** SET calls the node counted so far; a cursor write is a SET on the anchor node. */
    private static long sets(StatefulRedisConnection<String, String> node) {
        var matcher = java.util.regex.Pattern.compile("cmdstat_set:calls=(\\d+)")
                .matcher(node.sync().info("commandstats"));
        assertTrue(matcher.find(), "cmdstat_set missing from INFO commandstats");
        return Long.parseLong(matcher.group(1));
    }

    private ClusterSyncTaskRunner runner(WorkerSyncTask task, boolean recovery,
            WorkerRedisConnectionProfilePort profiles, String keyRing) {
        return runner(task, recovery, profiles, keyRing, mock(WorkerSyncExecutionPort.class),
                new SplitKeySettings(0, 64 * 1024, 128, 0, false));
    }

    private ClusterSyncTaskRunner runner(WorkerSyncTask task, boolean recovery,
            WorkerRedisConnectionProfilePort profiles, String keyRing, WorkerSyncExecutionPort sync,
            SplitKeySettings split) {
        return new ClusterSyncTaskRunner(task, recovery, profiles, sync,
                mock(SyncRunnerStateReporter.class), new SpoolKeyProvider(keyRing),
                new RedisDataEndpointResolver(5000), new ObjectMapper(),
                dataDirectory, 1024 * 1024, Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100,
                4 * 1024 * 1024L, 64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofMillis(200),
                split, new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
    }

    private static WorkerRedisConnectionProfilePort clusterProfiles() {
        return clusterId -> new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.CLUSTER,
                endpoints(clusterId == 1 ? SOURCE_PORTS : TARGET_PORTS), null, null, "NONE", null);
    }

    private static WorkerSyncTask task(long id, long sourceClusterId, long targetClusterId, String epoch) {
        return task(id, sourceClusterId, targetClusterId, epoch,
                v3() ? "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}" : "{}");
    }

    private static WorkerSyncTask task(long id, long sourceClusterId, long targetClusterId, String epoch,
            String policy) {
        return task(id, sourceClusterId, targetClusterId, epoch, policy, "[\"*\"]");
    }

    private static WorkerSyncTask task(long id, long sourceClusterId, long targetClusterId, String epoch,
            String policy, String includes) {
        return task(id, sourceClusterId, targetClusterId, epoch, policy, includes, 100);
    }

    /** {@code incrementalApplyPipelineSize} 0 stands for a row that names no size (worker default). */
    private static WorkerSyncTask task(long id, long sourceClusterId, long targetClusterId, String epoch,
            String policy, String includes, int incrementalApplyPipelineSize) {
        Instant now = Instant.now();
        return new WorkerSyncTask(id, "SYNC-CLUSTER-IT-" + id, null, sourceClusterId, targetClusterId,
                "MIGRATION", "FULL_AND_INCREMENTAL", SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0,
                includes, "[]", policy, "FLUSH",
                50_000,
                100_000_000, 64 * 1024 * 1024, 4, 8, incrementalApplyPipelineSize, "START", true,
                "cluster integration", null, epoch, null, null, 0, now, now, null);
    }

    private static WorkerSyncRuntime runtime(long taskId, long generation) {
        return new WorkerSyncRuntime(taskId, "runtime-" + generation, "worker", Instant.now().plusSeconds(30),
                generation, "CLAIMED", Instant.now(), 0, null, null, 0,
                null, null, Instant.now(), Instant.now());
    }

    private static boolean v3() {
        return "v3".equals(System.getenv("SYNC_IT_POLICY_VERSION"));
    }

    private static RedisClusterClient clusterClient(List<Integer> ports) {
        return RedisClusterClient.create(ports.stream()
                .map(port -> RedisURI.create("redis://127.0.0.1:" + port)).toList());
    }

    private static List<Integer> ports(String variable, String defaults) {
        return Arrays.stream(System.getenv().getOrDefault(variable, defaults).split(","))
                .map(String::trim).map(Integer::parseInt).toList();
    }

    private static int port(String variable, int defaults) {
        return Integer.parseInt(System.getenv().getOrDefault(variable, Integer.toString(defaults)).trim());
    }

    private static List<String> endpoints(List<Integer> ports) {
        return ports.stream().map(port -> "127.0.0.1:" + port).toList();
    }

    private static void flushMasters(List<Integer> ports) {
        for (int port : ports) {
            RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
            try (var connection = client.connect()) {
                connection.sync().flushall();
            } finally {
                client.shutdown();
            }
        }
    }

    private static void flushStandalone(int port) {
        RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
        try (var connection = client.connect()) {
            connection.sync().flushall();
        } finally {
            client.shutdown();
        }
    }

    /** KEYS on one specific node — the cluster client cannot target a single master. */
    private static List<String> nodeKeys(int port, String pattern) {
        RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
        try (var connection = client.connect()) {
            return connection.sync().keys(pattern);
        } finally {
            client.shutdown();
        }
    }

    private static String keyRing() {
        byte[] key = new byte[32];
        Arrays.fill(key, (byte) 17);
        return "v1:" + Base64.getEncoder().encodeToString(key);
    }

    private static void await(Check check, ClusterSyncTaskRunner runner) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!check.done()) {
            if ("FAILED".equals(runner.phase()) || "BLOCKED".equals(runner.phase()))
                fail("Cluster runner entered " + runner.phase() + ": " + runner.lastFailure());
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for Cluster replication; phase=" + runner.phase()
                        + ", spoolBytes=" + runner.spoolBytes());
            Thread.sleep(50);
        }
    }

    @FunctionalInterface
    private interface Check {
        boolean done();
    }
}
