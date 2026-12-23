package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.RedisErrorException;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * ADR-040 §2, fence publication against a real standalone target that refuses it: the target sits
 * behind {@link TargetRejectingProxy}, which answers a chosen number of {@code EVAL} commands with
 * a canned error. A refusal of the transient class is waited out on fresh sessions and the resume
 * continues from the cursor; through the whole budget it blocks the task and keeps its keys; a
 * permanent one fails the task as before. Disposable instances only (source 6390, target 6391).
 */
@EnabledIfEnvironmentVariable(named = "REDIS_SYNC_IT", matches = "true")
class FencePublicationRedisTest {
    private static final String CLUSTER_DOWN = "-CLUSTERDOWN The cluster is down\r\n";
    private static final long TASK_ID = 180;

    @TempDir
    Path dataDirectory;

    /**
     * Two refusals cost the two waits (1 s, 2 s), two {@code TARGET_FENCE_REFUSED} events and
     * nothing else: no status transition, no purge, and the committed INCR is not replayed.
     */
    @Test
    void transientRefusalIsWaitedOutAndTheResumeContinuesFromTheCursor() throws Exception {
        try (TargetRejectingProxy proxy = new TargetRejectingProxy(6391)) {
            RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:6390");
            RedisClient targetClient = RedisClient.create("redis://127.0.0.1:6391");
            try (var source = sourceClient.connect(); var target = targetClient.connect()) {
                WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
                SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
                source.sync().flushall();
                target.sync().flushall();
                source.sync().set("base", "copied");
                WorkerSyncTask task = task();
                var first = runner(task, false, proxy.port(), sync, reporter);
                try {
                    first.prepare();
                    first.leaseAcquired(runtime(1));
                    first.prepareFreshTarget();
                    first.start();
                    await(() -> "copied".equals(target.sync().get("base")) && settled(first), first);
                    source.sync().incr("counter");
                    await(() -> "1".equals(target.sync().get("counter")), first);
                    first.pause();
                } finally {
                    first.close();
                }

                proxy.rejectNextCommits(2, CLUSTER_DOWN);
                var recovered = runner(task, true, proxy.port(), sync, reporter);
                try {
                    recovered.prepare();
                    long started = System.nanoTime();
                    // A recovery runner publishes the fence when the lease is granted.
                    recovered.leaseAcquired(runtime(2));
                    Duration elapsed = Duration.ofNanos(System.nanoTime() - started);
                    assertTrue(elapsed.compareTo(Duration.ofMillis(2_500)) >= 0, "two waits of 1 s and 2 s: "
                            + elapsed);
                    assertTrue(elapsed.compareTo(Duration.ofSeconds(10)) < 0, "no more than the two waits: "
                            + elapsed);
                    assertEquals(2, proxy.rejectedCommits());
                    assertEquals("TAKEOVER_CLAIMED", recovered.phase());
                    verify(sync).appendTaskEvent(eq(TASK_ID), eq("sync:worker"),
                            contains("TARGET_FENCE_REFUSED attempt=1 error=CLUSTERDOWN"));
                    verify(sync).appendTaskEvent(eq(TASK_ID), eq("sync:worker"),
                            contains("TARGET_FENCE_REFUSED attempt=2 error=CLUSTERDOWN"));
                    verify(sync, never()).appendTaskEvent(eq(TASK_ID), anyString(),
                            contains("TARGET_FENCE_REFUSED attempt=3"));
                    verify(reporter, never()).transition(eq(TASK_ID), eq(SyncContractStatus.BLOCKED), any(),
                            any(), any(), any());
                    verify(reporter, never()).transition(eq(TASK_ID), eq(SyncContractStatus.FAILED), any(),
                            any(), any(), any());
                    verify(reporter, never()).purgeTargetIfTerminal(anyLong());

                    recovered.resume();
                    Thread.sleep(500);
                    assertEquals("1", target.sync().get("counter"),
                            "the cursor was committed before the takeover: no replay of a committed INCR");
                    source.sync().incr("counter");
                    await(() -> "2".equals(target.sync().get("counter")), recovered);
                    assertEquals("2", fenceGeneration(target));
                } finally {
                    recovered.close();
                }
            } finally {
                sourceClient.shutdown();
                targetClient.shutdown();
            }
        }
    }

    /**
     * Five attempts over the four waits (about 15 s), then BLOCKED with {@code
     * BLOCKED_TARGET_UNREACHABLE}: four events, the keys still on the target, the published fence
     * untouched, and no FAILED transition or purge — which is what the raw error reply used to
     * cost. With the target answering again, the next resume publishes and continues from the
     * cursor.
     */
    @Test
    void refusalThroughTheWholeBudgetBlocksAndKeepsTheReservedKeys() throws Exception {
        try (TargetRejectingProxy proxy = new TargetRejectingProxy(6391)) {
            RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:6390");
            RedisClient targetClient = RedisClient.create("redis://127.0.0.1:6391");
            try (var source = sourceClient.connect(); var target = targetClient.connect()) {
                WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
                SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
                source.sync().flushall();
                target.sync().flushall();
                source.sync().set("base", "copied");
                WorkerSyncTask task = task();
                var first = runner(task, false, proxy.port(), sync, reporter);
                try {
                    first.prepare();
                    first.leaseAcquired(runtime(1));
                    first.prepareFreshTarget();
                    first.start();
                    await(() -> "copied".equals(target.sync().get("base")) && settled(first), first);
                    source.sync().incr("counter");
                    await(() -> "1".equals(target.sync().get("counter")), first);
                    first.pause();
                } finally {
                    first.close();
                }

                proxy.rejectEveryCommit(CLUSTER_DOWN);
                var recovered = runner(task, true, proxy.port(), sync, reporter);
                try {
                    recovered.prepare();
                    long started = System.nanoTime();
                    SyncBlockedException blocked = assertThrows(SyncBlockedException.class,
                            () -> recovered.leaseAcquired(runtime(2)));
                    Duration elapsed = Duration.ofNanos(System.nanoTime() - started);
                    assertEquals("BLOCKED_TARGET_UNREACHABLE", blocked.reason());
                    assertTrue(elapsed.compareTo(Duration.ofMillis(14_500)) >= 0,
                            "waits of 1, 2, 4 and 8 s: " + elapsed);
                    assertEquals("BLOCKED", recovered.phase());
                    assertEquals(FencePublicationRetry.MAX_REFUSED_RETRIES + 1, proxy.rejectedCommits());
                    for (int attempt = 1; attempt <= FencePublicationRetry.MAX_REFUSED_RETRIES; attempt++)
                        verify(sync).appendTaskEvent(eq(TASK_ID), eq("sync:worker"),
                                contains("TARGET_FENCE_REFUSED attempt=" + attempt + " error=CLUSTERDOWN"));
                    verify(sync, never()).appendTaskEvent(eq(TASK_ID), anyString(), contains("attempt=5"));
                    verify(reporter).transition(eq(TASK_ID), eq(SyncContractStatus.BLOCKED), isNull(),
                            eq("BLOCKED_TARGET_UNREACHABLE"), anyString(), anyString());
                    verify(reporter, never()).transition(eq(TASK_ID), eq(SyncContractStatus.FAILED), any(),
                            any(), any(), any());
                    verify(reporter, never()).purgeTargetIfTerminal(anyLong());
                    assertNotNull(target.sync().get("__redis_ops_sync_fence__:{" + TASK_ID + "}:standalone"));
                    assertNotNull(target.sync().get("__redis_ops_sync_ckpt__:{" + TASK_ID + "}:standalone"));
                    assertEquals("1", fenceGeneration(target), "a refused publication writes nothing");
                } finally {
                    recovered.close();
                }

                proxy.stopRejecting();
                var resumed = runner(task, true, proxy.port(), sync, reporter);
                try {
                    resumed.prepare();
                    resumed.leaseAcquired(runtime(2));
                    resumed.resume();
                    Thread.sleep(500);
                    assertEquals("1", target.sync().get("counter"), "resume replays from the cursor");
                    source.sync().incr("counter");
                    await(() -> "2".equals(target.sync().get("counter")), resumed);
                    assertEquals("2", fenceGeneration(target));
                    assertEquals(FencePublicationRetry.MAX_REFUSED_RETRIES + 1, proxy.rejectedCommits());
                } finally {
                    resumed.close();
                }
            } finally {
                sourceClient.shutdown();
                targetClient.shutdown();
            }
        }
    }

    /** A permanent refusal has nothing to wait for: one attempt, FAILED, the purge reported. */
    @Test
    void permanentRefusalFailsTheTaskWithoutRetrying() throws Exception {
        try (TargetRejectingProxy proxy = new TargetRejectingProxy(6391)) {
            RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:6390");
            RedisClient targetClient = RedisClient.create("redis://127.0.0.1:6391");
            try (var source = sourceClient.connect(); var target = targetClient.connect()) {
                WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
                SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
                source.sync().flushall();
                target.sync().flushall();
                source.sync().set("base", "copied");
                WorkerSyncTask task = task();
                var first = runner(task, false, proxy.port(), sync, reporter);
                try {
                    first.prepare();
                    first.leaseAcquired(runtime(1));
                    first.prepareFreshTarget();
                    first.start();
                    await(() -> "copied".equals(target.sync().get("base")) && settled(first), first);
                    first.pause();
                } finally {
                    first.close();
                }

                proxy.rejectEveryCommit("-ERR fence rejected by the test proxy\r\n");
                var recovered = runner(task, true, proxy.port(), sync, reporter);
                try {
                    recovered.prepare();
                    RedisErrorException refused = assertThrows(RedisErrorException.class,
                            () -> recovered.leaseAcquired(runtime(2)));
                    assertTrue(refused.errorText().startsWith("ERR"), refused.errorText());
                    assertEquals(1, proxy.rejectedCommits());
                    assertEquals("FAILED", recovered.phase());
                    verify(sync, never()).appendTaskEvent(eq(TASK_ID), anyString(),
                            contains("TARGET_FENCE_REFUSED"));
                    verify(reporter).transition(eq(TASK_ID), eq(SyncContractStatus.FAILED), isNull(), isNull(),
                            contains("fence rejected by the test proxy"), anyString());
                    verify(reporter).purgeTargetIfTerminal(TASK_ID);
                } finally {
                    recovered.close();
                }
            } finally {
                sourceClient.shutdown();
                targetClient.shutdown();
            }
        }
    }

    private static WorkerSyncTask task() {
        Instant now = Instant.now();
        return new WorkerSyncTask(TASK_ID, "SYNC-IT-FENCE-" + TASK_ID, null, 1, 2, "MIGRATION",
                "FULL_AND_INCREMENTAL", SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]",
                "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}", "PRESERVE", 50_000, 100_000_000,
                50 * 1024 * 1024, 4, 8, 100, "SPOOL", "START", true, "fence publication integration", null,
                "epoch-fence-" + TASK_ID, null, null, 0, now, now, null);
    }

    private static WorkerSyncRuntime runtime(long generation) {
        return new WorkerSyncRuntime(TASK_ID, "runtime-" + generation, "worker", Instant.now().plusSeconds(30),
                generation, "CLAIMED", Instant.now(), 0, null, null, 0, null, null, Instant.now(), Instant.now());
    }

    private StandaloneSyncTaskRunner runner(WorkerSyncTask task, boolean recovery, int targetPort,
            WorkerSyncExecutionPort sync, SyncRunnerStateReporter reporter) {
        WorkerRedisConnectionProfilePort profiles = clusterId -> new WorkerRedisConnectionProfile(clusterId,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (clusterId == 1 ? 6390 : targetPort)),
                null, null, "NONE", null);
        return new StandaloneSyncTaskRunner(task, recovery, profiles, sync, reporter,
                new SpoolKeyProvider(keyRing()), new RedisDataEndpointResolver(5000), new ObjectMapper(),
                dataDirectory, 1024 * 1024, Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100,
                4 * 1024 * 1024L, 64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofSeconds(1),
                new SplitKeySettings(0, 64 * 1024, 128, 0, false),
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
    }

    private static String keyRing() {
        byte[] key = new byte[32];
        java.util.Arrays.fill(key, (byte) 17);
        return "v1:" + java.util.Base64.getEncoder().encodeToString(key);
    }

    /** {@code v1|epoch|generation|runtime|worker|publishedAt}: the third field. */
    private static String fenceGeneration(StatefulRedisConnection<String, String> target) {
        String fence = target.sync().get("__redis_ops_sync_fence__:{" + TASK_ID + "}:standalone");
        assertNotNull(fence);
        return fence.split("\\|")[2];
    }

    /** In incremental replication with nothing left to consume: the full sync is over and the cursor is current. */
    private static boolean settled(StandaloneSyncTaskRunner runner) {
        return "INCR_SYNCING".equals(runner.phase()) || "CAUGHT_UP".equals(runner.phase());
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

    @FunctionalInterface
    private interface Check {
        boolean done();
    }
}
