package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncMetricSnapshot;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.verify;

/**
 * A Cluster runner channel whose source session fails must end as BLOCKED or FAILED. Before the fix
 * an unchecked failure raised while reconnecting escaped readLoop into the reader Future: the
 * applier kept polling an empty queue and the task sat in INCR_SYNCING while the lease renewed
 * (production task 2, 2026-12-02). The offset watermark of ADR-043 is the opposite case: a source
 * that refuses or drops its {@code INFO replication} costs the RPO reading and nothing else, and the
 * worker writes nothing to the source at all - the proxy counts every command that is neither part
 * of the replication handshake nor a read.
 *
 * Disposable instances only: the fixture FLUSHes the standalone source and the target masters,
 * taken from {@code SYNC_IT_CLUSTER_STANDALONE_SOURCE} and {@code SYNC_IT_CLUSTER_TARGET_PORTS}
 * (three masters by ascending slot range); the defaults are the local dev instances of the first
 * author.
 */
@EnabledIfEnvironmentVariable(named = "REDIS_SYNC_CLUSTER_IT", matches = "true")
class ClusterSourceFailureIntegrationTest {
    private static final int SOURCE_PORT = Integer.parseInt(
            System.getenv().getOrDefault("SYNC_IT_CLUSTER_STANDALONE_SOURCE", "7301").trim());
    private static final List<Integer> TARGET_PORTS = Arrays.stream(
            System.getenv().getOrDefault("SYNC_IT_CLUSTER_TARGET_PORTS", "7201,7202,7203").split(","))
            .map(String::trim).map(Integer::parseInt).toList();

    private final SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);

    @TempDir
    Path dataDirectory;

    @Test
    void reconnectAnsweredWithFullResyncBlocksTheTask() throws Exception {
        try (var fixture = new Fixture(211)) {
            fixture.startAndCatchUp();
            fixture.proxy.forceFullResyncOnReconnect();

            awaitPhase(fixture.runner, "BLOCKED");
            assertTrue(fixture.runner.lastFailure().contains("backlog cannot continue"),
                    fixture.runner.lastFailure());
            verify(reporter).transition(eq(fixture.taskId), eq(SyncContractStatus.BLOCKED), any(),
                    eq("BLOCKED_REQUIRES_FULL_RESYNC"), any(), any());
            // The FULLRESYNC reply already consumed the RDB header: a channel that gives up here
            // must drop the session instead of leaving the master streaming an RDB nobody reads.
            await(() -> fixture.proxy.openReplicationConnections() == 0, "the abandoned session to be closed");
            // The runner stays managed while BLOCKED: its own sessions and worker threads must not
            // outlive the channel.
            await(() -> fixture.proxy.openConnections() == 0, "the failed channel's sessions to be closed");
            awaitWorkersReleased(fixture.taskId);
            // The other channels are still draining when one fails and report caught-up right after
            // it: that must not turn the torn-down runner back into a resumable one.
            signalCaughtUp(fixture.runner);
            assertEquals("BLOCKED", fixture.runner.phase());
            assertFalse(fixture.runner.resumableInPlace());
            // A blocked task resumes from its reserved keys: they stay.
            verify(reporter, never()).purgeTargetIfTerminal(anyLong());
            fixture.assertNothingWrittenToTheSource();
        }
    }

    @Test
    void aSourceThatRefusesInfoCostsTheRpoNotTheTask() throws Exception {
        try (var fixture = new Fixture(212)) {
            fixture.startAndCatchUp();
            int mirrored = fixture.taskRpo.size();
            // An ACL or a renamed command refuses every reading, for as long as the task runs.
            fixture.proxy.rejectEveryInfoWith("NOPERM INFO is not allowed");

            await(() -> fixture.failedReadings() >= 1, "the refused reading to be counted");
            fixture.source().set("after-refused-info", "copied");
            awaitHealthy(() -> "copied".equals(fixture.target().get("after-refused-info")), fixture.runner,
                    "replication while the source refuses INFO");
            assertEquals("CAUGHT_UP", fixture.runner.phase(), fixture.runner.lastFailure());
            verify(reporter, never()).transition(eq(fixture.taskId), eq(SyncContractStatus.FAILED), any(), any(),
                    any(), any());
            verify(reporter, never()).transition(eq(fixture.taskId), eq(SyncContractStatus.BLOCKED), any(), any(),
                    any(), any());
            // Operators learn why the RPO is empty.
            verify(fixture.port).appendTaskEvent(eq(fixture.taskId), any(),
                    contains("SOURCE_OFFSET_WATERMARK_UNREADABLE error=NOPERM"));
            // The last good reading proves nothing once it is older than three seconds; from then on
            // no sample claims an RPO, and the estimate counts what is left to apply: nothing.
            int mark = fixture.metrics.size();
            int empty = fixture.awaitMetricIndex(mark, metric -> metric.rpoSeconds() == null && nothingApplied(metric));
            assertTrue(fixture.metrics.subList(empty, fixture.metrics.size()).stream().allMatch(
                    metric -> metric.rpoSeconds() == null && "OFFSET_THROUGHPUT".equals(metric.rpoMethod())),
                    fixture.metrics.subList(empty, fixture.metrics.size()).toString());
            WorkerSyncMetricSnapshot degraded = fixture.metrics.get(empty);
            assertNull(degraded.estimatedLagSeconds(), "nothing is left to apply on an idle channel");
            assertEquals(0L, degraded.replicationOffsetGap());
            assertEquals("MEDIUM", degraded.confidence());
            // The task says the same: its RPO is empty from the first unproven sample on.
            await(() -> fixture.taskRpo.subList(mirrored, fixture.taskRpo.size()).contains(null),
                    "the task's RPO to empty");
            assertHealthy(fixture.runner);
            fixture.assertNothingWrittenToTheSource();
        }
    }

    /**
     * A paused runner keeps sampling (ADR-043): the source moves on while nothing is applied, so
     * the gap grows, no sample claims an RPO and the task's RPO empties. Before, the paused channel
     * skipped its sampler and the task kept the RPO of zero of its catch-up for the whole pause.
     */
    @Test
    void aPausedRunnerKeepsSamplingAndTheTaskRpoEmptiesOnceTheSourceMoves() throws Exception {
        try (var fixture = new Fixture(217)) {
            fixture.startAndCatchUp();
            fixture.runner.pause();
            int mirrored = fixture.taskRpo.size();
            fixture.source().set("while-paused", "waiting for the resume");

            await(() -> fixture.taskRpo.subList(mirrored, fixture.taskRpo.size()).contains(null),
                    "the task's RPO to empty while paused");
            assertNull(fixture.target().get("while-paused"), "a paused runner applies nothing");
            int mark = fixture.metrics.size();
            fixture.awaitMetricIndex(mark, metric -> metric.rpoSeconds() == null);
            WorkerSyncMetricSnapshot paused = fixture.metrics.get(fixture.metrics.size() - 1);
            assertNull(paused.rpoSeconds(), paused.toString());
            assertEquals("OFFSET_THROUGHPUT", paused.rpoMethod(), paused.toString());
            assertTrue(paused.replicationOffsetGap() > 0, "the received but unapplied bytes: " + paused);
            assertEquals(0L, paused.targetBytesPerSecond(), "nothing is applied: " + paused);
            assertNull(paused.estimatedLagSeconds(), "no rate to estimate with: " + paused);

            int resumed = fixture.taskRpo.size();
            fixture.runner.resume();
            awaitHealthy(() -> "waiting for the resume".equals(fixture.target().get("while-paused"))
                    && "CAUGHT_UP".equals(fixture.runner.phase()), fixture.runner, "the resume to catch up");
            await(() -> fixture.taskRpo.subList(resumed, fixture.taskRpo.size()).contains(0L),
                    "the proven RPO of zero to reach the task again");
            assertHealthy(fixture.runner);
            fixture.assertNothingWrittenToTheSource();
        }
    }

    /**
     * ADR-040 §3, the revision of 2026-12-08: a skipped-only batch leaves a channel's catch-up flag as
     * it is, so a resume whose backlog holds nothing but skipped commands (the PING an idle source
     * sends every ten seconds, a write to a reserved key) used to leave the task in INCR_SYNCING until
     * the next real write (platform task 70). The resume clears the flag: the channel reports caught-up
     * again as soon as the skipped commands are applied.
     */
    @Test
    void aResumeWithOnlySkippedCommandsPendingReportsCaughtUpAgain() throws Exception {
        try (var fixture = new Fixture(218)) {
            fixture.startAndCatchUp();
            fixture.runner.pause();
            // A write to a key of the reserved namespace reaches the replica and the planner skips it.
            fixture.source().set("__redis_ops_sync_skipped:probe", "never applied");
            int mark = fixture.metrics.size();
            fixture.awaitMetricIndex(mark, metric -> metric.replicationOffsetGap() > 0);
            assertNull(fixture.target().get("__redis_ops_sync_skipped:probe"), "a paused runner applies nothing");
            clearInvocations(reporter);

            fixture.runner.resume();
            awaitHealthy(() -> "CAUGHT_UP".equals(fixture.runner.phase()), fixture.runner,
                    "the resumed runner to report caught-up again");
            // The coordinator moves the task to INCR_SYNCING for the resume; only the runner can move it
            // back, and it has nothing but a skipped command to go by.
            verify(reporter).transition(eq(fixture.taskId), eq(SyncContractStatus.CAUGHT_UP), eq(0L), any(),
                    any(), any());
            assertNull(fixture.target().get("__redis_ops_sync_skipped:probe"),
                    "the skipped write must not reach the target");
            assertHealthy(fixture.runner);
            fixture.assertNothingWrittenToTheSource();
        }
    }

    @Test
    void aOnceRefusedReadingIsRetriedAfterFiveSecondsAndProvesZeroAgain() throws Exception {
        try (var fixture = new Fixture(213)) {
            fixture.startAndCatchUp();
            fixture.proxy.rejectNextInfo();
            await(() -> fixture.proxy.rejectedInfos() == 1, "the reading to be refused");
            // From the refusal on, every reading that reaches the source is a retry.
            int forwarded = fixture.proxy.forwardedInfos();
            int mark = fixture.metrics.size();
            fixture.awaitMetricIndex(mark, metric -> metric.rpoSeconds() == null);
            Thread.sleep(1000);
            // The sample went empty once the last good reading was three seconds old, so this is
            // three to four seconds after the refusal: the retry is due at five.
            assertEquals(forwarded, fixture.proxy.forwardedInfos(), "no retry before the backoff is over");

            await(() -> fixture.proxy.forwardedInfos() > forwarded, "a reading on the reopened session");
            WorkerSyncMetricSnapshot recovered = fixture
                    .awaitMetric(mark, metric -> metric.rpoSeconds() != null && nothingApplied(metric));
            assertEquals(0L, recovered.rpoSeconds());
            assertEquals("OFFSET_WATERMARK", recovered.rpoMethod());
            assertEquals("HIGH", recovered.confidence());
            assertNull(recovered.estimatedLagSeconds(), "nothing is left to apply on an idle channel");
            assertEquals(1, fixture.proxy.rejectedInfos());
            assertHealthy(fixture.runner);
        }
    }

    @Test
    void aTransientlyRefusedReadingIsCountedReportedAndRetriedWhileReplicationContinues() throws Exception {
        try (var fixture = new Fixture(215)) {
            fixture.startAndCatchUp();
            // A Cluster answers CLUSTERDOWN to every command for about one node timeout while a
            // master is FAIL-flagged; the replication link itself keeps delivering.
            fixture.proxy.rejectEveryInfoWith("CLUSTERDOWN The cluster is down");
            await(() -> fixture.failedReadings() >= 1, "the first refused reading to be counted");
            // From the first refusal on, every reading that reaches the source is a retry.
            int forwarded = fixture.proxy.forwardedInfos();
            await(() -> fixture.failedReadings() >= 2, "every retry to be counted");
            assertHealthy(fixture.runner);
            fixture.source().set("during-clusterdown", "copied");
            awaitHealthy(() -> "copied".equals(fixture.target().get("during-clusterdown")), fixture.runner,
                    "replication while the source refuses INFO");
            // Operators learn why the RPO is empty, at most once a minute per channel, however many
            // readings fail; nothing but the retry reaches the source.
            verify(fixture.port, times(1)).appendTaskEvent(eq(fixture.taskId), any(),
                    contains("SOURCE_OFFSET_WATERMARK_UNREADABLE error=CLUSTERDOWN"));
            assertEquals(forwarded, fixture.proxy.forwardedInfos());
            WorkerSyncMetricSnapshot degraded = fixture.metrics.get(fixture.metrics.size() - 1);
            assertNull(degraded.rpoSeconds(), degraded.toString());

            fixture.proxy.stopRejectingInfo();
            int mark = fixture.metrics.size();
            await(() -> fixture.proxy.forwardedInfos() > forwarded, "a reading once the source answers again");
            WorkerSyncMetricSnapshot recovered = fixture.awaitMetric(mark, metric -> metric.rpoSeconds() != null);
            assertEquals(0L, recovered.rpoSeconds());
            assertEquals("OFFSET_WATERMARK", recovered.rpoMethod());
            assertHealthy(fixture.runner);
            fixture.assertNothingWrittenToTheSource();
        }
    }

    @Test
    void aDroppedWatermarkConnectionIsReopenedWithoutFailingTheTask() throws Exception {
        try (var fixture = new Fixture(216)) {
            fixture.startAndCatchUp();
            fixture.proxy.dropNextInfoConnection();
            await(() -> fixture.failedReadings() >= 1, "the dropped reading to be counted");
            assertHealthy(fixture.runner);
            verify(reporter, never()).transition(eq(fixture.taskId), eq(SyncContractStatus.FAILED), any(), any(),
                    any(), any());
            int mark = fixture.metrics.size();
            fixture.awaitMetricIndex(mark, metric -> metric.rpoSeconds() == null);

            // Backed off like a refusal: the reader's next attempt, five seconds later, opens
            // another connection.
            await(() -> fixture.proxy.forwardedInfos() >= 1, "a reading on the reopened connection");
            WorkerSyncMetricSnapshot recovered = fixture.awaitMetric(mark, metric -> metric.rpoSeconds() != null);
            assertEquals(0L, recovered.rpoSeconds());
            assertHealthy(fixture.runner);
            fixture.assertNothingWrittenToTheSource();
        }
    }

    @Test
    void interruptedSourceConnectionResumesFromTheBacklog() throws Exception {
        try (var fixture = new Fixture(214)) {
            fixture.startAndCatchUp();
            fixture.source().incr("reconnect:counter");
            awaitHealthy(() -> "1".equals(fixture.target().get("reconnect:counter")), fixture.runner,
                    "the counter before the interruption");

            // The reconnect is held back so the writes below really travel through the backlog.
            fixture.proxy.holdNextPsync();
            fixture.proxy.dropReplicationConnections();
            fixture.source().incr("reconnect:counter");
            fixture.source().incr("reconnect:counter");
            fixture.proxy.releasePsync();

            awaitHealthy(() -> "3".equals(fixture.target().get("reconnect:counter")), fixture.runner,
                    "the counter after the reconnect");
            Thread.sleep(2000);
            assertEquals("3", fixture.target().get("reconnect:counter"), "INCR must not be replayed");
            assertTrue(fixture.proxy.psyncs() >= 2, "the channel must have re-run the PSYNC handshake");
            assertHealthy(fixture.runner);
            fixture.assertNothingWrittenToTheSource();
        }
    }

    private static void assertHealthy(ClusterSyncTaskRunner runner) {
        assertFalse("FAILED".equals(runner.phase()) || "BLOCKED".equals(runner.phase()),
                "the channel must stay alive, got " + runner.phase() + ": " + runner.lastFailure());
    }

    private static void awaitPhase(ClusterSyncTaskRunner runner, String expected) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (!expected.equals(runner.phase())) {
            String phase = runner.phase();
            if ("FAILED".equals(phase) || "BLOCKED".equals(phase))
                fail("expected " + expected + " but the runner entered " + phase + ": "
                        + runner.lastFailure());
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for " + expected + "; the runner is stuck in " + phase
                        + " (lastFailure=" + runner.lastFailure() + ")");
            Thread.sleep(50);
        }
    }

    /** Polls while replication stays healthy; FAILED/BLOCKED fail fast with the runner's reason. */
    private static void awaitHealthy(Check check, ClusterSyncTaskRunner runner, String what)
            throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (!check.done()) {
            if ("FAILED".equals(runner.phase()) || "BLOCKED".equals(runner.phase()))
                fail("gave up waiting for " + what + ": " + runner.phase() + " " + runner.lastFailure());
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for " + what + "; phase=" + runner.phase());
            Thread.sleep(50);
        }
    }

    private static void await(Check check, String what) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (!check.done()) {
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for " + what);
            Thread.sleep(50);
        }
    }

    /** Every channel owns two worker threads; none may stay behind once its channel has failed. */
    private static void awaitWorkersReleased(long taskId) throws Exception {
        String prefix = "redis-cluster-sync-" + taskId + "-";
        await(() -> Thread.getAllStackTraces().keySet().stream()
                .noneMatch(thread -> thread.isAlive() && thread.getName().startsWith(prefix)),
                "the channel worker threads to exit");
    }

    private static void signalCaughtUp(ClusterSyncTaskRunner runner) throws Exception {
        Method caughtUp = ClusterSyncTaskRunner.class.getDeclaredMethod("channelCaughtUp");
        caughtUp.setAccessible(true);
        caughtUp.invoke(runner);
    }

    /**
     * A sample taken while nothing was applied in its window. The lag estimates are checked on such
     * samples only: an idle Redis 5 master still sends its replica a PING every ten seconds, a
     * skipped PING counts as applied bytes, and the sample whose window caught one has a target
     * rate to estimate with (a lag of zero, where an idle sample has none).
     */
    private static boolean nothingApplied(WorkerSyncMetricSnapshot metric) {
        return metric.targetBytesPerSecond() == 0;
    }

    /** A standalone source reached through the sabotaging proxy, a Cluster target, one running task. */
    private final class Fixture implements AutoCloseable {
        private final SourceProxy proxy = new SourceProxy(SOURCE_PORT);
        private final RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:" + SOURCE_PORT);
        private final RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        private final StatefulRedisConnection<String, String> sourceConnection = sourceClient.connect();
        private final StatefulRedisClusterConnection<String, String> targetConnection = targetClient.connect();
        private final long taskId;
        private final ClusterSyncTaskRunner runner;
        private final WorkerSyncExecutionPort port = mock(WorkerSyncExecutionPort.class);
        private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
        /** Every metric sample of the task, in order. */
        private final List<WorkerSyncMetricSnapshot> metrics = new CopyOnWriteArrayList<>();
        /** Every RPO the runner mirrored into the task, in order; {@code null} is an emptied one. */
        private final List<Long> taskRpo = new CopyOnWriteArrayList<>();

        Fixture(long taskId) throws IOException {
            this.taskId = taskId;
            flushStandalone(SOURCE_PORT);
            flushMasters(TARGET_PORTS);
            WorkerRedisConnectionProfilePort profiles = clusterId -> {
                if (clusterId == 3)
                    return new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.STANDALONE,
                            List.of("127.0.0.1:" + proxy.port()), null, null, "NONE", null);
                return new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.CLUSTER,
                        endpoints(TARGET_PORTS), null, null, "NONE", null);
            };
            runner = new ClusterSyncTaskRunner(task(taskId), false, profiles,
                    port, reporter, new SpoolKeyProvider(keyRing()),
                    new RedisDataEndpointResolver(5000), new ObjectMapper(), dataDirectory, 1024 * 1024,
                    Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100, 4 * 1024 * 1024L,
                    64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofMillis(200),
                    new SplitKeySettings(0, 64 * 1024, 128, 0, false), meters);
            doAnswer(invocation -> {
                metrics.add(invocation.getArgument(0));
                return null;
            }).when(port).saveMetric(any());
            doAnswer(invocation -> {
                taskRpo.add(invocation.getArgument(1));
                return null;
            }).when(port).updateTaskRpo(anyLong(), any());
        }

        /** Readings of the offset watermark the reader gave up on (refused or dropped), all channels. */
        double failedReadings() {
            return meters.find("sync_source_watermark_failed_total").counters().stream()
                    .mapToDouble(Counter::count).sum();
        }

        void startAndCatchUp() throws Exception {
            runner.prepare();
            runner.leaseAcquired(runtime(taskId, 1));
            runner.prepareFreshTarget();
            runner.start();
            source().set("seed:" + taskId, "value");
            awaitHealthy(() -> "value".equals(target().get("seed:" + taskId))
                    && "CAUGHT_UP".equals(runner.phase()), runner, "the full sync to catch up");
            // Everything the source had propagated is on the target: the reading proves an RPO of zero.
            WorkerSyncMetricSnapshot caughtUp = awaitMetric(0,
                    metric -> metric.rpoSeconds() != null && nothingApplied(metric));
            assertEquals(0L, caughtUp.rpoSeconds());
            assertEquals("OFFSET_WATERMARK", caughtUp.rpoMethod());
            assertEquals("HIGH", caughtUp.confidence());
            assertNull(caughtUp.estimatedLagSeconds(), "nothing is left to apply on an idle channel");
            assertNothingWrittenToTheSource();
            // Let the stream go idle: the readings are then taken from the read-timeout branch,
            // and a proof that is three seconds old is no proof.
            int readings = proxy.forwardedInfos();
            Thread.sleep(2500);
            assertTrue(proxy.forwardedInfos() > readings, "the idle link must keep reading the offset");
            WorkerSyncMetricSnapshot idle = awaitMetric(0,
                    metric -> metric.rpoSeconds() != null && metric.capturedAt().isAfter(caughtUp.capturedAt()));
            assertEquals(0L, idle.rpoSeconds(), "an idle task keeps its RPO of zero");
            // The task carries what the samples conclude (ADR-043), not the zero of its catch-up
            // transition for as long as it runs.
            await(() -> taskRpo.contains(0L), "the proven RPO of zero to reach the task");
        }

        /** The first sample from {@code from} on that satisfies the condition; fails when none comes. */
        int awaitMetricIndex(int from, Predicate<WorkerSyncMetricSnapshot> condition) throws Exception {
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (true) {
                for (int i = from; i < metrics.size(); i++)
                    if (condition.test(metrics.get(i)))
                        return i;
                if (System.nanoTime() >= deadline)
                    fail("timed out waiting for a metric sample; the last one is "
                            + (metrics.isEmpty() ? "none" : metrics.get(metrics.size() - 1)));
                Thread.sleep(50);
            }
        }

        WorkerSyncMetricSnapshot awaitMetric(int from, Predicate<WorkerSyncMetricSnapshot> condition)
                throws Exception {
            return metrics.get(awaitMetricIndex(from, condition));
        }

        /**
         * ADR-043: the worker sends the source nothing but the replication handshake, AUTH, SELECT and
         * INFO, and neither side holds a heartbeat key.
         */
        void assertNothingWrittenToTheSource() {
            assertEquals(Set.of(), proxy.unexpectedCommands(), "what the worker sent the source besides reads");
            assertTrue(source().keys("__redis_ops_sync_hb__*").isEmpty(), "a heartbeat key on the source");
            assertTrue(target().keys("__redis_ops_sync_hb__*").isEmpty(), "a heartbeat key on the target");
        }

        RedisCommands<String, String> source() {
            return sourceConnection.sync();
        }

        RedisAdvancedClusterCommands<String, String> target() {
            return targetConnection.sync();
        }

        @Override
        public void close() throws Exception {
            runner.close();
            sourceConnection.close();
            targetConnection.close();
            sourceClient.shutdown();
            targetClient.shutdown();
            proxy.close();
        }
    }

    /**
     * TCP proxy between the runner and the source. Everything is forwarded byte for byte except
     * what a test sabotages: one PSYNC answered with a canned FULLRESYNC, replication connections
     * dropped, or an {@code INFO replication} of the offset watermark refused with an error reply
     * or answered by dropping the connection. Every other command that is neither part of the
     * replication handshake nor a read is counted: ADR-043 has the worker write nothing to the
     * source.
     */
    private static final class SourceProxy implements AutoCloseable {
        private static final byte[] INFO_ERROR = "-ERR INFO rejected by the test proxy\r\n"
                .getBytes(StandardCharsets.US_ASCII);
        /** What the worker may send the source besides INFO: the replication handshake and the session setup. */
        private static final Set<String> READ_ONLY = Set.of("AUTH", "SELECT", "REPLCONF", "PSYNC", "PING",
                "HELLO", "RESET", "CLIENT", "ECHO");
        private static final String REPLICA_ID = "0123456789abcdef0123456789abcdef01234567";

        private final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        private final int upstreamPort;
        private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
        private final Set<Socket> replication = ConcurrentHashMap.newKeySet();
        private final AtomicInteger infosToReject = new AtomicInteger();
        private final AtomicInteger rejectedInfos = new AtomicInteger();
        private final AtomicInteger forwardedInfos = new AtomicInteger();
        private final Set<String> unexpectedCommands = ConcurrentHashMap.newKeySet();
        private final AtomicBoolean dropNextInfo = new AtomicBoolean();
        private final AtomicInteger psyncs = new AtomicInteger();
        private volatile boolean answerFullResync;
        private volatile CountDownLatch psyncGate;
        private volatile byte[] infoError = INFO_ERROR;

        SourceProxy(int upstreamPort) throws IOException {
            this.upstreamPort = upstreamPort;
            Thread acceptor = new Thread(this::acceptLoop, "source-proxy-accept");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        int port() {
            return server.getLocalPort();
        }

        int rejectedInfos() {
            return rejectedInfos.get();
        }

        int forwardedInfos() {
            return forwardedInfos.get();
        }

        /** The commands the worker sent that are no read and no part of the replication handshake. */
        Set<String> unexpectedCommands() {
            return unexpectedCommands;
        }

        int psyncs() {
            return psyncs.get();
        }

        int openReplicationConnections() {
            return replication.size();
        }

        /** Client and upstream sockets of every connection the runner still holds through the proxy. */
        int openConnections() {
            return sockets.size();
        }

        /**
         * Answers every {@code INFO replication} with an error line naming the error text, e.g. what a
         * FAIL-flagged Cluster returns.
         */
        void rejectEveryInfoWith(String errorText) {
            infoError = ("-" + errorText + "\r\n").getBytes(StandardCharsets.US_ASCII);
            infosToReject.set(Integer.MAX_VALUE);
        }

        void stopRejectingInfo() {
            infosToReject.set(0);
        }

        void rejectNextInfo() {
            infosToReject.set(1);
        }

        /** Closes the connection of the next {@code INFO replication} without forwarding it. */
        void dropNextInfoConnection() {
            dropNextInfo.set(true);
        }

        /** Drops the replication connection; the reconnect's PSYNC never reaches the source. */
        void forceFullResyncOnReconnect() {
            answerFullResync = true;
            dropReplicationConnections();
        }

        void dropReplicationConnections() {
            for (Socket socket : replication)
                closeQuietly(socket);
        }

        /** The next PSYNC waits for {@link #releasePsync()} before it is forwarded. */
        void holdNextPsync() {
            psyncGate = new CountDownLatch(1);
        }

        void releasePsync() {
            psyncGate.countDown();
        }

        private void acceptLoop() {
            while (true) {
                Socket client;
                try {
                    client = server.accept();
                } catch (IOException closed) {
                    return; // close() shut the listening socket down
                }
                try {
                    Socket upstream = new Socket(InetAddress.getLoopbackAddress(), upstreamPort);
                    sockets.add(client);
                    sockets.add(upstream);
                    Thread downlink = new Thread(() -> {
                        try (upstream; client) {
                            upstream.getInputStream().transferTo(client.getOutputStream());
                        } catch (IOException ignored) {
                            // Either end went away; closing both sockets stops the uplink too.
                        } finally {
                            sockets.remove(client);
                            sockets.remove(upstream);
                        }
                    }, "source-proxy-downlink");
                    downlink.setDaemon(true);
                    downlink.start();
                    Thread uplink = new Thread(() -> relay(client, upstream), "source-proxy-uplink");
                    uplink.setDaemon(true);
                    uplink.start();
                } catch (IOException error) {
                    closeQuietly(client);
                }
            }
        }

        /** Client to source: the runner only ever sends RESP arrays of bulk strings. */
        private void relay(Socket client, Socket upstream) {
            try (client; upstream) {
                InputStream fromClient = client.getInputStream();
                OutputStream toClient = client.getOutputStream();
                OutputStream toServer = upstream.getOutputStream();
                while (true) {
                    ByteArrayOutputStream raw = new ByteArrayOutputStream();
                    List<byte[]> command = readArray(fromClient, raw);
                    if (command == null)
                        return;
                    String name = word(command.get(0));
                    if ("PSYNC".equalsIgnoreCase(name)) {
                        psyncs.incrementAndGet();
                        replication.add(client);
                        CountDownLatch gate = psyncGate;
                        if (gate != null)
                            gate.await(10, TimeUnit.SECONDS);
                        if (answerFullResync) {
                            // The handshake reads the RDB bulk header right after the status line.
                            toClient.write(("+FULLRESYNC " + REPLICA_ID + " " + word(command.get(2)) + "\r\n$5\r\n")
                                    .getBytes(StandardCharsets.US_ASCII));
                            toClient.flush();
                            // Stay connected until the runner closes its side, so the test can
                            // tell an abandoned session from a closed one.
                            while (fromClient.read() != -1) {
                                // drain
                            }
                            return;
                        }
                    } else if ("INFO".equalsIgnoreCase(name)) {
                        if (dropNextInfo.getAndSet(false)) {
                            closeQuietly(client);
                            closeQuietly(upstream);
                            return;
                        }
                        if (infosToReject.getAndUpdate(remaining -> Math.max(0, remaining - 1)) > 0) {
                            rejectedInfos.incrementAndGet();
                            toClient.write(infoError);
                            toClient.flush();
                            continue;
                        }
                        forwardedInfos.incrementAndGet();
                    } else if (!READ_ONLY.contains(name.toUpperCase(Locale.ROOT))) {
                        unexpectedCommands.add(name);
                    }
                    toServer.write(raw.toByteArray());
                    toServer.flush();
                }
            } catch (IOException | InterruptedException ignored) {
                // Either end closed the connection; try-with-resources closes both sockets.
            } finally {
                replication.remove(client);
            }
        }

        private static List<byte[]> readArray(InputStream input, ByteArrayOutputStream raw) throws IOException {
            int marker = input.read();
            if (marker < 0)
                return null;
            raw.write(marker);
            if (marker != '*')
                throw new IOException("the test proxy only parses RESP arrays");
            int count = Integer.parseInt(line(input, raw));
            List<byte[]> arguments = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                raw.write(input.read());
                int length = Integer.parseInt(line(input, raw));
                byte[] value = new byte[length];
                new DataInputStream(input).readFully(value);
                raw.write(value);
                raw.write(input.read());
                raw.write(input.read());
                arguments.add(value);
            }
            return arguments;
        }

        private static String line(InputStream input, ByteArrayOutputStream raw) throws IOException {
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            int previous = -1;
            while (true) {
                int current = input.read();
                if (current < 0)
                    throw new EOFException("command line ended");
                raw.write(current);
                if (previous == '\r' && current == '\n')
                    return new String(buffer.toByteArray(), 0, buffer.size() - 1, StandardCharsets.US_ASCII);
                buffer.write(current);
                previous = current;
            }
        }

        private static String word(byte[] value) {
            return new String(value, StandardCharsets.US_ASCII);
        }

        private static void closeQuietly(Socket socket) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // Best effort in a test proxy.
            }
        }

        @Override
        public void close() throws IOException {
            server.close();
            for (Socket socket : sockets)
                closeQuietly(socket);
        }
    }

    private static WorkerSyncTask task(long id) {
        Instant now = Instant.now();
        return new WorkerSyncTask(id, "SYNC-CLUSTER-SOURCE-FAILURE-IT-" + id, null, 3, 2, "MIGRATION",
                "FULL_AND_INCREMENTAL", SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{}",
                "FLUSH", 50_000, 100_000_000, 64 * 1024 * 1024, 4, 8, 100, "SPOOL", "START", true,
                "cluster source failure integration", null, "epoch-source-failure-" + id, null, null, 0, now,
                now, null);
    }

    private static WorkerSyncRuntime runtime(long taskId, long generation) {
        return new WorkerSyncRuntime(taskId, "runtime-" + generation, "worker", Instant.now().plusSeconds(30),
                generation, "CLAIMED", Instant.now(), 0, null, null, 0, null, null, Instant.now(), Instant.now());
    }

    private static RedisClusterClient clusterClient(List<Integer> ports) {
        return RedisClusterClient.create(ports.stream()
                .map(port -> RedisURI.create("redis://127.0.0.1:" + port)).toList());
    }

    private static List<String> endpoints(List<Integer> ports) {
        return ports.stream().map(port -> "127.0.0.1:" + port).toList();
    }

    private static void flushStandalone(int port) {
        RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
        try (var connection = client.connect()) {
            connection.sync().flushall();
        } finally {
            client.shutdown();
        }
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

    private static String keyRing() {
        byte[] key = new byte[32];
        Arrays.fill(key, (byte) 17);
        return "v1:" + Base64.getEncoder().encodeToString(key);
    }

    @FunctionalInterface
    private interface Check {
        boolean done();
    }
}
