package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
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
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * A Cluster runner channel whose source session fails must end as BLOCKED or FAILED. Before the fix
 * an unchecked failure raised while reconnecting or heartbeating escaped readLoop into the reader
 * Future: the applier kept polling an empty queue and the task sat in INCR_SYNCING while the lease
 * renewed (production task 2, 2026-12-02).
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
        }
    }

    @Test
    void rejectedHeartbeatFailsTheTask() throws Exception {
        try (var fixture = new Fixture(212)) {
            fixture.startAndCatchUp();
            fixture.proxy.rejectEveryHeartbeat();

            awaitPhase(fixture.runner, "FAILED");
            assertTrue(fixture.runner.lastFailure().contains("SET heartbeat failed"), fixture.runner.lastFailure());
            verify(reporter).transition(eq(fixture.taskId), eq(SyncContractStatus.FAILED), any(), any(), any(),
                    any());
            await(() -> fixture.proxy.openConnections() == 0, "the failed channel's sessions to be closed");
            awaitWorkersReleased(fixture.taskId);
            signalCaughtUp(fixture.runner);
            assertEquals("FAILED", fixture.runner.phase());
            // Once its channels are closed, a runner that failed the task asks for its target keys
            // to be removed (the reporter purges only if the control tables agree it ended).
            verify(reporter).purgeTargetIfTerminal(fixture.taskId);
        }
    }

    @Test
    void onceRejectedHeartbeatIsRetriedAndReplicationContinues() throws Exception {
        try (var fixture = new Fixture(213)) {
            fixture.startAndCatchUp();
            fixture.proxy.rejectNextHeartbeat();
            await(() -> fixture.proxy.rejectedHeartbeats() == 1, "the heartbeat to be rejected");

            fixture.source().set("after-heartbeat", "copied");
            awaitHealthy(() -> "copied".equals(fixture.target().get("after-heartbeat")), fixture.runner,
                    "replication after a rejected heartbeat");
            // Later heartbeats go through the refreshed session untouched.
            await(() -> fixture.proxy.forwardedHeartbeats() >= 1, "a heartbeat on the refreshed session");
            assertEquals(1, fixture.proxy.rejectedHeartbeats());
            assertHealthy(fixture.runner);
        }
    }

    @Test
    void transientlyRejectedHeartbeatIsDeferredAndReplicationContinues() throws Exception {
        try (var fixture = new Fixture(215)) {
            fixture.startAndCatchUp();
            // A Cluster answers CLUSTERDOWN to every write for about one node timeout while a
            // master is FAIL-flagged; the replication link itself keeps delivering.
            fixture.proxy.rejectEveryHeartbeatWith("-CLUSTERDOWN The cluster is down\r\n");
            await(() -> fixture.deferredHeartbeats() >= 3, "the refused heartbeats to be deferred");
            assertHealthy(fixture.runner);
            verify(reporter, never()).transition(eq(fixture.taskId), eq(SyncContractStatus.FAILED), any(), any(),
                    any(), any());

            fixture.source().set("during-clusterdown", "copied");
            awaitHealthy(() -> "copied".equals(fixture.target().get("during-clusterdown")), fixture.runner,
                    "replication while the source refuses the heartbeat");
            // Operators learn why the lag grows, at most once a minute per channel.
            verify(fixture.port).appendTaskEvent(eq(fixture.taskId), any(),
                    contains("SOURCE_HEARTBEAT_DEFERRED error=CLUSTERDOWN"));

            fixture.proxy.stopRejectingHeartbeats();
            int rejected = fixture.proxy.rejectedHeartbeats();
            await(() -> fixture.proxy.forwardedHeartbeats() >= 1, "a heartbeat once the source accepts them again");
            assertEquals(rejected, fixture.proxy.rejectedHeartbeats());
            assertHealthy(fixture.runner);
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
        }

        /** Heartbeats the runner gave up on for this tick (transient refusal or IO failure), all channels. */
        double deferredHeartbeats() {
            return meters.find("sync_source_heartbeat_deferred_total").counters().stream()
                    .mapToDouble(Counter::count).sum();
        }

        void startAndCatchUp() throws Exception {
            runner.prepare();
            runner.leaseAcquired(runtime(taskId, 1));
            runner.start();
            source().set("seed:" + taskId, "value");
            awaitHealthy(() -> "value".equals(target().get("seed:" + taskId))
                    && "CAUGHT_UP".equals(runner.phase()), runner, "the full sync to catch up");
            // Let the stream go idle: the next heartbeat is then written from the read-timeout branch.
            Thread.sleep(1500);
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
     * dropped, or heartbeat writes rejected with an error reply (the default -ERR, or a
     * transient one such as -CLUSTERDOWN).
     */
    private static final class SourceProxy implements AutoCloseable {
        private static final byte[] HEARTBEAT_PREFIX = "__redis_ops_sync_hb__:".getBytes(StandardCharsets.US_ASCII);
        private static final byte[] HEARTBEAT_ERROR = "-ERR heartbeat rejected by the test proxy\r\n"
                .getBytes(StandardCharsets.US_ASCII);
        private static final String REPLICA_ID = "0123456789abcdef0123456789abcdef01234567";

        private final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        private final int upstreamPort;
        private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
        private final Set<Socket> replication = ConcurrentHashMap.newKeySet();
        private final AtomicInteger heartbeatsToReject = new AtomicInteger();
        private final AtomicInteger rejectedHeartbeats = new AtomicInteger();
        private final AtomicInteger forwardedHeartbeats = new AtomicInteger();
        private final AtomicInteger psyncs = new AtomicInteger();
        private volatile boolean answerFullResync;
        private volatile CountDownLatch psyncGate;
        private volatile byte[] heartbeatError = HEARTBEAT_ERROR;

        SourceProxy(int upstreamPort) throws IOException {
            this.upstreamPort = upstreamPort;
            Thread acceptor = new Thread(this::acceptLoop, "source-proxy-accept");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        int port() {
            return server.getLocalPort();
        }

        int rejectedHeartbeats() {
            return rejectedHeartbeats.get();
        }

        int forwardedHeartbeats() {
            return forwardedHeartbeats.get();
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

        void rejectEveryHeartbeat() {
            heartbeatsToReject.set(Integer.MAX_VALUE);
        }

        /** Answers every heartbeat with the given RESP error, e.g. what a FAIL-flagged Cluster returns. */
        void rejectEveryHeartbeatWith(String error) {
            heartbeatError = error.getBytes(StandardCharsets.US_ASCII);
            heartbeatsToReject.set(Integer.MAX_VALUE);
        }

        void stopRejectingHeartbeats() {
            heartbeatsToReject.set(0);
        }

        void rejectNextHeartbeat() {
            heartbeatsToReject.set(1);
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
                    } else if ("SET".equalsIgnoreCase(name) && startsWith(command.get(1), HEARTBEAT_PREFIX)) {
                        if (heartbeatsToReject.getAndUpdate(remaining -> Math.max(0, remaining - 1)) > 0) {
                            rejectedHeartbeats.incrementAndGet();
                            toClient.write(heartbeatError);
                            toClient.flush();
                            continue;
                        }
                        forwardedHeartbeats.incrementAndGet();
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

        private static boolean startsWith(byte[] value, byte[] prefix) {
            return value.length >= prefix.length
                    && Arrays.equals(Arrays.copyOf(value, prefix.length), prefix);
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
                "FLUSH", 50_000, 100_000_000, 64 * 1024 * 1024, 4, 8, 100, "START", true,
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
