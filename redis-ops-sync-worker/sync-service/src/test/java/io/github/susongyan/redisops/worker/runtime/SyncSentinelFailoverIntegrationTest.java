package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Only launches local child processes. Set REDIS_SYNC_SENTINEL_IT=true and optionally REDIS_SERVER. */
@EnabledIfEnvironmentVariable(named = "REDIS_SYNC_SENTINEL_IT", matches = "true")
class SyncSentinelFailoverIntegrationTest {
    private static final String HOST = "127.0.0.1";
    private static final String MASTER = "m1";
    private static final String CHECKPOINT = "__redis_ops_sync_ckpt__:{912}:standalone";

    @ParameterizedTest(name = "Sentinel promotion, expire history during pause = {0}")
    @ValueSource(booleans = {false, true})
    void hybridFollowsThePromotedReplicaOnlyWithContinuousHistory(boolean expire, @TempDir Path root)
            throws Exception {
        var reporter = mock(SyncRunnerStateReporter.class);
        var sync = mock(WorkerSyncExecutionPort.class);
        var meters = new SimpleMeterRegistry();
        try (var old = Node.start(root, null, false);
                var next = Node.start(root, old, false);
                var target = Node.start(root, null, false);
                var sentinel = Node.start(root, old, true);
                var runner = runner(root, sentinel, target, sync, reporter, meters)) {
            await("replica online", () -> next.field("replication", "master_link_status").equals("up"));
            await("Sentinel found replica", () -> !((RespValue.Array) sentinel.call("SENTINEL", "REPLICAS",
                    MASTER)).values().isEmpty());
            old.call("INCR", "sequence");
            runner.prepare();
            Instant now = Instant.now();
            runner.leaseAcquired(new WorkerSyncRuntime(912L, "sentinel", "local", now.plusSeconds(120),
                    1, "CLAIMED", now, 0, null, null, 0, null, null, now, now));
            runner.prepareFreshTarget();
            runner.start();
            await("initial full sync", () -> target.at(1) && target.cursor() != null);
            for (int i = 0; i < 100; i++)
                old.call("INCR", "sequence");
            await("both consumers have the same prefix", () -> next.at(101) && target.at(101));
            if (expire)
                runner.pause();
            var before = target.cursor();
            long restores = target.restores();
            assertTrue(restores > 0);
            assertEquals(old.field("replication", "master_replid"), before.replicationId());

            // Keep the old primary readable and its replication socket alive, but fence writes
            // including Sentinel HELLO publications that could otherwise fork its offset history.
            if (!expire)
                old.call("CLIENT", "PAUSE", "15000", "WRITE");
            sentinel.call("SENTINEL", "FAILOVER", MASTER);
            await("promoted replica", () -> next.field("replication", "role").equals("master"));
            String promotedId = next.field("replication", "master_replid");
            assertNotEquals(promotedId, before.replicationId());
            assertEquals(before.replicationId(), next.field("replication", "master_replid2"));
            if (expire) {
                String chunk = "x".repeat(8192);
                for (int i = 0; i < 128; i++)
                    next.call("SET", "overflow", chunk);
                await("history discarded", () -> Long.parseLong(next.field("replication",
                        "repl_backlog_first_byte_offset")) > before.appliedOffset() + 1);
                await("Sentinel reports new primary", () -> sentinel.primaryPort() == next.port);
                assertEquals("PAUSED", runner.phase());
                runner.resume();
                verify(reporter, timeout(15000)).transition(eq(912L), eq(SyncContractStatus.BLOCKED), isNull(),
                        eq("BLOCKED_REQUIRES_FULL_RESYNC"), anyString(), anyString());
                assertEquals(before, target.cursor());
                assertTrue(target.at(101));
                assertEquals(0, ((RespValue.IntegerValue) target.call("EXISTS", "overflow")).value());
            } else {
                // Non-idempotent writes continue throughout discovery and reattachment.
                for (int i = 0; i < 400; i++) {
                    next.call("INCR", "sequence");
                    if (i % 20 == 0)
                        old.call("PING");
                    Thread.sleep(10);
                }
                await("Sentinel reports new primary", () -> sentinel.primaryPort() == next.port);
                assertTrue(
                        before.appliedOffset() + 1 <= Long.parseLong(next.field("replication", "second_repl_offset")));
                await("exactly once on promoted primary", () -> target.at(501)
                        && promotedId.equals(target.cursor().replicationId()));
                var after = target.cursor();
                assertEquals(before.epoch(), after.epoch());
                assertEquals(before.generation(), after.generation());
                assertTrue(after.appliedOffset() > before.appliedOffset());
                assertTrue(Long.parseLong(next.field("stats", "sync_partial_ok")) > 0);
                assertTrue(next.at(501));
            }
            old.call("PING");
            verify(sync, atLeastOnce()).appendTaskEvent(eq(912L), anyString(), startsWith("SOURCE_MASTER_CHANGED "));
            assertEquals(restores, target.restores(), "no second snapshot applied");
        } finally {
            meters.close();
        }
    }

    private static StandaloneSyncTaskRunner runner(Path root, Node sentinel, Node target,
            WorkerSyncExecutionPort sync, SyncRunnerStateReporter reporter, SimpleMeterRegistry meters) {
        Instant now = Instant.now();
        var task = new WorkerSyncTask(912L, "M1-SENTINEL", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{}", "PRESERVE",
                50000, 100_000_000, 64L << 20, 2, 8, 100, "HYBRID", "START", true, "fixture",
                null, "epoch", null, null, 0, now, now, null);
        return new StandaloneSyncTaskRunner(task, false, id -> new WorkerRedisConnectionProfile(id,
                id == 1 ? WorkerClusterMode.SENTINEL : WorkerClusterMode.STANDALONE,
                List.of(HOST + ":" + (id == 1 ? sentinel : target).port), id == 1 ? MASTER : null,
                null, "NONE", null), sync, reporter, new SpoolKeyProvider(""), new RedisDataEndpointResolver(5000),
                new ObjectMapper(), root.resolve("spool"), 1L << 20, Duration.ofSeconds(5), Duration.ofSeconds(10),
                2, 32, 8, 100, 4L << 20, 64L << 20, Duration.ofSeconds(2), Duration.ofSeconds(1),
                new SplitKeySettings(0, 65536, 128, 0, false), meters);
    }

    @FunctionalInterface
    private interface Check {
        boolean done() throws Exception;
    }

    private static void await(String what, Check condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.done()) {
            if (System.nanoTime() >= deadline)
                fail("Timed out waiting for " + what);
            Thread.sleep(30);
        }
    }

    private record Node(Process process, int port) implements AutoCloseable {
        static Node start(Path root, Node master, boolean sentinel) throws Exception {
            Path dir = Files.createTempDirectory(root, "redis-");
            int port;
            try (var reservation = new ServerSocket(0, 1, InetAddress.getByName(HOST))) {
                port = reservation.getLocalPort();
            }
            String config = "bind " + HOST + "\nport " + port + "\ndaemonize no\n";
            if (sentinel)
                config += "sentinel monitor " + MASTER + " " + HOST + " " + master.port + " 1\n";
            else {
                config += "save \"\"\nappendonly no\nrepl-diskless-sync-delay 0\nrepl-backlog-size 64kb\n";
                if (master != null)
                    config += "replicaof " + HOST + " " + master.port + "\n";
            }
            Path file = Files.writeString(dir.resolve("redis.conf"), config);
            var command = new ArrayList<>(List.of(System.getenv().getOrDefault("REDIS_SERVER", "redis-server"),
                    file.toAbsolutePath().toString()));
            if (sentinel)
                command.add("--sentinel");
            Process process = new ProcessBuilder(command).directory(dir.toFile()).redirectErrorStream(true)
                    .redirectOutput(dir.resolve("redis.log").toFile()).start();
            try {
                for (int i = 0; i < 250 && process.isAlive(); i++) {
                    try {
                        var node = new Node(process, port);
                        assertEquals(process.pid(), Long.parseLong(node.field("server", "process_id")));
                        return node;
                    } catch (ConnectException waiting) {
                        Thread.sleep(20);
                    }
                }
                throw new IOException("temporary Redis did not start");
            } catch (Throwable failure) {
                stop(process);
                throw failure;
            }
        }

        RespValue call(String... args) throws IOException {
            // Sentinel closes normal clients during promotion. Never retry a write of unknown outcome.
            assertTrue(process.isAlive());
            try (var socket = new Socket(HOST, port)) {
                socket.setSoTimeout(5000);
                var codec = new RespCodec(new BufferedInputStream(socket.getInputStream()),
                        new BufferedOutputStream(socket.getOutputStream()));
                codec.writeCommand(args);
                var result = codec.read();
                if (result instanceof RespValue.Error)
                    throw new IOException("temporary Redis command failed: " + args[0]);
                return result;
            }
        }

        int primaryPort() throws IOException {
            var address = (RespValue.Array) call("SENTINEL", "GET-MASTER-ADDR-BY-NAME", MASTER);
            return Integer.parseInt(ascii(address.values().get(1)));
        }

        String field(String section, String field) throws IOException {
            return ascii(call("INFO", section)).lines().filter(s -> s.startsWith(field + ":"))
                    .findFirst().orElseThrow().substring(field.length() + 1);
        }

        long restores() throws IOException {
            return Long.parseLong(field("commandstats", "cmdstat_restore").split(",")[0].substring(6));
        }

        boolean at(long expected) throws IOException {
            return Long.toString(expected).equals(ascii(call("GET", "sequence")));
        }

        TargetCheckpoint cursor() throws IOException {
            var value = call("GET", CHECKPOINT);
            return value instanceof RespValue.Bulk b && b.value() != null ? TargetCheckpoint.decode(b.value()) : null;
        }

        private static String ascii(RespValue value) {
            return value instanceof RespValue.Bulk b && b.value() != null
                    ? new String(b.value(), StandardCharsets.US_ASCII)
                    : null;
        }

        private static void stop(Process process) throws InterruptedException {
            process.destroy();
            if (!process.waitFor(3, TimeUnit.SECONDS))
                process.destroyForcibly().waitFor();
        }

        @Override
        public void close() throws InterruptedException {
            stop(process);
        }
    }
}
