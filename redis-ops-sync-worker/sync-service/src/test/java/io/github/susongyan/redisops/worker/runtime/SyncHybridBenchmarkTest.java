package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

/** M1 / H6. Owns every Redis process it writes to. No external endpoint or credentials accepted. */
@EnabledIfEnvironmentVariable(named = "SYNC_M1_BENCH", matches = "baseline|candidate")
class SyncHybridBenchmarkTest {
    private static final int KEYS = 1024;
    private static final long MS = 1_000_000L;
    private static final long WINDOW = 2_000 * MS;
    private static final String CHECKPOINT = "__redis_ops_sync_ckpt__:{901}:standalone";
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void fullImportUnderWrites(@TempDir Path root) throws Exception {
        int rounds = Integer.parseInt(System.getenv().getOrDefault("SYNC_M1_ROUNDS", "3"));
        boolean candidate = "candidate".equals(System.getenv("SYNC_M1_BENCH"));
        var modes = new ArrayList<>(List.of("SPOOL", "MEMORY"));
        if (candidate)
            modes.add("HYBRID");
        if ("true".equals(System.getenv("SYNC_M1_AES"))) {
            modes.add("SPOOL_AES");
            if (candidate)
                modes.add("HYBRID_AES");
        }
        producer(root);
        for (int round = 1; round <= rounds; round++) {
            for (String profile : List.of("normal", "slow", "overload")) {
                for (String mode : modes)
                    trial(root, round, profile, mode);
            }
            Collections.rotate(modes, 1);
        }
    }

    private static void producer(Path root) throws Exception {
        try (var node = Node.start(root); var source = node.client()) {
            long end = System.nanoTime() + 1000 * MS;
            int writes = 0;
            while (System.nanoTime() < end)
                write(source, writes++);
            assertTrue(writes > 500, "insufficient input without a replica");
            System.out.println("SYNC_M1_SOURCE ops=" + writes + " redis=" + source.field("server", "redis_version"));
        }
    }

    private static void trial(Path root, int round, String profile, String variant) throws Exception {
        String mode = variant.split("_")[0];
        String encryption = variant.endsWith("_AES") ? "AES_GCM" : "NONE";
        boolean slow = !"normal".equals(profile);
        int requested = "slow".equals(profile) ? 200 : 500;
        var row = new LinkedHashMap<String, Object>();
        row.put("round", round);
        row.put("profile", profile);
        row.put("mode", mode);
        row.put("encryption", encryption);
        row.put("requested_ops", requested);
        Path logs = Files.createTempDirectory(root, "queue-");
        var meters = new SimpleMeterRegistry();
        try (var a = Node.start(root);
                var b = Node.start(root);
                var source = a.client();
                var target = b.client();
                var runner = runner(a, b, mode, encryption, slow, logs, meters);
                var recording = new Recording()) {
            for (int i = 0; i < KEYS; i++)
                source.call("SET", "seed-" + i, i + PAYLOAD);
            source.call("PEXPIRE", "seed-0", "180000");
            assertEquals(KEYS, source.number("DBSIZE"));
            row.put("seed_keys", KEYS);
            recording.enable("jdk.FileWrite").withoutThreshold().withoutStackTrace();
            recording.enable("jdk.FileRead").withoutThreshold().withoutStackTrace();
            recording.start();
            runner.prepare();
            Instant now = Instant.now();
            runner.leaseAcquired(new WorkerSyncRuntime(901L, "h6", "local", now.plusSeconds(90),
                    1, "CLAIMED", now, 0, null, null, 0, null, null, now, now));
            runner.prepareFreshTarget();
            measure(source, target, runner, meters, requested, slow, row);
            recording.stop();
            io(recording, logs, mode, row);
            verify(source, target, row);
            System.out.println("SYNC_M1_H6 " + JSON.writeValueAsString(row));
        } finally {
            meters.close();
        }
    }

    private static StandaloneSyncTaskRunner runner(Node a, Node b, String mode, String encryption, boolean slow,
            Path logs, SimpleMeterRegistry meters) {
        Instant now = Instant.now();
        var task = new WorkerSyncTask(901L, "M1", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{}", "PRESERVE",
                slow ? 320 : 50000, 100_000_000, 128L << 20, 2, 8, 100, mode, "START", true, "fixture",
                null, "m1", null, null, 0, now, now, null);
        assertEquals(mode, task.bufferMode());
        byte[] key = new byte[32];
        new java.security.SecureRandom().nextBytes(key);
        return new StandaloneSyncTaskRunner(task, false, id -> (id == 1 ? a : b).profile(id),
                mock(WorkerSyncExecutionPort.class), mock(SyncRunnerStateReporter.class),
                new SpoolKeyProvider("test:" + Base64.getEncoder().encodeToString(key), encryption),
                new RedisDataEndpointResolver(5000), JSON, logs, 1L << 20, Duration.ofSeconds(5),
                Duration.ofSeconds(10), 2, 32, 8, 100, 4L << 20, 64L << 20, Duration.ofSeconds(2),
                Duration.ofSeconds(1), new SplitKeySettings(0, 65536, 128, 0, false), meters);
    }

    // The initial ACK precedes the timer for the ACK thread. Sample its actual session state.
    private static void measure(Client source, Client target, StandaloneSyncTaskRunner runner,
            SimpleMeterRegistry meters,
            int requested, boolean slow, Map<String, Object> row) throws Exception {
        var session = StandaloneSyncTaskRunner.class.getDeclaredField("source");
        session.setAccessible(true);
        var os = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        long cpu = os.getProcessCpuTime(), gc = gcMillis();
        long begin = System.nanoTime();
        runner.start();
        long next = System.nanoTime(), tick = next;
        long steady = Long.MAX_VALUE, end = Long.MAX_VALUE, cut = -1, initialGap = -1, finalGap = -1;
        int writes = 0, duringFull = 0, measured = 0;
        long peakSpool = 0, peakOutput = 0, peakHeap = 0, threads = 0, connections = 0;
        boolean delayed = false, measuring = false;
        while (true) {
            long now = System.nanoTime();
            assertTrue(now - begin < 30_000 * MS, "timeout, phase=" + runner.phase());
            assertFalse(List.of("FAILED", "BLOCKED", "LEASE_LOST").contains(runner.phase()), runner.phase());
            if (!measuring && now >= steady) {
                // Do not carry scheduling debt from the import into the measured interval.
                next = steady;
                measuring = true;
            }
            if (now >= next && now < end) {
                write(source, writes++);
                if (now >= steady && System.nanoTime() < end)
                    measured++;
                next += 1_000_000_000L / requested;
            }
            if (now < tick) {
                LockSupport.parkNanos(Math.min(tick, now < end ? next : tick) - System.nanoTime());
                continue;
            }
            tick = now + 10 * MS;
            var link = (SourceReplicationSession) session.get(runner);
            if (link != null && link.lastAckOffset() >= 0)
                row.putIfAbsent("ack_ms", (now - begin) / MS);
            if (meters.summary("sync_source_received_bytes").count() > 0)
                row.putIfAbsent("first_in_ms", (now - begin) / MS);
            long cursor = target.cursor();
            long offset = Long.parseLong(source.field("replication", "master_repl_offset"));
            // Use the non-blocking gauge. A synchronized spool read could throttle the load generator.
            peakSpool = Math.max(peakSpool, runner.observe(SyncFlowMetrics.Reading.SPOOL));
            peakOutput = Math.max(peakOutput, source.outputMemory());
            peakHeap = Math.max(peakHeap, ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
            threads = Math.max(threads, ManagementFactory.getThreadMXBean().getThreadCount());
            connections = Math.max(connections, source.clients() + target.clients());
            if (cursor < 0) {
                duringFull = writes;
                if (slow && !delayed && target.text("INFO", "commandstats").contains("cmdstat_restore:")) {
                    target.call("CLIENT", "PAUSE", "600", "WRITE");
                    delayed = true;
                }
                continue;
            }
            if (steady == Long.MAX_VALUE) {
                row.put("checkpoint_ms", (now - begin) / MS);
                steady = now + 600 * MS;
                end = steady + WINDOW;
            }
            if (now >= steady && initialGap < 0)
                initialGap = Math.max(0, offset - cursor);
            if (now >= end && cut < 0) {
                cut = offset;
                finalGap = Math.max(0, cut - cursor);
            }
            if (cut >= 0 && cursor >= cut)
                break;
        }
        long stop = System.nanoTime();
        row.put("full_writes", duringFull);
        row.put("total_writes", writes);
        row.put("actual_ops", measured * 1000.0 * MS / WINDOW);
        row.put("gap_start", initialGap);
        row.put("gap_end", finalGap);
        row.put("gap_per_s", (finalGap - initialGap) * 1000 * MS / WINDOW);
        row.put("drain_ms", (stop - end) / MS);
        row.put("confirmed_ops", Math.round(writes * 1_000_000_000.0 / (stop - begin)));
        row.put("peak_spool", peakSpool);
        row.put("peak_omem", peakOutput);
        row.put("cpu_ms", (os.getProcessCpuTime() - cpu) / MS);
        row.put("gc_ms", gcMillis() - gc);
        row.put("heap", peakHeap);
        row.put("threads", threads);
        row.put("connections", connections);
        row.put("cut", cut);
        row.put("gap_drained", Math.max(0, cut - target.cursor()));
        long resync = Long.parseLong(source.field("stats", "sync_full")) - 1
                + Long.parseLong(source.field("stats", "sync_partial_ok"));
        row.put("resyncs", resync);
        assertEquals(0, resync);
        assertEquals(1, Long.parseLong(source.field("replication", "connected_slaves")));
        assertEquals(slow, delayed);
        assertTrue(duringFull > 0 && initialGap >= 0 && cut > 0);
        assertTrue(row.containsKey("ack_ms") && row.containsKey("first_in_ms"));
    }

    private static long gcMillis() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream().mapToLong(g -> g.getCollectionTime()).sum();
    }

    private static final String PAYLOAD;
    static {
        byte[] data = new byte[6144];
        new Random(901).nextBytes(data);
        PAYLOAD = Base64.getEncoder().encodeToString(data);
    }

    private static void write(Client source, int index) throws IOException {
        source.call("SET", "live-" + (index % 64), index + PAYLOAD);
    }

    private static void verify(Client source, Client target, Map<String, Object> row) throws IOException {
        long count = source.number("DBSIZE");
        assertEquals(KEYS + 64, count);
        var names = (RespValue.Array) target.call("KEYS", "*");
        assertEquals(count, names.values().stream()
                .filter(v -> !ascii(v).startsWith("__redis_ops_sync_")).count());
        for (int i = 0; i < count; i++) {
            String key = i < KEYS ? "seed-" + i : "live-" + (i - KEYS);
            assertEquals(new RespValue.Simple("string"), target.call("TYPE", key));
            var expected = (RespValue.Bulk) source.call("GET", key);
            var actual = (RespValue.Bulk) target.call("GET", key);
            assertTrue(Arrays.equals(expected.value(), actual.value()), "payload mismatch");
            assertEquals(source.number("PEXPIRETIME", key), target.number("PEXPIRETIME", key));
        }
        row.put("verified", count);
    }

    private static void io(Recording recording, Path logs, String mode, Map<String, Object> row) throws IOException {
        Path file = logs.resolveSibling(logs.getFileName() + ".jfr");
        recording.dump(file);
        long read = 0, written = 0, snapshot = 0, queue = 0;
        try (var events = new RecordingFile(file)) {
            while (events.hasMoreEvents()) {
                var e = events.readEvent();
                String name = e.getEventType().getName();
                if (!name.equals("jdk.FileRead") && !name.equals("jdk.FileWrite"))
                    continue;
                String path = e.getString("path");
                if (path == null || !Path.of(path).startsWith(logs))
                    continue;
                if (name.equals("jdk.FileRead")) {
                    read += e.getLong("bytesRead");
                } else {
                    long n = e.getLong("bytesWritten");
                    written += n;
                    if (path.contains("full.rdb"))
                        snapshot += n;
                    if (path.contains("commands-"))
                        queue += n;
                }
            }
        } finally {
            Files.deleteIfExists(file);
        }
        assertEquals(mode.equals("SPOOL"), snapshot > 0, "unexpected RDB writes");
        assertEquals(!mode.equals("MEMORY"), queue > 0, "unexpected incremental writes");
        row.put("io_read", read);
        row.put("io_written", written);
        row.put("rdb_written", snapshot);
        row.put("queue_written", queue);
    }

    private static String ascii(RespValue v) {
        return new String(((RespValue.Bulk) v).value(), StandardCharsets.US_ASCII);
    }

    private record Node(Process process, int port, String secret) implements AutoCloseable {
        static Node start(Path root) throws Exception {
            Path dir = Files.createTempDirectory(root, "redis-");
            int port;
            try (var socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
                port = socket.getLocalPort();
            }
            String secret = UUID.randomUUID().toString();
            Process process = new ProcessBuilder("redis-server", "-").directory(dir.toFile())
                    .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
            var node = new Node(process, port, secret);
            try {
                try (var config = process.getOutputStream()) {
                    config.write(("bind 127.0.0.1\nport " + port + "\nrequirepass " + secret
                            + "\nsave \"\"\nappendonly no\nrepl-diskless-sync yes\nrepl-diskless-sync-delay 0"
                            + "\nrepl-backlog-size 64mb\nmaxmemory 256mb\nmaxmemory-policy noeviction\n")
                            .getBytes(StandardCharsets.US_ASCII));
                }
                for (int tries = 0; tries < 150 && process.isAlive(); tries++) {
                    try (var c = node.client()) {
                        assertEquals(process.pid(), Long.parseLong(c.field("server", "process_id")));
                        return node;
                    } catch (java.net.ConnectException waiting) {
                        Thread.sleep(20);
                    }
                }
                throw new IOException("temporary Redis did not start");
            } catch (Throwable failure) {
                node.close();
                throw failure;
            }
        }

        Client client() throws IOException {
            return new Client(port, secret);
        }

        @Override
        public String toString() {
            return "temporary Redis on port " + port;
        }

        WorkerRedisConnectionProfile profile(long id) {
            return new WorkerRedisConnectionProfile(id, WorkerClusterMode.STANDALONE,
                    List.of("127.0.0.1:" + port), null, null, "PASSWORD", secret.toCharArray());
        }

        @Override
        public void close() throws InterruptedException {
            process.destroy();
            if (!process.waitFor(2, TimeUnit.SECONDS))
                process.destroyForcibly().waitFor();
        }
    }

    private static final class Client implements AutoCloseable {
        private final Socket socket;
        private final RespCodec codec;

        Client(int port, String secret) throws IOException {
            socket = new Socket("127.0.0.1", port);
            socket.setSoTimeout(5000);
            socket.setTcpNoDelay(true);
            codec = new RespCodec(new BufferedInputStream(socket.getInputStream()),
                    new BufferedOutputStream(socket.getOutputStream()));
            call("AUTH", secret);
        }

        RespValue call(String... args) throws IOException {
            codec.writeCommand(args);
            RespValue result = codec.read();
            if (result instanceof RespValue.Error)
                throw new IOException("fixture command failed: " + args[0]);
            return result;
        }

        long number(String... args) throws IOException {
            return ((RespValue.IntegerValue) call(args)).value();
        }

        String text(String... args) throws IOException {
            return ascii(call(args));
        }

        String field(String section, String name) throws IOException {
            return text("INFO", section).lines().filter(s -> s.startsWith(name + ":"))
                    .findFirst().orElseThrow().substring(name.length() + 1);
        }

        long clients() throws IOException {
            return Long.parseLong(field("clients", "connected_clients"));
        }

        long outputMemory() throws IOException {
            return Arrays.stream(text("CLIENT", "LIST", "TYPE", "REPLICA").split("\\s+"))
                    .filter(s -> s.startsWith("omem=")).mapToLong(s -> Long.parseLong(s.substring(5))).sum();
        }

        long cursor() throws IOException {
            RespValue v = call("GET", CHECKPOINT);
            return v instanceof RespValue.Bulk b ? TargetCheckpoint.decode(b.value()).appliedOffset() : -1;
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
