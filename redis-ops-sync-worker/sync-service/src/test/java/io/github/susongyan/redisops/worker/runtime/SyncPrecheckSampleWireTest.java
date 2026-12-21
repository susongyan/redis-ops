package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The wire of the precheck source sample (design doc §5.4, 2026-12-21): the probe is a pipelined
 * {@code TYPE} + {@code MEMORY USAGE key SAMPLES 5}, an estimate instead of the exact O(N) walk that
 * ran the precheck to minutes on production data, and the per-node budget is what ends the SCAN
 * walk. The source is a loopback socket that answers SCAN, TYPE and MEMORY USAGE and records every
 * command it receives.
 */
class SyncPrecheckSampleWireTest {
    private static final long MAX_RESTORE = 8192;
    private static final long HARD_CAP = 65536;

    @TempDir
    Path data;

    private final WorkerAssetReadPort assets = mock(WorkerAssetReadPort.class);
    private final RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);

    /** No downgrade: a stream is an ordinary key, nothing of the stream note. */
    private static final SyncPrecheckExecutor.VersionVerdict SAME_VERSION = new SyncPrecheckExecutor.VersionVerdict("",
            false, false, "5.0.14", "7.0.10");

    @Test
    @SuppressWarnings("unchecked")
    void aBudgetOfFiveHundredEndsTheWalkAfterOnePageAndProbesWithAnEstimate() throws Exception {
        // The first page alone overshoots the budget, and its cursor is not finished.
        try (SourceRedis source = new SourceRedis(600, 500)) {
            Map<String, Object> entry = sampleEntry(executor(500, source));
            assertEquals("PASSED", entry.get("status"), entry.toString());
            assertEquals(Map.of("nodes", 1, "scannedKeys", 600L, "inScopeKeys", 600L, "budgetPerNode", 500),
                    entry.get("sample"));
            assertTrue(((String) entry.get("message")).contains("MEMORY USAGE SAMPLES 5 为内存估算"),
                    (String) entry.get("message"));
            assertEquals(List.of(List.of("SCAN", "0", "COUNT", "1000")), source.scans(),
                    "the walk ends on the first page past the budget");

            List<List<String>> commands = source.recorded();
            assertEquals(List.of("SELECT", "0"), commands.get(0));
            List<List<String>> probes = commands.subList(2, commands.size());
            assertEquals(1200, probes.size(), "one TYPE and one MEMORY USAGE per key");
            for (int i = 0; i < 600; i++) {
                String key = "k" + i;
                assertEquals(List.of("TYPE", key), probes.get(2 * i));
                assertEquals(List.of("MEMORY", "USAGE", key, "SAMPLES", "5"), probes.get(2 * i + 1));
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void aPageShortOfTheBudgetWalksOnUntilTheCursorEnds() throws Exception {
        // 600 keys in the first page, 500 more in the last: a budget of 1000 takes both.
        try (SourceRedis source = new SourceRedis(600, 500)) {
            Map<String, Object> entry = sampleEntry(executor(1000, source));
            assertEquals(Map.of("nodes", 1, "scannedKeys", 1100L, "inScopeKeys", 1100L, "budgetPerNode", 1000),
                    entry.get("sample"));
            assertEquals(List.of(List.of("SCAN", "0", "COUNT", "1000"), List.of("SCAN", "7", "COUNT", "1000")),
                    source.scans());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void aSmallSourceIsReadWholeWithinItsBudget() throws Exception {
        try (SourceRedis source = new SourceRedis(3, 0)) {
            Map<String, Object> entry = sampleEntry(executor(500, source));
            assertEquals(Map.of("nodes", 1, "scannedKeys", 3L, "inScopeKeys", 3L, "budgetPerNode", 500),
                    entry.get("sample"));
            assertEquals(List.of(List.of("SCAN", "0", "COUNT", "1000")), source.scans());
        }
    }

    private SyncPrecheckExecutor executor(int sampleKeys, SourceRedis source) throws IOException {
        when(endpoints.resolvePrimary(any())).thenReturn(source.endpoint());
        var split = new SplitKeySettingsConfig(MAX_RESTORE, 4096, 8, 4 * 1024 * 1024L, HARD_CAP, 0, "FAIL",
                sampleKeys);
        return new SyncPrecheckExecutor(assets, id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + source.port()), null, null, "NONE", null),
                null, null, null, new ObjectMapper(), endpoints, split, data, 1024, 30000, false,
                new MemoryInboxConfig(0, MemoryInboxSettings.DEFAULT_SWITCH_BYTES,
                        MemoryInboxSettings.DEFAULT_PARK_MILLIS));
    }

    private static WorkerSyncTask task() {
        Instant now = Instant.now();
        return new WorkerSyncTask(1L, "SYNC", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]",
                "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}", "PRESERVE", 50000, 100000000, 1048576, 4, 8,
                8, "SPOOL", "START", true, "test", null, "epoch", null, null, 0, now, now, null);
    }

    private static Map<String, Object> sampleEntry(SyncPrecheckExecutor executor) throws Exception {
        List<Map<String, Object>> checks = new ArrayList<>();
        var method = SyncPrecheckExecutor.class.getDeclaredMethod("sourceKeySampleRisk", List.class,
                WorkerSyncTask.class, SyncPrecheckExecutor.VersionVerdict.class);
        method.setAccessible(true);
        method.invoke(executor, checks, task(), SAME_VERSION);
        return checks.get(0);
    }

    /**
     * A source whose keyspace is {@code firstPage} keys and then {@code lastPage} more (0 = the
     * first page ends the cursor), every key a string of 90 bytes. Records every command;
     * {@code +OK} to anything but SCAN, TYPE and MEMORY USAGE (the session's {@code SELECT}).
     */
    private static final class SourceRedis implements AutoCloseable {
        private final ServerSocket listener = new ServerSocket(0, 8, InetAddress.getLoopbackAddress());
        private final int firstPage;
        private final int lastPage;
        private final AtomicInteger scans = new AtomicInteger();
        private final ConcurrentLinkedQueue<List<String>> commands = new ConcurrentLinkedQueue<>();
        private final Thread worker;

        SourceRedis(int firstPage, int lastPage) throws IOException {
            this.firstPage = firstPage;
            this.lastPage = lastPage;
            worker = new Thread(this::serve, "precheck-sample-source");
            worker.setDaemon(true);
            worker.start();
        }

        int port() {
            return listener.getLocalPort();
        }

        RedisEndpoint endpoint() {
            return new RedisEndpoint("127.0.0.1", port());
        }

        List<List<String>> recorded() {
            return new ArrayList<>(commands);
        }

        /** The SCAN commands received, cursor and COUNT included. */
        List<List<String>> scans() {
            return recorded().stream().filter(args -> "SCAN".equalsIgnoreCase(args.get(0))).toList();
        }

        private void serve() {
            try {
                while (true) {
                    try (Socket socket = listener.accept()) {
                        socket.setSoTimeout(10_000);
                        socket.setTcpNoDelay(true);
                        var in = new BufferedInputStream(socket.getInputStream(), 64 * 1024);
                        OutputStream out = socket.getOutputStream();
                        var codec = new RespCodec(in, out);
                        while (true) {
                            List<byte[]> raw;
                            try {
                                raw = codec.readCommandArguments(16 * 1024 * 1024, 1_000_000);
                            } catch (EOFException end) {
                                break;
                            }
                            List<String> args = raw.stream()
                                    .map(arg -> new String(arg, StandardCharsets.US_ASCII)).toList();
                            commands.add(args);
                            out.write(reply(args).getBytes(StandardCharsets.US_ASCII));
                            out.flush();
                        }
                    }
                }
            } catch (IOException endsWithTheClose) {
                // The test closed the listener.
            }
        }

        private String reply(List<String> args) {
            String name = args.get(0);
            if ("SCAN".equalsIgnoreCase(name)) {
                int page = scans.getAndIncrement();
                boolean more = page == 0 && lastPage > 0;
                int count = page == 0 ? firstPage : page == 1 ? lastPage : 0;
                int from = page == 0 ? 0 : firstPage;
                String cursor = more ? "7" : "0";
                StringBuilder reply = new StringBuilder("*2\r\n$").append(cursor.length()).append("\r\n")
                        .append(cursor).append("\r\n*").append(count).append("\r\n");
                for (int i = 0; i < count; i++) {
                    String key = "k" + (from + i);
                    reply.append("$").append(key.length()).append("\r\n").append(key).append("\r\n");
                }
                return reply.toString();
            }
            if ("TYPE".equalsIgnoreCase(name))
                return "+string\r\n";
            if ("MEMORY".equalsIgnoreCase(name))
                return ":90\r\n";
            return "+OK\r\n";
        }

        @Override
        public void close() throws IOException {
            listener.close();
        }
    }
}
