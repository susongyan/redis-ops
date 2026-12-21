package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * SOURCE_REPLICATION_BUFFER of the precheck (ADR-055): the source's {@code repl-backlog-size} against
 * the memory budget, for a MEMORY task only, a WARNING at the worst. The source is a loopback socket
 * that answers {@code CONFIG GET}, or a closed port.
 */
class SyncPrecheckReplicationBufferTest {
    private static final long MIB = 1024L * 1024;
    @TempDir
    java.nio.file.Path data;

    private final WorkerAssetReadPort clusters = mock(WorkerAssetReadPort.class);
    private final RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
    /** Closed local port: a session to it fails at once instead of hanging. */
    private final RedisEndpoint closed = new RedisEndpoint("127.0.0.1", 1);

    @Test
    void aSpoolTaskGetsNoEntryWhateverTheSourceSays() throws Exception {
        List<Map<String, Object>> checks = new ArrayList<>();
        executor(id -> {
            throw new IllegalStateException("the source is not even asked");
        },
                new MemoryInboxConfig(64L * MIB, MemoryInboxSettings.DEFAULT_SWITCH_BYTES,
                        MemoryInboxSettings.DEFAULT_PARK_MILLIS),
                endpoints)
                .sourceReplicationBufferRisk(checks, task("SPOOL"));
        assertTrue(checks.isEmpty());
    }

    @Test
    void aBacklogOfTheBudgetPassesAndASmallerOneWarnsWithoutFailing() throws Exception {
        try (SourceRedis source = new SourceRedis(16L * MIB)) {
            RedisDataEndpointResolver resolver = standalone(source.endpoint());
            List<Map<String, Object>> checks = new ArrayList<>();
            executor(id -> profile(id, source.port()), budget(16L * MIB), resolver)
                    .sourceReplicationBufferRisk(checks, task("MEMORY"));
            assertEquals(Map.of("name", "SOURCE_REPLICATION_BUFFER", "status", "PASSED", "message",
                    "repl-backlog-size min=16777216 over 1 source node(s) >= memory budget 16777216; it"
                            + " still has to cover the writes of a restart or a long pause on top"),
                    checks.get(0));

            checks = new ArrayList<>();
            executor(id -> profile(id, source.port()), budget(64L * MIB), resolver)
                    .sourceReplicationBufferRisk(checks, task("MEMORY"));
            assertEquals("SOURCE_REPLICATION_BUFFER", checks.get(0).get("name"));
            assertEquals("WARNING", checks.get(0).get("status"), "the backlog is the source's to raise");
            assertEquals("repl-backlog-size min=16777216 over 1 source node(s) < memory budget 67108864: a"
                    + " MEMORY task resumes from the applied offset, the source backlog must cover the pool"
                    + " lost at a crash and the writes until the restart; raise repl-backlog-size on the"
                    + " source or keep the task on SPOOL", checks.get(0).get("message"));
            assertEquals(2, source.configGets.get(), "read per precheck, never written to");
        }
    }

    @Test
    void anUnreadableSourceNodeCountsAsTheRedisDefaultAndIsSaidSo() throws Exception {
        List<Map<String, Object>> checks = new ArrayList<>();
        executor(id -> profile(id, closed.port()), budget(64L * MIB), standalone(closed))
                .sourceReplicationBufferRisk(checks, task("MEMORY"));
        assertEquals("WARNING", checks.get(0).get("status"));
        assertEquals("repl-backlog-size min=1048576 over 1 source node(s); 1 node(s) unreadable, assumed the"
                + " Redis default 1MB < memory budget 67108864: a MEMORY task resumes from the applied"
                + " offset, the source backlog must cover the pool lost at a crash and the writes until the"
                + " restart; raise repl-backlog-size on the source or keep the task on SPOOL",
                checks.get(0).get("message"));
    }

    @Test
    void aSourceWhoseNodesCannotBeListedLeavesTheBacklogUnknown() throws Exception {
        WorkerRedisConnectionProfilePort failing = id -> {
            throw new IllegalStateException("credentials");
        };
        List<Map<String, Object>> checks = new ArrayList<>();
        executor(failing, budget(64L * MIB), standalone(closed))
                .sourceReplicationBufferRisk(checks, task("MEMORY"));
        assertEquals("WARNING", checks.get(0).get("status"));
        String message = checks.get(0).get("message").toString();
        assertTrue(message.startsWith("repl-backlog-size min=unknown over 0 source node(s); the source nodes"
                + " could not be listed < memory budget 67108864:"), message);
    }

    @Test
    void aClusterSourceIsReadOnEveryMasterAndTheSmallestCounts() throws Exception {
        try (SourceRedis source = new SourceRedis(16L * MIB)) {
            // Two masters: one answers, one is closed - the default 1 MB of it is the smallest.
            when(endpoints.resolveClusterMasters(any())).thenReturn(List.of(
                    new RedisDataEndpointResolver.ClusterMaster(source.endpoint(), "m1", 0, 8191),
                    new RedisDataEndpointResolver.ClusterMaster(closed, "m2", 8192, 16383)));
            List<Map<String, Object>> checks = new ArrayList<>();
            executor(id -> new WorkerRedisConnectionProfile(id, WorkerClusterMode.CLUSTER,
                    List.of("127.0.0.1:" + source.port()), null, null, "NONE", null), budget(64L * MIB),
                    endpoints).sourceReplicationBufferRisk(checks, task("MEMORY"));
            assertEquals("WARNING", checks.get(0).get("status"));
            assertEquals("repl-backlog-size min=1048576 over 2 source node(s); 1 node(s) unreadable, assumed the"
                    + " Redis default 1MB < memory budget 67108864: a MEMORY task resumes from the applied"
                    + " offset, the source backlog must cover the pool lost at a crash and the writes until the"
                    + " restart; raise repl-backlog-size on the source or keep the task on SPOOL",
                    checks.get(0).get("message"));
            assertEquals(1, source.configGets.get());
        }
    }

    private RedisDataEndpointResolver standalone(RedisEndpoint source) throws IOException {
        when(endpoints.resolvePrimary(any())).thenReturn(source);
        return endpoints;
    }

    private static MemoryInboxConfig budget(long bytes) {
        return new MemoryInboxConfig(bytes, MemoryInboxSettings.DEFAULT_SWITCH_BYTES,
                MemoryInboxSettings.DEFAULT_PARK_MILLIS);
    }

    private static WorkerRedisConnectionProfile profile(long id, int port) {
        return new WorkerRedisConnectionProfile(id, WorkerClusterMode.STANDALONE,
                List.of("127.0.0.1:" + port), null, null, "NONE", null);
    }

    private SyncPrecheckExecutor executor(WorkerRedisConnectionProfilePort profiles, MemoryInboxConfig memoryInbox,
            RedisDataEndpointResolver resolver) {
        return new SyncPrecheckExecutor(clusters, profiles, null, null, null, new ObjectMapper(), resolver,
                new SplitKeySettingsConfig(0, 0, 128, 4 * 1024 * 1024L, 0, 0, "FAIL", 5000), data, 1024,
                300000, false, memoryInbox);
    }

    private static WorkerSyncTask task(String bufferMode) {
        Instant now = Instant.now();
        return new WorkerSyncTask(1L, "SYNC", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{\"policyVersion\":\"v3\"}",
                "PRESERVE", 50000, 100000000, 1048576, 4, 8, 8, bufferMode, "START", true, "test", null, "epoch",
                null, null, 0, now, now, null);
    }

    /** A source that answers {@code CONFIG GET repl-backlog-size} with {@code backlogBytes} and nothing else. */
    private static final class SourceRedis implements AutoCloseable {
        private final ServerSocket listener = new ServerSocket(0, 8, InetAddress.getLoopbackAddress());
        private final long backlogBytes;
        final AtomicInteger configGets = new AtomicInteger();
        private final List<Throwable> failure = new ArrayList<>();
        private final Thread worker;

        SourceRedis(long backlogBytes) throws IOException {
            this.backlogBytes = backlogBytes;
            worker = new Thread(this::serve, "precheck-source");
            worker.setDaemon(true);
            worker.start();
        }

        int port() {
            return listener.getLocalPort();
        }

        RedisEndpoint endpoint() {
            return new RedisEndpoint("127.0.0.1", port());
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
                            List<byte[]> args;
                            try {
                                args = codec.readCommandArguments(16 * 1024 * 1024, 1_000_000);
                            } catch (EOFException end) {
                                break;
                            }
                            if ("CONFIG".equalsIgnoreCase(new String(args.get(0), StandardCharsets.US_ASCII))) {
                                configGets.incrementAndGet();
                                String value = Long.toString(backlogBytes);
                                out.write(("*2\r\n$17\r\nrepl-backlog-size\r\n$" + value.length() + "\r\n" + value
                                        + "\r\n").getBytes(StandardCharsets.US_ASCII));
                            } else {
                                out.write("+OK\r\n".getBytes(StandardCharsets.US_ASCII));
                            }
                            out.flush();
                        }
                    }
                }
            } catch (IOException endsWithTheClose) {
                if (!listener.isClosed())
                    failure.add(endsWithTheClose);
            }
        }

        @Override
        public void close() throws IOException {
            listener.close();
        }
    }
}
