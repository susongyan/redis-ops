package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterView;
import io.github.susongyan.redisops.worker.domain.WorkerSyncPrecheckReport;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.SocketException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SyncPrecheckExecutorTest {
    private static final String STALE = "__redis_ops_sync_fence__:{2}:old";
    private final WorkerSyncStatePort state = mock(WorkerSyncStatePort.class);
    private final RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
    private final AtomicInteger scans = new AtomicInteger();
    private final AtomicInteger deletes = new AtomicInteger();
    private long segment = 1024;
    private String evalReply = ":1\r\n";
    @TempDir
    Path data;

    @Test
    void missingMetadataPermissionFailsBeforeCleanup() throws Exception {
        evalReply = "-NOPERM EVAL denied\r\n";
        var report = check(List.of(STALE), () -> true);
        assertEquals("FAILED", report.status());
        assertTrue(report.reportJson().contains("EVAL"));
        assertEquals(0, deletes.get());
        assertEquals(0, scans.get());
    }

    @Test
    void anExpiredJobCannotStartProbing() {
        assertThrows(CancellationException.class, () -> check(List.of(STALE), () -> false));
        verifyNoInteractions(endpoints, state);
    }

    @Test
    void lossDuringTheScanCancelsCleanup() {
        assertThrows(CancellationException.class, () -> check(List.of(STALE), () -> scans.get() == 0));
        assertEquals(1, scans.get());
        assertEquals(0, deletes.get());
        verify(state, never()).finishPrecheck(any(), any(), any());
    }

    @Test
    void aLostClaimStopsAtTheNextDeleteBatch() {
        var keys = IntStream.range(0, 1001).mapToObj(i -> STALE + i).toList();
        assertThrows(CancellationException.class, () -> check(keys, () -> deletes.get() == 0));
        assertEquals(1000, deletes.get());
        verify(state, never()).finishPrecheck(any(), any(), any());
    }

    @Test
    void liveOrUnattributedOwnersBlockAllCleanupIncludingEarlierStaleKeys() throws Exception {
        when(state.findTasks(List.of(3L))).thenReturn(List.of(task(3, SyncContractStatus.BLOCKED)));
        for (String conflict : List.of("__redis_ops_sync_cursor__:{3}:live", "__redis_ops_sync_unknown__:{4}")) {
            var report = check(List.of(STALE, conflict), () -> true);
            assertEquals("FAILED", report.status());
            assertTrue(report.reportJson().contains("target contains reserved keys"));
        }
        assertEquals(0, deletes.get());
    }

    @Test
    void aFailedPrerequisiteStillReportsConflictsWithoutDeletingAnything() throws Exception {
        segment = Long.MAX_VALUE;
        var report = check(List.of(STALE), () -> true);
        assertEquals("FAILED", report.status());
        assertTrue(report.reportJson().contains("cleanup skipped"));
        assertEquals(0, deletes.get());
    }

    @Test
    void anOwnerThatRevivesAfterTheScanPreventsDeletion() throws Exception {
        when(state.findTasks(List.of(2L))).thenReturn(List.of(task(2, SyncContractStatus.FAILED)))
                .thenReturn(List.of(task(2, SyncContractStatus.CHECKING)));
        var report = check(List.of(STALE), () -> true);
        assertEquals("FAILED", report.status());
        assertTrue(report.reportJson().contains("is active again"));
        assertEquals(0, deletes.get());
    }

    @Test
    void aValidJobCleansOnlyStaleForeignKeysAndReturnsAnUnpublishedReport() throws Exception {
        var report = check(List.of(STALE, "__redis_ops_sync_cursor__:{1}:ours"), () -> true);
        assertEquals("PASSED", report.status(), report.reportJson());
        assertTrue(report.reportJson().contains("sourceChannels=1"));
        assertTrue(report.reportJson().contains("highWaterBytesPerChannel="));
        assertTrue(report.reportJson().contains("check=ONE_SEGMENT_ONLY"));
        assertEquals(1, deletes.get());
        verify(state, never()).finishPrecheck(any(), any(), any());
    }

    private WorkerSyncPrecheckReport check(List<String> keys, BooleanSupplier current) throws Exception {
        try (var pool = Executors.newVirtualThreadPerTaskExecutor();
                var listener = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
            var node = new RedisEndpoint("127.0.0.1", listener.getLocalPort());
            when(endpoints.resolveClusterMasters(any()))
                    .thenReturn(List.of(new RedisDataEndpointResolver.ClusterMaster(node, "node", 0, 16383)));
            when(endpoints.readServerVersion(any(), any())).thenReturn("7.0.10");
            var executor = new SyncPrecheckExecutor(
                    id -> new WorkerClusterView(id, "test", WorkerClusterMode.CLUSTER, "7.0.10", "",
                            WorkerClusterStatus.ACTIVE),
                    id -> new WorkerRedisConnectionProfile(id, WorkerClusterMode.CLUSTER,
                            List.of(node.address()), null, null, "NONE", null),
                    cluster -> List.of(), state, new ObjectMapper(), endpoints,
                    new SplitKeySettingsConfig(0, 0, 128, 4194304, 0, 0, "FAIL", 0), data, segment, 2000, false);
            var server = pool.submit(() -> {
                serve(listener, keys);
                return null;
            });
            try {
                return executor.execute(task(1, SyncContractStatus.CHECKING), current);
            } finally {
                listener.close();
                server.get(5, TimeUnit.SECONDS);
            }
        }
    }

    private void serve(ServerSocket listener, List<String> keys) throws Exception {
        var page = new StringBuilder("*2\r\n$1\r\n0\r\n*" + keys.size() + "\r\n");
        for (String key : keys)
            page.append('$').append(key.length()).append("\r\n").append(key).append("\r\n");
        while (!listener.isClosed()) {
            try (var socket = listener.accept()) {
                socket.setSoTimeout(2000);
                socket.setTcpNoDelay(true);
                var out = socket.getOutputStream();
                var codec = new RespCodec(new BufferedInputStream(socket.getInputStream()), out);
                while (true) {
                    var args = codec.readCommandArguments(4096, 16);
                    String response = switch (new String(args.getFirst(), US_ASCII)) {
                        case "CONFIG" -> "-NOPERM unavailable\r\n";
                        case "INFO" -> "$0\r\n\r\n";
                        case "EVAL" -> evalReply;
                        case "COMMAND" -> "*0\r\n";
                        case "DBSIZE" -> ":0\r\n";
                        case "SCAN" -> {
                            scans.incrementAndGet();
                            yield page.toString();
                        }
                        case "DEL" -> {
                            assertTrue(new String(args.get(1), US_ASCII).startsWith(STALE));
                            deletes.incrementAndGet();
                            yield ":1\r\n";
                        }
                        default -> throw new AssertionError("unexpected precheck command");
                    };
                    out.write(response.getBytes(US_ASCII));
                }
            } catch (EOFException disconnected) {
                // Each independent probe closes its session.
            } catch (SocketException closed) {
                if (!listener.isClosed())
                    throw closed;
            }
        }
    }

    private static WorkerSyncTask task(long id, SyncContractStatus status) {
        return new WorkerSyncTask(id, "SYNC-" + id, null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                status, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{\"policyVersion\":\"v3\"}",
                "PRESERVE", 50000, 100000000, 1048576, 4, 8, 8, "SPOOL", "PRECHECK", true, "test", null,
                null, null, null, 0, Instant.EPOCH, Instant.EPOCH, null);
    }
}
