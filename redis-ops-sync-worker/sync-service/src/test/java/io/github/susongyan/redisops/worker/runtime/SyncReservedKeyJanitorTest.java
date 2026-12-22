package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class SyncReservedKeyJanitorTest {
    private static final String ENDPOINT_ENV = "SYNC_JANITOR_TEST_STANDALONE";
    private static final List<SyncContractStatus> TERMINAL = List.of(SyncContractStatus.FINISHED,
            SyncContractStatus.CANCELLED, SyncContractStatus.FAILED);

    @Test
    void leavesATaskThatHasNotEndedAlone() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        WorkerRedisConnectionProfilePort profiles = mock(WorkerRedisConnectionProfilePort.class);
        RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
        SyncReservedKeyJanitor janitor = new SyncReservedKeyJanitor(service, profiles, endpoints, 1_000, 1_000);
        for (SyncContractStatus status : SyncContractStatus.values()) {
            if (TERMINAL.contains(status))
                continue;
            when(service.get(1)).thenReturn(task(status));
            assertEquals(0, janitor.purgeIfTerminal(1), status.name());
        }
        verifyNoInteractions(profiles, endpoints);
    }

    @Test
    void ignoresATaskWhoseRowIsGone() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        WorkerRedisConnectionProfilePort profiles = mock(WorkerRedisConnectionProfilePort.class);
        RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
        when(service.get(1)).thenThrow(new IllegalArgumentException("sync task not found: 1"));
        SyncReservedKeyJanitor janitor = new SyncReservedKeyJanitor(service, profiles, endpoints, 1_000, 1_000);

        assertEquals(0, janitor.purgeIfTerminal(1));

        verifyNoInteractions(profiles, endpoints);
    }

    @Test
    void everyTerminalStatusTriggersThePurgeAndAnUnreachableTargetOnlyLogs() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        WorkerRedisConnectionProfilePort profiles = mock(WorkerRedisConnectionProfilePort.class);
        RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
        when(profiles.get(22)).thenThrow(new IllegalStateException("cluster asset is missing"));
        SyncReservedKeyJanitor janitor = new SyncReservedKeyJanitor(service, profiles, endpoints, 1_000, 1_000);
        for (SyncContractStatus status : TERMINAL) {
            when(service.get(1)).thenReturn(task(status));
            assertEquals(0, janitor.purgeIfTerminal(1), status.name());
        }

        verify(profiles, times(3)).get(22);
        verify(service, never()).appendEngineEvent(anyLong(), any(), any());
    }

    @Test
    void standaloneTargetSendsNoDeleteIfTheLeaseIsRevokedWhileScanning() throws Exception {
        try (var pool = Executors.newSingleThreadExecutor();
                var server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            server.setSoTimeout(5_000);
            var endpoint = new RedisEndpoint("127.0.0.1", server.getLocalPort());
            var timeout = Duration.ofSeconds(5);
            var lease = new LeaseGuard(Duration.ZERO);
            lease.grant(Duration.ofSeconds(30));
            var result = pool.submit(() -> {
                try (var session = new TargetCommandSession(profile(WorkerClusterMode.STANDALONE, endpoint.address()),
                        endpoint, 0, 1L, timeout, timeout)) {
                    return session.deleteOwnReservedKeys(lease);
                }
            });
            try (var peer = server.accept()) {
                peer.setSoTimeout(5_000);
                var codec = new RespCodec(peer.getInputStream(), peer.getOutputStream());
                assertEquals("SELECT", string(codec.readCommandArguments(1024, 2).get(0)));
                peer.getOutputStream().write("+OK\r\n".getBytes(StandardCharsets.US_ASCII));
                assertEquals("SCAN", string(codec.readCommandArguments(1024, 6).get(0)));
                lease.revoke();
                replyScan(peer, "__redis_ops_sync_fence__:{1}:standalone".getBytes(StandardCharsets.US_ASCII));
                assertEquals(-1, peer.getInputStream().read());
            }
            var failure = assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
            assertInstanceOf(LeaseGuard.LeaseLostException.class, failure.getCause());
        }
    }

    @Test
    void freshStartScansDistinctMastersTogetherThenDeletesOnlyTheirOwnKeysInOrder() throws Exception {
        exerciseFreshStart(false, false);
    }

    @Test
    void aFailedMasterScanStopsFreshStartBeforeAnyDelete() throws Exception {
        exerciseFreshStart(true, false);
    }

    @Test
    void losingTheLeaseDuringScansStopsFreshStartBeforeAnyDelete() throws Exception {
        exerciseFreshStart(false, true);
    }

    private static void exerciseFreshStart(boolean failSecondScan, boolean revokeDuringScan) throws Exception {
        var loopback = InetAddress.getByName("127.0.0.1");
        try (var pool = Executors.newSingleThreadExecutor();
                var first = new ServerSocket(0, 4, loopback);
                var second = new ServerSocket(0, 4, loopback)) {
            first.setSoTimeout(5_000);
            second.setSoTimeout(5_000);
            var a = new RedisEndpoint("127.0.0.1", first.getLocalPort());
            var b = new RedisEndpoint("127.0.0.1", second.getLocalPort());
            var resolver = mock(RedisDataEndpointResolver.class);
            when(resolver.resolveClusterMasters(any())).thenReturn(List.of(
                    new RedisDataEndpointResolver.ClusterMaster(a, "a", 0, 4999),
                    new RedisDataEndpointResolver.ClusterMaster(b, "b", 5000, 9999),
                    new RedisDataEndpointResolver.ClusterMaster(a, "a", 10000, 16383)));
            var timeout = Duration.ofSeconds(5);
            LeaseGuard lease = new LeaseGuard(Duration.ZERO);
            lease.grant(Duration.ofSeconds(30));
            var result = pool.submit(() -> SyncReservedKeyJanitor.deleteOwnReservedKeys(
                    profile(WorkerClusterMode.CLUSTER, a.address()), task(SyncContractStatus.STARTING),
                    resolver, timeout, timeout, lease));
            byte[] firstKey = ClusterSlotKeyspace.cursor(1L, "master-a", 0);
            byte[] secondKey = ClusterSlotKeyspace.cursor(1L, "master-b", 5000);
            // Require both SCAN commands before answering either one.
            try (Socket left = first.accept(); Socket right = second.accept()) {
                for (Socket peer : List.of(left, right)) {
                    peer.setSoTimeout(5_000);
                    var codec = new RespCodec(peer.getInputStream(), peer.getOutputStream());
                    assertEquals("SCAN", string(codec.readCommandArguments(1024, 6).get(0)));
                }
                if (revokeDuringScan)
                    lease.revoke();
                replyScan(left, firstKey);
                if (failSecondScan)
                    right.getOutputStream().write("-ERR scan failed\r\n".getBytes(StandardCharsets.US_ASCII));
                else
                    replyScan(right, secondKey);
            }
            if (revokeDuringScan) {
                var failure = assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
                assertInstanceOf(LeaseGuard.LeaseLostException.class, failure.getCause());
                return;
            }
            if (failSecondScan) {
                var failure = assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
                assertInstanceOf(RespProtocolException.class, failure.getCause());
                return;
            }
            replyDelete(first, firstKey);
            replyDelete(second, secondKey);
            assertEquals(2L, result.get(5, TimeUnit.SECONDS));
        }
    }

    private static void replyScan(Socket peer, byte[] ownKey) throws IOException {
        peer.getOutputStream().write("*2\r\n$1\r\n0\r\n".getBytes(StandardCharsets.US_ASCII));
        new RespCodec(peer.getInputStream(), peer.getOutputStream())
                .writeCommand(ownKey, ClusterSlotKeyspace.cursor(2L, "other", 0));
    }

    private static void replyDelete(ServerSocket node, byte[] expected) throws IOException {
        try (Socket peer = node.accept()) {
            peer.setSoTimeout(5_000);
            var command = new RespCodec(peer.getInputStream(), peer.getOutputStream()).readCommandArguments(1024, 2);
            assertEquals("DEL", string(command.get(0)));
            assertTrue(java.util.Arrays.equals(expected, command.get(1)));
            peer.getOutputStream().write(":1\r\n".getBytes(StandardCharsets.US_ASCII));
            assertEquals(-1, peer.getInputStream().read());
        }
    }

    @Test
    void removesOnlyTheTasksOwnKeysFromAStandaloneTarget() throws Exception {
        String endpoint = System.getenv(ENDPOINT_ENV);
        Assumptions.assumeTrue(endpoint != null && endpoint.startsWith("127.0.0.1:"));
        long own = randomTaskId();
        long other = own + 1;
        String channel = "standalone";
        List<String> ownKeys = List.of(
                "__redis_ops_sync_ckpt__:{" + own + "}:" + channel,
                "__redis_ops_sync_fence__:{" + own + "}:" + channel,
                "__redis_ops_sync_cursor__:{" + own + "}:" + channel,
                "__redis_ops_sync_hb__:{" + own + "}:" + channel,
                "__redis_ops_sync_full_progress__:{" + own + "}:" + channel + ":0");
        List<String> foreignKeys = List.of(
                "__redis_ops_sync_ckpt__:{" + other + "}:" + channel,
                "__redis_ops_sync_fence__:{" + other + "}:" + channel,
                "janitor-fixture:" + UUID.randomUUID());
        try {
            for (String key : ownKeys)
                exec(endpoint, "SET", key, "x");
            exec(endpoint, "SET", ownKeys.get(3), "1", "PX", "60000");
            for (String key : foreignKeys)
                exec(endpoint, "SET", key, "x");
            WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
            WorkerRedisConnectionProfilePort profiles = mock(WorkerRedisConnectionProfilePort.class);
            RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
            when(service.get(own)).thenReturn(task(own, SyncContractStatus.FAILED));
            when(profiles.get(22)).thenAnswer(invocation -> profile(WorkerClusterMode.STANDALONE, endpoint));
            when(endpoints.resolvePrimary(any())).thenReturn(RedisEndpoint.parse(endpoint));
            SyncReservedKeyJanitor janitor = new SyncReservedKeyJanitor(service, profiles, endpoints, 2_000, 5_000);

            long removed = janitor.purgeIfTerminal(own);

            assertEquals(ownKeys.size(), removed);
            for (String key : ownKeys)
                assertFalse(exists(endpoint, key), key + " should be gone");
            for (String key : foreignKeys)
                assertTrue(exists(endpoint, key), key + " must stay");
            verify(service).appendEngineEvent(eq(own), eq("TARGET_RESERVED_KEYS_PURGED count=" + ownKeys.size()),
                    eq("sync:janitor"));
            // Nothing left to remove: no second event.
            assertEquals(0, janitor.purgeIfTerminal(own));
            verify(service, times(1)).appendEngineEvent(anyLong(), any(), any());
        } finally {
            List<String> leftovers = new ArrayList<>(ownKeys);
            leftovers.addAll(foreignKeys);
            exec(endpoint, "DEL", leftovers.toArray(String[]::new));
        }
    }

    @Test
    void removesTheTasksOwnKeysFromEveryClusterMaster() throws Exception {
        String endpoint = System.getenv(ENDPOINT_ENV);
        Assumptions.assumeTrue(endpoint != null && endpoint.startsWith("127.0.0.1:"));
        long own = randomTaskId();
        long other = own + 1;
        String channel = "master-abc";
        // Cluster layout, a few slots: the keys an attempt leaves behind — full progress on every
        // slot, fence and cursor on the anchor only (ADR-040 §1) — and, on every slot, the heartbeat
        // key of a worker before ADR-043, which is still the task's own.
        List<byte[]> ownKeys = new ArrayList<>();
        for (int slot : new int[]{0, 1, 5461, 10923, 16382}) {
            ownKeys.add(ClusterSlotKeyspace.heartbeat(own, channel, slot));
            ownKeys.add(ClusterSlotKeyspace.fullProgress(own, channel, slot, 0));
        }
        ownKeys.add(ClusterSlotKeyspace.fence(own, channel, 0));
        ownKeys.add(ClusterSlotKeyspace.cursor(own, channel, 0));
        List<byte[]> foreignKeys = List.of(
                ClusterSlotKeyspace.fence(other, channel, 0),
                ClusterSlotKeyspace.cursor(other, channel, 5461),
                ("janitor-fixture:" + UUID.randomUUID()).getBytes(StandardCharsets.US_ASCII));
        try {
            for (byte[] key : ownKeys)
                exec(endpoint, "SET", string(key), "x");
            for (byte[] key : foreignKeys)
                exec(endpoint, "SET", string(key), "x");
            WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
            WorkerRedisConnectionProfilePort profiles = mock(WorkerRedisConnectionProfilePort.class);
            RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
            when(service.get(own)).thenReturn(task(own, SyncContractStatus.CANCELLED));
            when(profiles.get(22)).thenAnswer(invocation -> profile(WorkerClusterMode.CLUSTER, endpoint));
            when(endpoints.resolveClusterMasters(any())).thenReturn(List.of(
                    new RedisDataEndpointResolver.ClusterMaster(RedisEndpoint.parse(endpoint), "node", 0, 16383)));
            SyncReservedKeyJanitor janitor = new SyncReservedKeyJanitor(service, profiles, endpoints, 2_000, 5_000);

            long removed = janitor.purgeIfTerminal(own);

            assertEquals(ownKeys.size(), removed);
            for (byte[] key : ownKeys)
                assertFalse(exists(endpoint, string(key)), string(key) + " should be gone");
            for (byte[] key : foreignKeys)
                assertTrue(exists(endpoint, string(key)), string(key) + " must stay");
            verify(service).appendEngineEvent(eq(own), eq("TARGET_RESERVED_KEYS_PURGED count=" + ownKeys.size()),
                    eq("sync:janitor"));
        } finally {
            List<String> leftovers = new ArrayList<>(ownKeys.stream().map(SyncReservedKeyJanitorTest::string).toList());
            leftovers.addAll(foreignKeys.stream().map(SyncReservedKeyJanitorTest::string).toList());
            exec(endpoint, "DEL", leftovers.toArray(String[]::new));
        }
    }

    private static long randomTaskId() {
        return Math.abs(UUID.randomUUID().getMostSignificantBits() % 1_000_000_000L) + 1_000_000L;
    }

    private static String string(byte[] key) {
        return new String(key, StandardCharsets.US_ASCII);
    }

    private static WorkerSyncTask task(SyncContractStatus status) {
        return task(1, status);
    }

    private static WorkerSyncTask task(long id, SyncContractStatus status) {
        Instant now = Instant.now();
        return new WorkerSyncTask(id, "SYNC-T", null, 11, 22, "ADHOC", "FULL_AND_INCREMENTAL", status,
                "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{}", "FLUSH", 50_000, 100_000_000, 1024 * 1024, 4, 100, 100,
                "SPOOL",
                "START", true, "fence", null, "epoch", null, null, 0, now, now, null);
    }

    private static WorkerRedisConnectionProfile profile(WorkerClusterMode mode, String endpoint) {
        return new WorkerRedisConnectionProfile(22, mode, List.of(endpoint), null, null, "NONE", null);
    }

    private static boolean exists(String endpoint, String key) throws IOException {
        RespValue response = exec(endpoint, "EXISTS", key);
        return response instanceof RespValue.IntegerValue value && value.value() == 1;
    }

    private static RespValue exec(String endpoint, String... arguments) throws IOException {
        RedisEndpoint parsed = RedisEndpoint.parse(endpoint);
        try (Socket socket = new Socket()) {
            socket.connect(new java.net.InetSocketAddress(parsed.host(), parsed.port()), 2_000);
            socket.setSoTimeout(5_000);
            RespCodec codec = new RespCodec(new BufferedInputStream(socket.getInputStream()),
                    new BufferedOutputStream(socket.getOutputStream()));
            codec.writeCommand(arguments);
            codec.flush();
            return codec.read();
        }
    }

    private static RespValue exec(String endpoint, String command, String[] arguments) throws IOException {
        String[] all = new String[arguments.length + 1];
        all[0] = command;
        System.arraycopy(arguments, 0, all, 1, arguments.length);
        return exec(endpoint, all);
    }
}
