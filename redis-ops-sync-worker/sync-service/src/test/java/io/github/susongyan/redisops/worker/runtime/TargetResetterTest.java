package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.domain.WorkerClusterStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterView;
import io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class TargetResetterTest {

    @Test
    void losingTheFlushReplyDoesNotReconnectOrReplayTheCommand() throws Exception {
        var resetter = new TargetResetter(mock(WorkerAssetReadPort.class), mock(WorkerRedisConnectionProfilePort.class),
                mock(RedisDataEndpointResolver.class), 2, 0, 2);
        // Close the listener before the executor if the client fails to connect. Client startup
        // can include cold Lettuce initialization, so time the exchange only after accept().
        try (var executor = Executors.newVirtualThreadPerTaskExecutor();
                var listener = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"));
                var profile = new WorkerRedisConnectionProfile(22, WorkerClusterMode.STANDALONE,
                        List.of("127.0.0.1:" + listener.getLocalPort()), null, null, "NONE", null)) {
            var checks = new AtomicInteger();
            var read = executor.submit(() -> {
                try (var socket = listener.accept()) {
                    socket.setSoTimeout(5000);
                    var stream = socket.getOutputStream();
                    var codec = new RespCodec(socket.getInputStream(), stream);
                    while (true) {
                        var command = codec.readCommandArguments(4096, 16);
                        String verb = new String(command.getFirst(), StandardCharsets.US_ASCII);
                        if ("FLUSHDB".equals(verb))
                            return checks.get(); // The peer vanishes after reading the request.
                        String response = switch (verb) {
                            case "HELLO" -> "-ERR unknown command 'HELLO'";
                            case "CLIENT", "SELECT" -> "+OK";
                            case "PING" -> "+PONG";
                            case "DBSIZE" -> ":13";
                            default -> throw new AssertionError("Unexpected reset command");
                        };
                        stream.write((response + "\r\n").getBytes(StandardCharsets.US_ASCII));
                        stream.flush();
                    }
                }
            });
            var result = resetter.flushEndpoint(profile, "127.0.0.1", listener.getLocalPort(), 0,
                    checks::incrementAndGet);
            assertEquals(1, read.get(5, TimeUnit.SECONDS));
            assertFalse(result.success());
            assertTrue(result.error().contains("outcome unknown"), result.error());
            // The client is shut down. Any reconnect would already be queued in the accept backlog.
            listener.setSoTimeout(100);
            assertThrows(SocketTimeoutException.class, listener::accept);
        }
    }

    @Test
    void flushIsConfirmedOnlyByOkAndDoesNotLogAnUnexpectedReply() {
        assertTrue(TargetResetter.ResetResult.fromReply("target", 0, "OK").success());
        assertFalse(TargetResetter.ResetResult.fromReply("target", 0, null).success());
        var rejected = TargetResetter.ResetResult.fromReply("target", 0, "unexpected contents");
        assertFalse(rejected.success());
        assertEquals("FLUSHDB did not return OK", rejected.error());
    }

    @Test
    void flushTimeoutScalesWithKeyCountAndStaysBounded() {
        TargetResetter resetter = new TargetResetter(mock(WorkerAssetReadPort.class),
                mock(WorkerRedisConnectionProfilePort.class), mock(RedisDataEndpointResolver.class), 30, 60, 900);
        assertEquals(Duration.ofSeconds(30), resetter.flushTimeoutFor(0));
        assertEquals(Duration.ofSeconds(36), resetter.flushTimeoutFor(100_000));
        assertEquals(Duration.ofSeconds(90), resetter.flushTimeoutFor(1_000_000));
        assertEquals(Duration.ofSeconds(750), resetter.flushTimeoutFor(12_000_000));
        assertEquals(Duration.ofSeconds(900), resetter.flushTimeoutFor(1_000_000_000));
    }

    @Test
    void flushTimeoutNeverGoesBelowTheConfiguredBase() {
        TargetResetter resetter = new TargetResetter(mock(WorkerAssetReadPort.class),
                mock(WorkerRedisConnectionProfilePort.class), mock(RedisDataEndpointResolver.class), 30, 0, 900);
        assertEquals(Duration.ofSeconds(30), resetter.flushTimeoutFor(500_000_000));
    }

    @Test
    void clusterFlushResolvesLiveMastersDeduplicatesMultiRangeMastersAndUsesDbZero() throws Exception {
        WorkerAssetReadPort clusters = mock(WorkerAssetReadPort.class);
        RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
        when(clusters.get(22L)).thenReturn(new WorkerClusterView(22L, "target", WorkerClusterMode.CLUSTER, "7.0.10",
                "target", WorkerClusterStatus.ACTIVE));
        WorkerRedisConnectionProfilePort profiles = id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.CLUSTER, List.of("10.0.0.1:7001"), null, null, "NONE", null);
        when(endpoints.resolveClusterMasters(any())).thenReturn(List.of(
                new RedisDataEndpointResolver.ClusterMaster(new RedisEndpoint("10.0.0.1", 7001), "n1", 0, 5000),
                new RedisDataEndpointResolver.ClusterMaster(new RedisEndpoint("10.0.0.2", 7002), "n2", 5001, 10000),
                // Same master owns a second disjoint slot range: must be flushed only once.
                new RedisDataEndpointResolver.ClusterMaster(new RedisEndpoint("10.0.0.1", 7001), "n1", 10001, 16383)));

        List<String> flushed = new ArrayList<>();
        TargetResetter resetter = recordingResetter(clusters, profiles, endpoints, flushed);

        List<TargetResetter.ResetResult> results = flush(resetter, 22L, 3);
        assertEquals(List.of("10.0.0.1:7001/db0", "10.0.0.2:7002/db0"), flushed);
        assertEquals(2, results.size());
        assertTrue(results.stream().allMatch(TargetResetter.ResetResult::success));

        // Losing this claim stops the walk before the second master and keeps the first result.
        flushed.clear();
        results.clear();
        assertThrows(SyncRuntimeLeasedException.class, () -> resetter.flush(22L, 3, () -> {
            if (!results.isEmpty())
                throw new SyncRuntimeLeasedException();
        }, results::add));
        assertEquals(List.of("10.0.0.1:7001/db0"), flushed);
        assertEquals(1, results.size());
    }

    @Test
    void clusterFlushFailsClosedWhenLiveResolutionIsEmptyOrThrows() throws Exception {
        WorkerAssetReadPort clusters = mock(WorkerAssetReadPort.class);
        RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
        when(clusters.get(22L)).thenReturn(new WorkerClusterView(22L, "target", WorkerClusterMode.CLUSTER, "7.0.10",
                "target", WorkerClusterStatus.ACTIVE));
        WorkerRedisConnectionProfilePort profiles = id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.CLUSTER, List.of("10.0.0.1:7001"), null, null, "NONE", null);
        TargetResetter resetter = recordingResetter(clusters, profiles, endpoints, new ArrayList<>());

        when(endpoints.resolveClusterMasters(any())).thenReturn(List.of());
        IllegalStateException empty = assertThrows(IllegalStateException.class, () -> flush(resetter, 22L, 0));
        assertTrue(empty.getMessage().contains("no live master nodes"), empty.getMessage());

        when(endpoints.resolveClusterMasters(any())).thenThrow(new IOException("all seeds unreachable"));
        IllegalStateException ioError = assertThrows(IllegalStateException.class, () -> flush(resetter, 22L, 0));
        assertTrue(ioError.getMessage().contains("failed to resolve live target masters"), ioError.getMessage());
        assertInstanceOf(IOException.class, ioError.getCause());
    }

    @Test
    void sentinelAndStandaloneFlushResolveLivePrimaryAndFailClosedOnMissingSeeds() throws Exception {
        WorkerAssetReadPort clusters = mock(WorkerAssetReadPort.class);
        RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
        when(clusters.get(30L)).thenReturn(new WorkerClusterView(30L, "sentinel-target", WorkerClusterMode.SENTINEL,
                "7.0.10", "sentinel-target", WorkerClusterStatus.ACTIVE));
        when(clusters.get(31L)).thenReturn(new WorkerClusterView(31L, "standalone-target", WorkerClusterMode.STANDALONE,
                "7.0.10", "standalone-target", WorkerClusterStatus.ACTIVE));
        when(endpoints.resolvePrimary(any())).thenReturn(new RedisEndpoint("10.0.0.9", 6379));

        List<String> flushed = new ArrayList<>();
        TargetResetter sentinelResetter = recordingResetter(clusters, id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.SENTINEL, List.of("10.0.0.8:26379"), "mymaster", null, "NONE", null),
                endpoints, flushed);
        assertEquals(1, flush(sentinelResetter, 30L, 4).size());
        assertEquals(List.of("10.0.0.9:6379/db4"), flushed);

        TargetResetter emptySeedResetter = recordingResetter(clusters, id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.STANDALONE, List.of(), null, null, "NONE", null),
                endpoints, new ArrayList<>());
        IllegalStateException missingSeeds = assertThrows(IllegalStateException.class,
                () -> flush(emptySeedResetter, 31L, 0));
        assertTrue(missingSeeds.getMessage().contains("no configured seed endpoints"), missingSeeds.getMessage());
    }

    private static List<TargetResetter.ResetResult> flush(TargetResetter resetter, long clusterId, int database) {
        List<TargetResetter.ResetResult> results = new ArrayList<>();
        resetter.flush(clusterId, database, () -> {
        }, results::add);
        return results;
    }

    private static TargetResetter recordingResetter(WorkerAssetReadPort clusters,
            WorkerRedisConnectionProfilePort profiles, RedisDataEndpointResolver endpoints, List<String> flushed) {
        return new TargetResetter(clusters, profiles, endpoints, 30, 60, 900) {
            @Override
            ResetResult flushEndpoint(WorkerRedisConnectionProfile profile, String host, int port, int database,
                    Runnable checkLease) {
                checkLease.run();
                flushed.add(host + ":" + port + "/db" + database);
                return new ResetResult(host + ":" + port, database, true, null, Instant.now());
            }
        };
    }
}
