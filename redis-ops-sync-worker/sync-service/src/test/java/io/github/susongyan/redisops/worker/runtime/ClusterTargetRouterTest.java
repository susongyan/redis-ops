package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RespCodec;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ClusterTargetRouterTest {
    @Test
    void initialSnapshotMustCoverAllSlotsAndReopenAlwaysReadsLiveTopology() throws Exception {
        var resolver = mock(RedisDataEndpointResolver.class);
        var endpoint = new RedisEndpoint("127.0.0.1", 6379);
        var initial = List.of(new RedisDataEndpointResolver.ClusterMaster(endpoint, "master", 0, 16383));
        var incomplete = List.of(new RedisDataEndpointResolver.ClusterMaster(endpoint, "master", 1, 16383));
        var timeout = Duration.ofSeconds(1);
        try (var profile = new WorkerRedisConnectionProfile(1L, WorkerClusterMode.CLUSTER,
                List.of(endpoint.address()), null, null, "NONE", null)) {
            assertThrows(IllegalStateException.class, () -> new ClusterTargetRouter(profile, resolver, 1,
                    "channel", timeout, timeout, line -> {
                    }, incomplete));
            when(resolver.resolveClusterMasters(profile)).thenReturn(incomplete);
            try (var router = new ClusterTargetRouter(profile, resolver, 1, "channel", timeout, timeout, line -> {
            }, initial)) {
                verifyNoInteractions(resolver);
                assertThrows(IllegalStateException.class, router::reopen);
                verify(resolver).resolveClusterMasters(profile);
            }
        }
    }

    @Test
    void losingLeaseCanCloseAnchorWhileFenceReplyIsStalled() throws Exception {
        var lease = new LeaseGuard(Duration.ZERO);
        lease.grant(Duration.ofMinutes(1));
        var fence = new TargetFence("epoch", 1L, "runtime", "worker", Instant.EPOCH);
        try (var listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
                var executor = Executors.newFixedThreadPool(2)) {
            listener.setSoTimeout(5000);
            var endpoint = new RedisEndpoint("127.0.0.1", listener.getLocalPort());
            var masters = List.of(new RedisDataEndpointResolver.ClusterMaster(endpoint, "master", 0, 16383));
            try (var profile = new WorkerRedisConnectionProfile(1L, WorkerClusterMode.CLUSTER,
                    List.of(endpoint.address()), null, null, "NONE", null);
                    var router = new ClusterTargetRouter(profile, mock(RedisDataEndpointResolver.class), 1,
                            "channel", Duration.ofSeconds(5), Duration.ofSeconds(30), line -> {
                            }, masters)) {
                var publishing = executor.submit(
                        () -> router.publishFences(ClusterTargetRouter.allSlots(), fence, lease));
                try (var peer = listener.accept()) {
                    peer.setSoTimeout(5000);
                    var codec = new RespCodec(peer.getInputStream(), peer.getOutputStream());
                    for (String verb : List.of("WATCH", "GET", "GET"))
                        assertEquals(verb, new String(codec.readCommandArguments(4096, 3).getFirst(), US_ASCII));
                    // Keep the peer open without replying until the router itself closes the socket.
                    lease.revoke();
                    executor.submit(router::close).get(5, TimeUnit.SECONDS);
                    var failure = assertThrows(ExecutionException.class, () -> publishing.get(5, TimeUnit.SECONDS));
                    assertInstanceOf(IOException.class, failure.getCause());
                    assertEquals(-1, peer.getInputStream().read());
                }
            }
        }
    }

    @Test
    void shutdownCannotRebuildConnectionsForAnInFlightRetry() throws Exception {
        var resolver = mock(RedisDataEndpointResolver.class);
        var endpoint = new RedisEndpoint("127.0.0.1", 6379);
        try (var profile = new WorkerRedisConnectionProfile(1L, WorkerClusterMode.CLUSTER,
                List.of(endpoint.address()), null, null, "NONE", null)) {
            when(resolver.resolveClusterMasters(profile)).thenReturn(List.of(
                    new RedisDataEndpointResolver.ClusterMaster(endpoint, "master", 0, 16383)));
            var router = new ClusterTargetRouter(profile, resolver, 1, "channel", Duration.ofSeconds(1),
                    Duration.ofSeconds(1), line -> {
                    });
            router.close();
            assertThrows(CancellationException.class, router::reopen);
            assertThrows(CancellationException.class, () -> router.splitExists(new byte[]{1}));
            assertThrows(CancellationException.class,
                    () -> router.publishFences(ClusterTargetRouter.allSlots(), null, null));
            verify(resolver).resolveClusterMasters(profile);
        }
    }
}
