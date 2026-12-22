package io.github.susongyan.redisops.worker.runtime;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CancellationException;

import static org.junit.jupiter.api.Assertions.assertThrows;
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
