package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.runtime.RedisDataEndpointResolver.ClusterMaster;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.stream.IntStream;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SourceMasterMonitorTest {
    private final RedisDataEndpointResolver resolver = mock(RedisDataEndpointResolver.class);
    private final RedisEndpoint primary = new RedisEndpoint("127.0.0.1", 7101);

    private static WorkerRedisConnectionProfile profile(WorkerClusterMode mode) {
        return new WorkerRedisConnectionProfile(1, mode, List.of("127.0.0.1:26379"),
                mode == WorkerClusterMode.SENTINEL ? "source" : null, null, "NONE", null);
    }

    @Test
    void sentinelPollsAnIdleSourceWithoutTrafficOrRefreshSignals() throws Exception {
        var current = new CompletableFuture<RedisEndpoint>();
        try (var source = profile(WorkerClusterMode.SENTINEL);
                var monitor = new SourceMasterMonitor(resolver, source, (node, slots) -> current.complete(node))) {
            when(resolver.resolvePrimary(source)).thenReturn(primary);
            monitor.start();
            // Deliberately exercise the real periodic wakeup, without any command reader.
            assertEquals(primary, current.get(10, SECONDS));
            verify(resolver, never()).resolveClusterMasters(any());
        }
    }

    @Test
    void lookupFailuresPublishNoChangeAndLaterRefreshCanRecover() throws Exception {
        var first = new CountDownLatch(1);
        var second = new CountDownLatch(1);
        var listener = mock(SourceMasterMonitor.Listener.class);
        try (var source = profile(WorkerClusterMode.SENTINEL);
                var monitor = new SourceMasterMonitor(resolver, source, listener)) {
            when(resolver.resolvePrimary(source)).thenAnswer(invocation -> {
                first.countDown();
                throw new IOException("unreachable");
            }).thenAnswer(invocation -> {
                second.countDown();
                throw new IllegalStateException("invalid response");
            }).thenReturn(primary);
            monitor.start();
            monitor.refresh();
            assertTrue(first.await(5, SECONDS));
            monitor.refresh();
            assertTrue(second.await(5, SECONDS));
            monitor.refresh();
            verify(listener, timeout(5000)).current(primary, List.of());
            verifyNoMoreInteractions(listener);
            verify(resolver, times(3)).resolvePrimary(source);
        }
    }

    @Test
    void oneClusterLookupDeliversTheWholeHundredChannelTopology() throws Exception {
        var topology = IntStream.range(0, 100)
                .mapToObj(i -> new ClusterMaster(new RedisEndpoint("127.0.0.1", 7100 + i), "source-" + i,
                        i * 16384 / 100, (i + 1) * 16384 / 100 - 1))
                .toList();
        var result = new CompletableFuture<List<ClusterMaster>>();
        try (var source = profile(WorkerClusterMode.CLUSTER);
                var monitor = new SourceMasterMonitor(resolver, source, (node, slots) -> result.complete(slots))) {
            when(resolver.resolveClusterMasters(source)).thenReturn(topology);
            monitor.start();
            monitor.refresh();
            assertEquals(topology, result.get(5, SECONDS));
            verify(resolver).resolveClusterMasters(source);
            verify(resolver, never()).resolvePrimary(any());
        }
    }

    @Test
    void refreshStormDuringOneLookupQueuesOnlyOneFollowUp() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CompletableFuture<RedisEndpoint>();
        var published = new LinkedBlockingQueue<RedisEndpoint>();
        try (var source = profile(WorkerClusterMode.SENTINEL);
                var monitor = new SourceMasterMonitor(resolver, source, (node, slots) -> published.add(node))) {
            when(resolver.resolvePrimary(source)).thenAnswer(invocation -> {
                started.countDown();
                return release.join();
            }).thenReturn(primary);
            monitor.start();
            monitor.refresh();
            try {
                assertTrue(started.await(5, SECONDS));
                for (int i = 0; i < 100; i++)
                    monitor.refresh();
                verify(resolver).resolvePrimary(source);
            } finally {
                release.complete(primary);
            }
            assertEquals(primary, published.poll(5, SECONDS));
            assertEquals(primary, published.poll(5, SECONDS));
            assertNull(published.poll(150, MILLISECONDS));
            verify(resolver, times(2)).resolvePrimary(source);
        }
    }

    @Test
    void closeSuppressesEvenALateUninterruptibleLookupResult() throws Exception {
        var thread = new CompletableFuture<Thread>();
        var reply = new CompletableFuture<RedisEndpoint>();
        var listener = mock(SourceMasterMonitor.Listener.class);
        try (var source = profile(WorkerClusterMode.SENTINEL);
                var monitor = new SourceMasterMonitor(resolver, source, listener)) {
            when(resolver.resolvePrimary(source)).thenAnswer(invocation -> {
                thread.complete(Thread.currentThread());
                return reply.join();
            });
            monitor.start();
            monitor.refresh();
            try {
                var worker = thread.get(5, SECONDS);
                monitor.refresh();
                monitor.close();
                reply.complete(primary);
                assertTrue(worker.join(Duration.ofSeconds(5)));
                verifyNoInteractions(listener);
                verify(resolver).resolvePrimary(source);
            } finally {
                reply.complete(primary);
            }
        }
    }
}
