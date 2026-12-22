package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RedisSlot;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import io.github.susongyan.redisops.worker.runtime.RedisDataEndpointResolver.ClusterMaster;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** Full router batch on loopback. Only the first business reply per master and batch is delayed. */
@EnabledIfEnvironmentVariable(named = "SYNC_SPOOL_BASELINE", matches = "true")
class ClusterRouterBaselineTest {
    private static final int WARMUP = 3;
    private static final int SAMPLES = 9;
    private static final int DELAY_MS = 10;
    private static final int VALUE_BYTES = 512 * 1024;
    private static final byte[] OK = "+OK\r\n".getBytes(US_ASCII);
    private final AtomicInteger pending = new AtomicInteger();
    private final AtomicInteger peak = new AtomicInteger();

    @ParameterizedTest
    @ValueSource(ints = {3, 6})
    @Timeout(20)
    void delayedMasters(int nodes) throws Exception {
        long[] elapsed = exercise(nodes, null);
        Arrays.sort(elapsed);
        System.out.printf(Locale.ROOT,
                "SYNC_ROUTER_BASELINE masters=%d frames=%d value_KiB=%d first_reply_delay_ms=%d peak_nodes=%d samples=%d median_ms=%.3f%n",
                nodes, nodes * 2, VALUE_BYTES / 1024, DELAY_MS, peak.get(), SAMPLES, elapsed[SAMPLES / 2] / 1e6);
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "SYNC_ALL_MASTERS_PROBE", matches = "true")
    @Timeout(20)
    void allSixMastersReceiveBeforeAnyCanReply() throws Exception {
        var received = new CountDownLatch(6);
        exercise(6, received);
        assertEquals(0, received.getCount());
        System.out.println("SYNC_ALL_MASTERS masters=6 frames=6 before_first_reply=6");
    }

    private long[] exercise(int nodes, CountDownLatch received) throws Exception {
        var listeners = new ArrayList<ServerSocket>();
        try {
            for (int i = 0; i < nodes; i++)
                listeners.add(listener());
            return runBatch(listeners, received);
        } finally {
            for (var listener : listeners)
                listener.close();
        }
    }

    private long[] runBatch(List<ServerSocket> listeners, CountDownLatch received) throws Exception {
        int nodes = listeners.size();
        int batches = received == null ? WARMUP + SAMPLES : 1;
        long[] elapsed = new long[SAMPLES];
        var anchor = listeners.getFirst();
        try (var pool = Executors.newFixedThreadPool(nodes + 1);
                var profile = new WorkerRedisConnectionProfile(2L, WorkerClusterMode.CLUSTER,
                        List.of("127.0.0.1:" + anchor.getLocalPort()), null, null, "NONE", null)) {
            var masters = new ArrayList<ClusterMaster>();
            for (int i = 0; i < nodes; i++)
                masters.add(master(listeners.get(i), (i * 16384 + nodes / 2) / nodes,
                        ((i + 1) * 16384 + nodes / 2) / nodes - 1));
            var resolver = new RedisDataEndpointResolver(2000) {
                @Override
                public List<ClusterMaster> resolveClusterMasters(WorkerRedisConnectionProfile profile) {
                    return masters;
                }
            };
            var servers = new ArrayList<Future<?>>();
            servers.add(pool.submit(() -> {
                serveAnchor(anchor);
                return null;
            }));
            var lease = new LeaseGuard(Duration.ZERO);
            lease.grant(Duration.ofSeconds(30));
            var fence = new TargetFence("epoch", 1L, "runtime", "worker", Instant.EPOCH);
            var owned = new BitSet();
            owned.set(0, 16384);
            var meters = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
            try (var channels = new ClusterTargetChannels(profile, 51L, Duration.ofSeconds(2),
                    Duration.ofSeconds(3), lease, () -> 1000, meters);
                    var router = new ClusterTargetRouter(profile, resolver, 51L, "c0", Duration.ofSeconds(2),
                            Duration.ofSeconds(3), line -> fail("unexpected batch retry"), masters, channels)) {
                router.publishFences(owned, fence, lease);
                router.initializeFullCheckpoint(owned, checkpoint(0), fence, lease);
                // The anchor connection has been accepted. Its listener can now accept business writes.
                var batch = new ArrayList<CommandPlan.PlannedCommand>();
                byte[] value = new byte[VALUE_BYTES];
                for (int i = 0; i < masters.size(); i++) {
                    var listener = listeners.get(i);
                    int start = masters.get(i).slotStart();
                    servers.add(pool.submit(() -> {
                        serveBusiness(listener, start, received);
                        return null;
                    }));
                    int frames = received == null ? 2 : 1;
                    for (int slot = start; slot < start + frames; slot++) {
                        byte[] key = ("synthetic:{" + ClusterSlotKeyspace.tag(slot) + "}").getBytes(US_ASCII);
                        batch.add(new CommandPlan.PlannedCommand(slot, List.of("SET".getBytes(US_ASCII), key, value)));
                    }
                }
                for (int i = 0; i < batches; i++) {
                    if (i == WARMUP)
                        peak.set(0);
                    var next = checkpoint(i + 1);
                    long start = System.nanoTime();
                    var applied = router.apply(batch, next, fence, lease);
                    if (i >= WARMUP)
                        elapsed[i - WARMUP] = System.nanoTime() - start;
                    assertEquals(next, applied);
                }
                assertEquals(checkpoint(batches), router.checkpoint().orElseThrow());
                assertEquals((double) batch.size() * batches,
                        meters.get("sync_cluster_target_flush_commands").summary().totalAmount());
            } finally {
                meters.close();
            }
            for (var server : servers)
                server.get(5, TimeUnit.SECONDS);
        }
        return elapsed;
    }

    private static TargetCheckpoint checkpoint(long offset) {
        return new TargetCheckpoint("epoch", 1L, "repl", offset, 0, Instant.EPOCH);
    }

    private static ClusterMaster master(ServerSocket server, int start, int end) {
        return new ClusterMaster(new RedisEndpoint("127.0.0.1", server.getLocalPort()), "node-" + start, start, end);
    }

    private static ServerSocket listener() throws IOException {
        var server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }

    private static RespCodec codec(Socket peer) throws IOException {
        peer.setSoTimeout(5000);
        peer.setTcpNoDelay(true);
        return new RespCodec(new BufferedInputStream(peer.getInputStream()), peer.getOutputStream());
    }

    private static void serveAnchor(ServerSocket listener) throws IOException {
        try (var peer = listener.accept()) {
            var codec = codec(peer);
            var state = new HashMap<String, String>();
            while (true) {
                var frame = codec.readCommandArguments(4096, 3);
                String reply = switch (new String(frame.getFirst(), US_ASCII)) {
                    case "WATCH", "MULTI" -> "+OK\r\n";
                    case "GET" -> {
                        var value = state.get(new String(frame.get(1), US_ASCII));
                        yield value == null ? "$-1\r\n" : "$" + value.length() + "\r\n" + value + "\r\n";
                    }
                    case "SET" -> {
                        state.put(new String(frame.get(1), US_ASCII), new String(frame.get(2), US_ASCII));
                        yield "+QUEUED\r\n";
                    }
                    case "EXEC" -> "*1\r\n+OK\r\n";
                    default -> throw new AssertionError("unexpected anchor command");
                };
                peer.getOutputStream().write(reply.getBytes(US_ASCII));
            }
        } catch (EOFException closed) {
            // Router closed after the final cursor read.
        }
    }

    private void serveBusiness(ServerSocket listener, int firstSlot, CountDownLatch received) throws Exception {
        try (var peer = listener.accept(); var sender = Executors.newSingleThreadScheduledExecutor()) {
            var codec = codec(peer);
            var out = peer.getOutputStream();
            if (received != null) {
                readSet(codec, firstSlot);
                received.countDown();
                assertTrue(received.await(2, TimeUnit.SECONDS), "a master waited for another master's reply");
                out.write(OK);
                return;
            }
            for (int i = 0; i < WARMUP + SAMPLES; i++) {
                readSet(codec, firstSlot);
                peak.accumulateAndGet(pending.incrementAndGet(), Math::max);
                // Keep draining input while the first reply is pending, even on a pipelined sender.
                var first = sender.schedule(() -> {
                    pending.decrementAndGet();
                    out.write(OK);
                    return null;
                }, DELAY_MS, TimeUnit.MILLISECONDS);
                readSet(codec, firstSlot + 1);
                first.get(3, TimeUnit.SECONDS);
                out.write(OK);
            }
        }
    }

    private static void readSet(RespCodec codec, int slot) throws IOException {
        var frame = codec.readCommandArguments(VALUE_BYTES + 1024, 3);
        assertEquals("SET", new String(frame.getFirst(), US_ASCII));
        assertEquals(slot, RedisSlot.of(frame.get(1)));
        assertEquals(VALUE_BYTES, frame.get(2).length);
    }
}
