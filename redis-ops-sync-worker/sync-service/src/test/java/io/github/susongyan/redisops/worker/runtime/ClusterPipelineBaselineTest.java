package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.io.BufferedInputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** One target node's business write only. Delayed replies never stall the simulated server's input. */
@EnabledIfEnvironmentVariable(named = "SYNC_SPOOL_BASELINE", matches = "true")
class ClusterPipelineBaselineTest {
    private static final int DELAY_MS = 10;
    private static final int WARMUP = 3;
    private static final int SAMPLES = 9;
    private static final byte[] OK = "+OK\r\n".getBytes(StandardCharsets.US_ASCII);

    @Test
    void delayedReplies() throws Exception {
        for (int kib : new int[]{100, 512, 1024})
            measure(kib, 4);
        measure(1024, 8);
        measure(1280, 8);
    }

    private static void measure(int kib, int batchMiB) throws Exception {
        byte[] payload = new byte[kib * 1024];
        var batch = new ArrayList<CommandPlan.PlannedCommand>();
        for (int i = 0; i < (batchMiB * 1024 * 1024) / (payload.length + 64); i++)
            batch.add(new CommandPlan.PlannedCommand(0, List.of("SET".getBytes(StandardCharsets.US_ASCII),
                    ("synthetic-" + i).getBytes(StandardCharsets.US_ASCII), payload)));
        var lease = new LeaseGuard(Duration.ZERO);
        lease.grant(Duration.ofMinutes(2));
        long[] elapsed = new long[SAMPLES];
        try (var listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
                var profile = new WorkerRedisConnectionProfile(2L, WorkerClusterMode.CLUSTER,
                        List.of("127.0.0.1:" + listener.getLocalPort()), null, null, "NONE", null);
                var session = TargetCommandSession.clusterSlot(profile,
                        new RedisEndpoint("127.0.0.1", listener.getLocalPort()), 51L, Duration.ofSeconds(5),
                        Duration.ofSeconds(10), "c0", 0);
                var peer = listener.accept();
                var sender = Executors.newSingleThreadScheduledExecutor();
                var receiver = Executors.newSingleThreadExecutor()) {
            peer.setSoTimeout(10000);
            peer.setTcpNoDelay(true);
            var out = peer.getOutputStream();
            var codec = new RespCodec(new BufferedInputStream(peer.getInputStream()), out);
            var server = receiver.submit(() -> {
                for (int i = 0; i < batch.size() * (WARMUP + SAMPLES); i++) {
                    var frame = codec.readCommandArguments(2 * 1024 * 1024, 3);
                    assertEquals(payload.length, frame.get(2).length);
                    sender.schedule(() -> {
                        out.write(OK);
                        return null;
                    }, DELAY_MS, TimeUnit.MILLISECONDS);
                }
                return null;
            });
            for (int i = -WARMUP; i < SAMPLES; i++) {
                long start = System.nanoTime();
                session.applyPipeline(batch, lease);
                if (i >= 0)
                    elapsed[i] = System.nanoTime() - start;
            }
            server.get(10, TimeUnit.SECONDS);
        }
        Arrays.sort(elapsed);
        System.out.printf(Locale.ROOT,
                "SYNC_PIPELINE_BASELINE value_KiB=%d frames=%d batch_MiB=%d reply_delay_ms=%d samples=%d median_ms=%.3f%n",
                kib, batch.size(), batchMiB, DELAY_MS, SAMPLES, elapsed[SAMPLES / 2] / 1e6);
    }
}
