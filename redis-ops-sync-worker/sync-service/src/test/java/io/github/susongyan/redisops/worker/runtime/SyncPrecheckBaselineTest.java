package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterView;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.SocketException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

/** Real precheck over two synthetic six-master clusters. Only SLOTS and SCAN replies are delayed. */
@EnabledIfEnvironmentVariable(named = "SYNC_SPOOL_BASELINE", matches = "true")
class SyncPrecheckBaselineTest {
    private static final int DELAY_MS = 6, PAGES = 6, SAMPLES = 5;
    private final AtomicInteger slots = new AtomicInteger(), scans = new AtomicInteger(),
            active = new AtomicInteger(), peak = new AtomicInteger();

    @Test
    void clusterPrecheck(@TempDir Path data) throws Exception {
        try (var pool = Executors.newVirtualThreadPerTaskExecutor();
                var a = listen();
                var b = listen();
                var c = listen();
                var d = listen();
                var e = listen();
                var f = listen();
                var g = listen();
                var h = listen();
                var j = listen();
                var k = listen();
                var l = listen();
                var m = listen()) {
            String source = serve(pool, a, b, c, d, e, f);
            String target = serve(pool, g, h, j, k, l, m);
            var execution = mock(WorkerSyncExecutionPort.class);
            when(execution.savePrecheck(any())).thenAnswer(call -> call.getArgument(0));
            var precheck = new SyncPrecheckExecutor(
                    id -> new WorkerClusterView(id, "test", WorkerClusterMode.CLUSTER, "7.0.10", "",
                            WorkerClusterStatus.ACTIVE),
                    id -> new WorkerRedisConnectionProfile(id, WorkerClusterMode.CLUSTER,
                            List.of(id == 1 ? source : target), null, null, "NONE", null),
                    cluster -> List.of(), null, execution, new ObjectMapper(), new RedisDataEndpointResolver(2000),
                    new SplitKeySettingsConfig(0, 0, 128, 4194304, 0, 0, "FAIL", 0), data, 1024, 2000, false,
                    new MemoryInboxConfig(0, MemoryInboxSettings.DEFAULT_SWITCH_BYTES,
                            MemoryInboxSettings.DEFAULT_PARK_MILLIS));
            var task = new WorkerSyncTask(1L, "SYNC", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                    SyncContractStatus.CHECKING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{\"policyVersion\":\"v3\"}",
                    "PRESERVE", 50000, 100000000, 1048576, 4, 8, 8, "SPOOL", "PRECHECK", true, "test", null,
                    null, null, null, 0, Instant.EPOCH, Instant.EPOCH, null);
            long[] times = new long[SAMPLES];
            for (int i = -1; i < SAMPLES; i++) {
                slots.set(0);
                scans.set(0);
                peak.set(0);
                long start = System.nanoTime();
                var report = precheck.execute(task);
                if (i >= 0)
                    times[i] = System.nanoTime() - start;
                assertEquals("PASSED", report.status());
                assertEquals(6 * PAGES, scans.get());
            }
            Arrays.sort(times);
            System.out.printf(Locale.ROOT,
                    "SYNC_PRECHECK_BASELINE masters_per_side=6 reply_delay_ms=%d slots_requests=%d scan_requests=%d "
                            + "peak_scans=%d samples=%d median_ms=%.3f%n",
                    DELAY_MS, slots.get(), scans.get(), peak.get(), SAMPLES, times[SAMPLES / 2] / 1e6);
        }
    }

    private static ServerSocket listen() throws IOException {
        return new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"));
    }

    private String serve(ExecutorService pool, ServerSocket... nodes) {
        StringBuilder topology = new StringBuilder("*" + nodes.length + "\r\n");
        for (int i = 0; i < nodes.length; i++)
            topology.append("*3\r\n:").append(i * 16384 / nodes.length).append("\r\n:")
                    .append((i + 1) * 16384 / nodes.length - 1)
                    .append("\r\n*2\r\n$9\r\n127.0.0.1\r\n:").append(nodes[i].getLocalPort()).append("\r\n");
        for (var node : nodes)
            pool.execute(() -> serveNode(node, topology.toString()));
        return "127.0.0.1:" + nodes[0].getLocalPort();
    }

    private void serveNode(ServerSocket node, String topology) {
        while (!node.isClosed()) {
            try (var socket = node.accept()) {
                socket.setSoTimeout(2000);
                socket.setTcpNoDelay(true);
                var out = socket.getOutputStream();
                var codec = new RespCodec(new BufferedInputStream(socket.getInputStream()), out);
                while (true) {
                    var args = codec.readCommandArguments(4096, 16);
                    String response = switch (new String(args.get(0), US_ASCII)) {
                        case "CLUSTER" -> {
                            slots.incrementAndGet();
                            Thread.sleep(DELAY_MS);
                            yield topology;
                        }
                        case "INFO" -> {
                            String info = "redis_version:7.0.10\r\nrole:master\r\n";
                            yield "$" + info.length() + "\r\n" + info + "\r\n";
                        }
                        case "COMMAND" -> "*0\r\n";
                        case "DBSIZE" -> ":0\r\n";
                        case "SCAN" -> {
                            scans.incrementAndGet();
                            peak.accumulateAndGet(active.incrementAndGet(), Math::max);
                            Thread.sleep(DELAY_MS);
                            active.decrementAndGet();
                            int page = Integer.parseInt(new String(args.get(1), US_ASCII));
                            yield "*2\r\n$1\r\n" + (page + 1) % PAGES + "\r\n*0\r\n";
                        }
                        default -> throw new AssertionError("unexpected precheck command");
                    };
                    out.write(response.getBytes(US_ASCII));
                }
            } catch (EOFException disconnected) {
                // One probe per connection.
            } catch (SocketException closed) {
                if (!node.isClosed())
                    throw new AssertionError(closed);
            } catch (Exception failure) {
                throw new AssertionError(failure);
            }
        }
    }
}
