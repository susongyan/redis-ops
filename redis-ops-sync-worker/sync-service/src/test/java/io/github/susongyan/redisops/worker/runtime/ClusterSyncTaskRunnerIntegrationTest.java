package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncChannelCheckpoint;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.RedisSlot;
import io.github.susongyan.redisops.worker.runtime.RedisDataEndpointResolver.ClusterMaster;
import io.lettuce.core.Consumer;
import io.lettuce.core.LMoveArgs;
import io.lettuce.core.LettuceFutures;
import io.lettuce.core.Range;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.RedisURI;
import io.lettuce.core.RestoreArgs;
import io.lettuce.core.SetArgs;
import io.lettuce.core.XAddArgs;
import io.lettuce.core.XReadArgs;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.output.IntegerOutput;
import io.lettuce.core.output.StatusOutput;
import io.lettuce.core.output.ValueOutput;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.ProtocolKeyword;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.extension.AnnotatedElementContext;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.io.TempDirFactory;
import org.mockito.ArgumentCaptor;
import org.mockito.invocation.Invocation;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.LongSummaryStatistics;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Disposable instances only: tests other than the source/spool baselines and outage probe FLUSH their fixtures.
 * The Cluster masters come from {@code SYNC_IT_CLUSTER_SOURCE_PORTS} and {@code SYNC_IT_CLUSTER_TARGET_PORTS} (three
 * each,
 * by ascending slot range), the standalone instances of the mixed-topology cases from
 * {@code SYNC_IT_CLUSTER_STANDALONE_SOURCE} and {@code SYNC_IT_CLUSTER_STANDALONE_TARGET}; the
 * defaults are the local dev clusters of the first author. {@code SYNC_IT_POLICY_VERSION=v3}
 * switches the task policy to the multi-key protocol.
 */
@EnabledIfEnvironmentVariable(named = "REDIS_SYNC_CLUSTER_IT", matches = "true")
class ClusterSyncTaskRunnerIntegrationTest {
    private static final List<Integer> SOURCE_PORTS = ports("SYNC_IT_CLUSTER_SOURCE_PORTS", "7101,7102,7103");
    private static final List<Integer> TARGET_PORTS = ports("SYNC_IT_CLUSTER_TARGET_PORTS", "7201,7202,7203");
    private static final int STANDALONE_SOURCE = port("SYNC_IT_CLUSTER_STANDALONE_SOURCE", 7301);
    private static final int STANDALONE_TARGET = port("SYNC_IT_CLUSTER_STANDALONE_TARGET", 7302);
    /**
     * The ADR-049 spill: thirty thousand commands in one burst, six seconds of work at a tenth of the default limit.
     */
    private static final int SPILLED = 30_000;
    private static final long SPILL_RATE = 5_000;
    /** The split settings of the runners over an owned sync port: splitting off, as everywhere here. */
    private static final SplitKeySettings SPLIT = new SplitKeySettings(0, 64 * 1024, 128, 0, false);
    private static final boolean FIXED = Boolean.parseBoolean(System.getenv("SYNC_PROBE_FIXED"));
    private static final int PROBE_SECONDS = Integer.parseInt(System.getenv().getOrDefault("SYNC_PROBE_SECONDS", "0"));
    private static final boolean LARGE = FIXED || Boolean.parseBoolean(System.getenv("SYNC_CLUSTER_LARGE_PROBE"));
    private static final boolean TMPFS = Boolean.parseBoolean(System.getenv("SYNC_PROBE_TMPFS"));

    @TempDir
    Path dataDirectory;

    // Stand in for the worker's control DB. Cold runners use only what the fresh runner registered.
    private final java.util.Map<String, List<WorkerSyncChannelCheckpoint>> assignments = new java.util.HashMap<>();

    private final io.micrometer.core.instrument.simple.SimpleMeterRegistry probeMeters = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();

    /** Only the disposable baseline spool moves to tmpfs. JUnit owns and cleans the new directory. */
    static final class ProbeDirectory implements TempDirFactory {
        @Override
        public Path createTempDirectory(AnnotatedElementContext element, ExtensionContext context) throws IOException {
            return TMPFS
                    ? Files.createTempDirectory(Path.of("/dev/shm"), "sync-spool-")
                    : Files.createTempDirectory("sync-spool-");
        }
    }

    /** Fresh local clusters only. Time visibility on every source channel before reading back the payloads. */
    @Test
    @EnabledIfEnvironmentVariable(named = "SYNC_SPOOL_BASELINE", matches = "true")
    void largeValueSpoolBaseline(@TempDir(factory = ProbeDirectory.class) Path spoolDirectory) throws Exception {
        assertNotNull(System.getenv("SYNC_IT_CLUSTER_SOURCE_PORTS"));
        assertNotNull(System.getenv("SYNC_IT_CLUSTER_TARGET_PORTS"));
        assertTrue(java.util.Collections.disjoint(SOURCE_PORTS, TARGET_PORTS));
        var resolver = new RedisDataEndpointResolver(5000);
        var profiles = clusterProfiles();
        var masters = emptyLocalMasters(resolver, profiles.get(1), SOURCE_PORTS);
        var destinations = emptyLocalMasters(resolver, profiles.get(2), TARGET_PORTS);

        // Nine SETs per batch, one of each size on each master. Prepare the bytes outside the timers.
        int[] sizesKiB = {100, 512, 1024};
        int batchSize = sizesKiB.length * masters.size();
        int count = 9 * batchSize;
        byte[][] keys = new byte[count][];
        byte[][] values = new byte[count][];
        Random random = new Random(42);
        long bytes = 0;
        for (int i = 0; i < count; i++) {
            keys[i] = keyOn(masters.get(i % masters.size()), "baseline-" + i)
                    .getBytes(java.nio.charset.StandardCharsets.US_ASCII);
            values[i] = new byte[sizesKiB[(i % batchSize) / masters.size()] * 1024];
            random.nextBytes(values[i]);
            bytes += values[i].length;
        }

        // Count source streams that actually send the fixture to multiple destination masters.
        int splitStreams = 0;
        for (int source = 0; source < masters.size(); source++) {
            Set<RedisEndpoint> owners = new HashSet<>();
            for (int i = source; i < count; i += masters.size()) {
                int slot = RedisSlot.of(keys[i]);
                owners.add(destinations.stream().filter(range -> range.slotStart() <= slot && slot <= range.slotEnd())
                        .findFirst().orElseThrow().endpoint());
            }
            if (owners.size() > 1)
                splitStreams++;
        }
        boolean probe = Boolean.parseBoolean(System.getenv("SYNC_CLUSTER_RATE_PROBE"));
        int segmentMiB = Integer.parseInt(System.getenv().getOrDefault("SYNC_PROBE_SEGMENT_MIB", "16"));
        var task = task(901, 1, 2, "epoch-cluster-spool-baseline");
        if (probe || LARGE)
            task = burstLimits(task, probe ? 100 : 1000);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(ByteArrayCodec.INSTANCE);
                var target = targetClient.connect(ByteArrayCodec.INSTANCE);
                var runner = runner(task, false, profiles, keyRing(), mock(WorkerSyncExecutionPort.class),
                        mock(SyncRunnerStateReporter.class), resolver, SPLIT, segmentMiB * 1024L * 1024,
                        spoolDirectory)) {
            long start = System.nanoTime();
            runner.prepare();
            runner.leaseAcquired(runtime(task.id(), 1));
            if (probe || LARGE)
                runner.leaseRenewed(Duration.ofMinutes(3));
            runner.prepareFreshTarget();
            runner.start();
            awaitPhase(runner, "CAUGHT_UP");
            long ready = System.nanoTime();
            for (int first = 0; first < count; first += batchSize) {
                List<RedisFuture<String>> replies = new ArrayList<>(batchSize);
                for (int i = first; i < first + batchSize; i++)
                    replies.add(source.async().set(keys[i], values[i]));
                for (var reply : replies)
                    assertEquals("OK", reply.get(10, TimeUnit.SECONDS));
            }
            long written = System.nanoTime();
            long deadline = written + Duration.ofSeconds(20).toNanos();
            for (int i = count - masters.size(); i < count; i++) {
                while (target.sync().strlen(keys[i]) != values[i].length) {
                    assertTrue(System.nanoTime() < deadline, "timed out waiting for the last batch");
                    Thread.sleep(2);
                }
            }
            long visible = System.nanoTime();
            for (int i = 0; i < count; i++)
                assertTrue(Arrays.equals(values[i], target.sync().get(keys[i])), "target content mismatch");
            System.out.printf(Locale.ROOT,
                    "SYNC_CLUSTER_BASELINE frames=%d payload_bytes=%d startup_ms=%.3f source_write_ms=%.3f "
                            + "tail_visible_ms=%.3f split_streams=%d%n",
                    count, bytes, (ready - start) / 1e6, (written - ready) / 1e6, (visible - written) / 1e6,
                    splitStreams);
            if (System.getenv("SYNC_IT_ASSIGNMENT_DIR") != null) {
                // The outage probe is a second JVM on the same disposable clusters.
                var json = new ObjectMapper();
                var saved = json.createObjectNode().put("epoch", task.fullSyncEpoch());
                var anchors = saved.putObject("anchors");
                for (var row : assignments.get(task.fullSyncEpoch()))
                    anchors.put(row.channelId(), row.slotRangesJson());
                Files.writeString(assignmentPath(), saved.toString(), java.nio.file.StandardOpenOption.CREATE_NEW);
            }
            if (probe) {
                rateBurst(runner, task, source, target, masters, values);
                rateBurst(runner, burstLimits(task, 1000), source, target, masters, values);
            }
            if (LARGE) {
                long largeLimit = Long.parseLong(System.getenv().getOrDefault("SYNC_PROBE_BANDWIDTH_MIB", "1000"));
                var limits = burstLimits(task, largeLimit);
                runner.updateLimits(limits);
                largeBurst(runner, limits, source, target, masters, 1024, segmentMiB, spoolDirectory);
                largeBurst(runner, limits, source, target, masters, 1280, segmentMiB, spoolDirectory);
                if (PROBE_SECONDS > 0) {
                    for (int sizeKiB : new int[]{1024, 1280}) {
                        runner.leaseRenewed(Duration.ofMinutes(3));
                        sustainedBurst(runner, limits, source, target, masters, sizeKiB);
                    }
                }
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    // Use the same MiB/s scale as the task limits form.
    private static WorkerSyncTask burstLimits(WorkerSyncTask base, long mibPerSecond) {
        // The large probe offers up to 3750 MiB. Leave room for sealed segments between prunes.
        long spoolMiB = LARGE ? 4096 : 512;
        return task(base.id(), base.sourceClusterId(), base.targetClusterId(), base.fullSyncEpoch(),
                base.commandPolicyJson(), base.includePatternsJson(),
                FIXED ? 1000 : base.incrementalApplyPipelineSize(),
                base.rateLimitOps(), spoolMiB * 1024 * 1024, mibPerSecond * 1024 * 1024);
    }

    /** A short 540 ms offered burst, not a sustained throughput test. Reuse the warm-up's mixed-size samples. */
    private static void rateBurst(ClusterSyncTaskRunner runner, WorkerSyncTask limits,
            StatefulRedisClusterConnection<byte[], byte[]> source,
            StatefulRedisClusterConnection<byte[], byte[]> target, List<ClusterMaster> masters,
            byte[][] samples) throws Exception {
        runner.updateLimits(limits);
        int frames = 540;
        byte[][] keys = new byte[frames][];
        long bytes = 0;
        for (int i = 0; i < frames; i++) {
            // The suffix outside the hash tag gives each rate fresh keys with identical slot placement.
            keys[i] = (keyOn(masters.get(i % masters.size()), "rate-" + i) + "-"
                    + limits.bandwidthLimitBytesPerSecond())
                    .getBytes(java.nio.charset.StandardCharsets.US_ASCII);
            bytes += samples[i % samples.length].length;
        }
        var pending = new ArrayDeque<RedisFuture<String>>();
        long initial = target.sync().dbsize();
        long start = System.nanoTime();
        for (int i = 0; i < frames; i++) {
            if (pending.size() == 9)
                assertEquals("OK", pending.removeFirst().get(10, TimeUnit.SECONDS));
            long due = start + TimeUnit.MILLISECONDS.toNanos(i);
            long wait;
            while ((wait = due - System.nanoTime()) > 0)
                LockSupport.parkNanos(wait);
            pending.addLast(source.async().set(keys[i], samples[i % samples.length]));
        }
        for (var reply : pending)
            assertEquals("OK", reply.get(10, TimeUnit.SECONDS));
        long written = System.nanoTime();
        // Only this burst creates keys on the disposable target. Check every master, including a
        // slower destination of a split stream, without fetching the values inside the timer.
        long visibleAtWrite = target.sync().dbsize() - initial;
        long visibleFrames = visibleAtWrite;
        while (visibleFrames < frames) {
            assertTrue(System.nanoTime() - written < TimeUnit.SECONDS.toNanos(45), "burst did not catch up");
            Thread.sleep(2);
            visibleFrames = target.sync().dbsize() - initial;
        }
        long visible = System.nanoTime();
        assertEquals(frames, visibleFrames);
        for (int i = 0; i < frames; i++)
            assertTrue(Arrays.equals(samples[i % samples.length], target.sync().get(keys[i])),
                    "burst content mismatch");
        System.out.printf(Locale.ROOT,
                "SYNC_RATE_BASELINE limit_Bps=%d offered_ops=1000 actual_ops=%.2f frames=%d payload_bytes=%d "
                        + "source_write_ms=%.3f visible_at_write=%d tail_visible_ms=%.3f verified_frames=%d%n",
                limits.bandwidthLimitBytesPerSecond(), frames * 1e9 / (written - start), frames, bytes,
                (written - start) / 1e6, visibleAtWrite, (visible - written) / 1e6, frames);
    }

    /** Only the script's fresh, disposable loopback source cluster. No runner or target is started here. */
    @Test
    @EnabledIfEnvironmentVariable(named = "SYNC_SPOOL_BASELINE", matches = "true")
    @EnabledIfEnvironmentVariable(named = "SYNC_SOURCE_ONLY_PROBE", matches = "true")
    @EnabledIfEnvironmentVariable(named = "SYNC_PROBE_FIXED", matches = "true")
    void largeValueSourceBaseline() throws Exception {
        assertEquals("7101,7102,7103", System.getenv("SYNC_IT_CLUSTER_SOURCE_PORTS"));
        var masters = emptyLocalMasters(new RedisDataEndpointResolver(5000), clusterProfiles().get(1), SOURCE_PORTS);
        var client = clusterClient(SOURCE_PORTS);
        try (var source = client.connect(ByteArrayCodec.INSTANCE)) {
            for (int sizeKiB : new int[]{1024, 1280}) {
                var writes = new LargeWrites(source, masters, sizeKiB);
                long start = System.nanoTime();
                long written = start;
                for (int sample = 0; sample < 3; sample++) {
                    writes.sample(start, sample, true);
                    written = System.nanoTime();
                    for (var node : writes.nodes)
                        masterOffset(node);
                }
                assertEquals(writes.perSample * 3, writes.frames);
                writes.verify(source);
                System.out.printf(Locale.ROOT,
                        "SYNC_SOURCE_BASELINE size_KiB=%d offered_ops=1000 actual_ops=%.2f frames=%d "
                                + "payload_bytes=%d source_write_ms=%.3f%s verified_keys=%d%n",
                        sizeKiB, writes.frames * 1e9 / (written - start), writes.frames,
                        (long) writes.frames * sizeKiB * 1024, (written - start) / 1e6, writes.timings(),
                        writes.keys.length);
                if (PROBE_SECONDS > 0)
                    sustainedBurst(null, null, source, null, masters, sizeKiB);
            }
        } finally {
            client.shutdown();
        }
    }

    /** Disposable clusters only, freshly created for each path. All paths use the same source-slot key ring. */
    @Test
    @EnabledIfEnvironmentVariable(named = "SYNC_SPLIT_PROBE", matches = "DIRECT|CHANNEL|MEMORY|SPOOL|TMPFS|PSYNC|MEMORY_FAST|MEMORY_CAP")
    void splitTargetAndSpool(@TempDir(factory = ProbeDirectory.class) Path spoolDirectory) throws Exception {
        assertEquals("7101,7102,7103", System.getenv("SYNC_IT_CLUSTER_SOURCE_PORTS"));
        assertEquals("7201,7202,7203", System.getenv("SYNC_IT_CLUSTER_TARGET_PORTS"));
        String mode = System.getenv("SYNC_SPLIT_PROBE");
        assertEquals("TMPFS".equals(mode), TMPFS);
        boolean memory = mode.startsWith("MEMORY");
        boolean targetOnly = "DIRECT".equals(mode) || "CHANNEL".equals(mode);
        var profiles = clusterProfiles();
        var resolver = new RedisDataEndpointResolver(5000);
        var masters = emptyLocalMasters(resolver, profiles.get(1), SOURCE_PORTS);
        var destinations = emptyLocalMasters(resolver, profiles.get(2), TARGET_PORTS);
        if ("PSYNC".equals(mode)) {
            measureReceiver(profiles, masters);
            return;
        }
        var base = task(901, 1, 2, "split-baseline");
        var limits = task(901, 1, 2, base.fullSyncEpoch(), base.commandPolicyJson(), base.includePatternsJson(),
                1000, 50000, 4096L << 20, switch (mode) {
                    case "MEMORY_FAST" -> 16000L << 20;
                    case "MEMORY_CAP" -> 256L << 20;
                    default -> 2000L << 20;
                },
                memory ? "MEMORY" : "SPOOL");
        var state = mock(WorkerSyncExecutionPort.class);
        var lease = new LeaseGuard(Duration.ZERO);
        lease.grant(Duration.ofMinutes(5));
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(ByteArrayCodec.INSTANCE);
                var target = targetClient.connect(ByteArrayCodec.INSTANCE);
                var profile = profiles.get(2);
                var channels = "CHANNEL".equals(mode)
                        ? new ClusterTargetChannels(profile, 901, Duration.ofSeconds(5), Duration.ofSeconds(10),
                                lease, limits::incrementalApplyPipelineSize, probeMeters)
                        : null;
                var runner = targetOnly
                        ? null
                        : runner(limits, false, profiles, keyRing(), state,
                                mock(SyncRunnerStateReporter.class), resolver, SPLIT, 256L << 20, spoolDirectory)) {
            if (runner != null) {
                if (memory)
                    for (var master : masters)
                        source.sync().set(keyOn(master, "stream-rdb").getBytes(java.nio.charset.StandardCharsets.UTF_8),
                                new byte[]{42});
                runner.prepare();
                runner.leaseAcquired(runtime(limits.id(), 1));
                runner.leaseRenewed(Duration.ofMinutes(5));
                runner.prepareFreshTarget();
                runner.start();
                awaitPhase(runner, "CAUGHT_UP");
            }
            for (int size : new int[]{1024, 1280}) {
                var writes = new LargeWrites(source, masters, size);
                if (targetOnly)
                    writes.targetOnly(target, channels, destinations);
                // Fill every key before timing.
                writes.send(System.nanoTime(), System.nanoTime() + TimeUnit.SECONDS.toNanos(30), writes.keys.length,
                        targetOnly, null);
                if (runner != null) {
                    var cursors = masters.stream().map(m -> ClusterSlotKeyspace.cursor(limits.id(),
                            channelId(m), m.slotStart())).toList();
                    awaitLargeCursors(runner, target, cursors, offsets(writes));
                    if (memory) {
                        for (var master : masters)
                            org.junit.jupiter.api.Assertions.assertArrayEquals(new byte[]{42}, target.sync().get(
                                    keyOn(master, "stream-rdb").getBytes(java.nio.charset.StandardCharsets.UTF_8)));
                        assertEquals(0, runner.spoolBytes());
                        try (var files = java.nio.file.Files.walk(spoolDirectory)) {
                            assertTrue(files.noneMatch(java.nio.file.Files::isRegularFile));
                        }
                        System.out.println("SYNC_MEMORY_STREAM rdb=verified spoolFiles=0");
                    }
                }
                writes.verify(target);
                var before = targetSetStats(target);
                var timing = timings();
                var measured = new LargeWrites(source, masters, size);
                if (targetOnly)
                    measured.targetOnly(target, channels, destinations);
                var os = java.lang.management.ManagementFactory.getPlatformMXBean(
                        com.sun.management.OperatingSystemMXBean.class);
                long cpu = os.getProcessCpuTime();
                long begin = System.nanoTime();
                sustainedBurst(runner, limits, source, target, masters, size, measured, mode);
                long elapsed = System.nanoTime() - begin;
                double cpuCores = (os.getProcessCpuTime() - cpu) / (double) elapsed;
                var after = targetSetStats(target);
                long setCalls = 0;
                for (int i = 0; i < after.length; i++) {
                    long calls = after[i][0] - before[i][0];
                    setCalls += calls;
                    long micros = after[i][1] - before[i][1];
                    long incoming = after[i][3] - before[i][3];
                    long evals = after[i][4] - before[i][4];
                    long evalUs = after[i][5] - before[i][5];
                    System.out.printf(Locale.ROOT,
                            "SYNC_TARGET mode=%s size_KiB=%d master=%d received_MiBps=%.2f evals=%d eval_us=%.2f%n",
                            mode, size, i + 1, incoming * 1e9 / elapsed / 1048576.0, evals,
                            (double) evalUs / Math.max(1, evals));
                    System.out.printf(Locale.ROOT,
                            "SYNC_NODE mode=%s size_KiB=%d master=%d sets=%d set_us=%.2f cpu_cores=%.3f%n",
                            mode, size, i + 1, calls, (double) micros / Math.max(1, calls),
                            (after[i][2] - before[i][2]) * 1e3 / elapsed);
                }
                // Redis includes SET inside cursor scripts in commandstats.
                if (targetOnly)
                    assertEquals(measured.frames, setCalls);
                else
                    assertTrue(setCalls >= measured.frames);
                if (channels != null || runner != null)
                    assertEquals((double) measured.frames, timings().get("sent") - timing.get("sent"));
                var label = new java.util.StringJoiner(" ");
                timings().forEach(
                        (key, value) -> label.add(String.format(Locale.ROOT, "%s=%.3f", key, value - timing.get(key))));
                System.out.printf(Locale.ROOT, "SYNC_PATH mode=%s size_KiB=%d construct_ms=%.3f jvm_cores=%.3f %s%n",
                        mode, size, measured.constructNanos / 1e6, cpuCores, label);
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /** Disposable local sources only. Consume the actual PSYNC stream without a queue or a target. */
    private void measureReceiver(WorkerRedisConnectionProfilePort profiles, List<ClusterMaster> masters)
            throws Exception {
        var client = clusterClient(SOURCE_PORTS);
        var sessions = new ArrayList<SourceReplicationSession>();
        var readers = new ArrayList<java.util.concurrent.Future<Void>>();
        try (var source = client.connect(ByteArrayCodec.INSTANCE);
                var profile = profiles.get(1);
                var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            try {
                for (var master : masters) {
                    var session = new SourceReplicationSession(profile, master.endpoint(), Duration.ofSeconds(5));
                    sessions.add(session);
                    readers.add(executor.submit(() -> {
                        var full = assertInstanceOf(
                                io.github.susongyan.redisops.worker.protocol.ReplicationReply.FullResync.class,
                                session.startFull(901, channelId(master)));
                        session.drainRdb(full);
                        session.continueCommands(full.offset());
                        session.acknowledge(full.offset());
                        session.readTimeout(Duration.ofSeconds(1));
                        while (!Thread.currentThread().isInterrupted()) {
                            try {
                                session.acknowledge(session.readCommand().endOffset());
                            } catch (java.net.SocketTimeoutException idle) {
                                // SourceReplicationSession already sent the idle ACK.
                            }
                        }
                        return null;
                    }));
                }
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
                while (sessions.stream().anyMatch(session -> session.lastAckOffset() < 0)) {
                    for (var reader : readers)
                        if (reader.isDone())
                            reader.get();
                    assertTrue(System.nanoTime() < deadline, "PSYNC readers failed to start");
                    Thread.sleep(10);
                }
                for (int size : new int[]{1024, 1280}) {
                    var warm = new LargeWrites(source, masters, size);
                    warm.send(System.nanoTime(), System.nanoTime() + TimeUnit.SECONDS.toNanos(30),
                            warm.keys.length, false, null);
                    warm.awaitReceived();
                    sustainedBurst(null, null, source, null, masters, size, new LargeWrites(source, masters, size),
                            "PSYNC");
                    System.out.printf(Locale.ROOT, "SYNC_PATH mode=PSYNC size_KiB=%d readers=%d%n", size,
                            readers.size());
                    for (var reader : readers)
                        if (reader.isDone())
                            reader.get();
                }
            } finally {
                readers.forEach(reader -> reader.cancel(true));
                sessions.forEach(SourceReplicationSession::close);
            }
        } finally {
            client.shutdown();
        }
    }

    private static long[][] targetSetStats(StatefulRedisClusterConnection<byte[], byte[]> target) {
        var rows = new long[TARGET_PORTS.size()][6];
        for (int i = 0; i < rows.length; i++) {
            var node = target.getConnection("127.0.0.1", TARGET_PORTS.get(i)).sync();
            var cpu = node.info("cpu");
            rows[i][2] = Math.round(1e6 * (Double.parseDouble(infoField(cpu, "used_cpu_user"))
                    + Double.parseDouble(infoField(cpu, "used_cpu_sys"))));
            rows[i][3] = Long.parseLong(infoField(node.info("stats"), "total_net_input_bytes"));
            var info = node.info("commandstats");
            var eval = java.util.regex.Pattern.compile("cmdstat_eval:calls=([0-9]+),usec=([0-9]+)").matcher(info);
            if (eval.find()) {
                rows[i][4] = Long.parseLong(eval.group(1));
                rows[i][5] = Long.parseLong(eval.group(2));
            }
            var match = java.util.regex.Pattern.compile("cmdstat_set:calls=([0-9]+),usec=([0-9]+)").matcher(info);
            if (match.find()) {
                rows[i][0] = Long.parseLong(match.group(1));
                rows[i][1] = Long.parseLong(match.group(2));
            }
        }
        return rows;
    }

    private Map<String, Double> timings() {
        var row = new java.util.LinkedHashMap<String, Double>();
        for (String name : List.of("inbox_publish", "apply_pacer_wait", "cluster_target_queue_time",
                "cluster_target_send_time", "cluster_target_reply_time", "cluster_target_pipeline_wait",
                "cluster_window_cursor_time", "spool_force")) {
            var timers = probeMeters.find("sync_" + name).timers();
            row.put(name + "_ms", timers.stream().mapToDouble(t -> t.totalTime(TimeUnit.MILLISECONDS)).sum());
            row.put(name + "_count", (double) timers.stream().mapToLong(t -> t.count()).sum());
        }
        var sent = probeMeters.find("sync_cluster_target_flush_commands").summary();
        row.put("sent", sent == null ? 0.0 : sent.totalAmount());
        for (String path : List.of("locked", "threshold", "timer")) {
            var meter = probeMeters.find("sync_spool_force").tag("path", path).timer();
            row.put("force_" + path + "_ms", meter == null ? 0.0 : meter.totalTime(TimeUnit.MILLISECONDS));
        }
        return row;
    }

    /** Both runs use the same Lettuce connection pattern, key ring, payloads and submission schedule. */
    private static final class LargeWrites {
        private final StatefulRedisClusterConnection<byte[], byte[]> source;
        private final List<StatefulRedisConnection<byte[], byte[]>> nodes;
        private final byte[][] keys;
        private final byte[][] values;
        private final int perSample;
        private final ArrayDeque<java.util.concurrent.CompletableFuture<String>> pending = new ArrayDeque<>();
        private java.util.function.IntFunction<java.util.concurrent.CompletableFuture<String>> write;
        private long constructNanos;

        void targetOnly(StatefulRedisClusterConnection<byte[], byte[]> target, ClusterTargetChannels channels,
                List<ClusterMaster> destinations) {
            if (channels == null) {
                write = i -> target.async().set(keys[i], values[i]).toCompletableFuture();
                return;
            }
            var endpoints = new RedisEndpoint[keys.length];
            int[] slots = new int[keys.length];
            for (int i = 0; i < keys.length; i++) {
                int slot = RedisSlot.of(keys[i]);
                slots[i] = slot;
                endpoints[i] = destinations.stream().filter(m -> m.slotStart() <= slot && slot <= m.slotEnd())
                        .findFirst().orElseThrow().endpoint();
            }
            byte[] set = "SET".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
            write = i -> {
                long start = System.nanoTime();
                var command = new io.github.susongyan.redisops.worker.protocol.CommandPlan.PlannedCommand(
                        slots[i], List.of(set, keys[i], values[i]));
                constructNanos += System.nanoTime() - start;
                return channels.submit(endpoints[i], slots[i], List.of(command)).thenApply(done -> "OK");
            };
        }
        private int frames;
        private long held;
        private long infoNanos;
        private long headWaitNanos;
        private long drainNanos;

        LargeWrites(StatefulRedisClusterConnection<byte[], byte[]> source, List<ClusterMaster> masters, int sizeKiB) {
            this.source = source;
            nodes = masters.stream().map(m -> source.getConnection(m.endpoint().host(), m.endpoint().port()))
                    .toList();
            perSample = FIXED ? (sizeKiB == 1024 ? 384 : 320) : 1000;
            keys = new byte[24 * masters.size()][];
            values = new byte[keys.length][sizeKiB * 1024];
            var random = new Random(901);
            for (int i = 0; i < keys.length; i++) {
                keys[i] = keyOn(masters.get(i % masters.size()), "large-" + i)
                        .getBytes(java.nio.charset.StandardCharsets.US_ASCII);
                random.nextBytes(values[i]);
            }
        }

        void sample(long start, int sample, boolean sourceOnly) throws Exception {
            long window = start + TimeUnit.MILLISECONDS.toNanos((long) sample * perSample);
            long until = FIXED ? start + TimeUnit.SECONDS.toNanos(45) : window + TimeUnit.SECONDS.toNanos(1);
            send(window, until, perSample, sourceOnly, null);
        }

        void send(long window, long until, int count, boolean sourceOnly, AtomicInteger acknowledged)
                throws Exception {
            for (int tick = 0; tick < count; tick++) {
                if (pending.size() == 12) {
                    long before = System.nanoTime();
                    assertEquals("OK", pending.removeFirst().get(10, TimeUnit.SECONDS));
                    headWaitNanos += System.nanoTime() - before;
                }
                if (frames % 48 == 0)
                    awaitReplicaRoom(until, sourceOnly);
                long due = window + TimeUnit.MILLISECONDS.toNanos(tick);
                long wait;
                while ((wait = due - System.nanoTime()) > 0)
                    LockSupport.parkNanos(wait);
                if (System.nanoTime() >= until) {
                    if (FIXED && acknowledged == null)
                        fail("timed out submitting fixed workload");
                    break;
                }
                // By the next revolution this buffer's source reply has already been checked.
                int slot = frames % keys.length;
                java.nio.ByteBuffer.wrap(values[slot]).putInt(acknowledged == null ? frames : ~frames);
                var reply = write == null
                        ? source.async().set(keys[slot], values[slot]).toCompletableFuture()
                        : write.apply(slot);
                if (acknowledged != null)
                    reply.thenAccept(result -> {
                        if ("OK".equals(result) && System.nanoTime() <= until)
                            acknowledged.incrementAndGet();
                    });
                pending.addLast(reply);
                frames++;
            }
            long before = System.nanoTime();
            while (!pending.isEmpty())
                assertEquals("OK", pending.removeFirst().get(10, TimeUnit.SECONDS));
            drainNanos += System.nanoTime() - before;
        }

        // Preserve the replica output-buffer safety margin. Only the control run has no replica.
        private void awaitReplicaRoom(long until, boolean sourceOnly) throws InterruptedException {
            for (var node : nodes) {
                while (System.nanoTime() < until) {
                    long before = System.nanoTime();
                    String info = node.sync().info("replication");
                    infoNanos += System.nanoTime() - before;
                    if (sourceOnly) {
                        assertEquals("0", infoField(info, "connected_slaves"));
                        break;
                    }
                    long end = Long.parseLong(infoField(info, "master_repl_offset"));
                    if (end - replicaAck(info) < 128L * 1024 * 1024)
                        break;
                    before = System.nanoTime();
                    Thread.sleep(10);
                    held += System.nanoTime() - before;
                }
            }
        }

        void awaitReceived() throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            for (var node : nodes) {
                long end = masterOffset(node);
                while (replicaAck(node.sync().info("replication")) < end) {
                    assertTrue(System.nanoTime() < deadline, "PSYNC reader did not acknowledge the stream");
                    Thread.sleep(1);
                }
            }
        }

        void verify(StatefulRedisClusterConnection<byte[], byte[]> connection) {
            assertTrue(frames >= keys.length, "large probe did not fill the key ring");
            for (int i = 0; i < keys.length; i++)
                assertTrue(Arrays.equals(values[i], connection.sync().get(keys[i])), "large payload mismatch");
        }

        String timings() {
            return String.format(Locale.ROOT, " info_ms=%.3f head_wait_ms=%.3f drain_ms=%.3f",
                    infoNanos / 1e6, headWaitNanos / 1e6, drainNanos / 1e6);
        }
    }

    /** Sample while producing. An empty cursor gap after writes stop says nothing about the slope under load. */
    private void sustainedBurst(ClusterSyncTaskRunner runner, WorkerSyncTask limits,
            StatefulRedisClusterConnection<byte[], byte[]> source,
            StatefulRedisClusterConnection<byte[], byte[]> target,
            List<ClusterMaster> masters, int sizeKiB) throws Exception {
        sustainedBurst(runner, limits, source, target, masters, sizeKiB,
                new LargeWrites(source, masters, sizeKiB), runner == null ? "SOURCE" : "SPOOL");
    }

    private void sustainedBurst(ClusterSyncTaskRunner runner, WorkerSyncTask limits,
            StatefulRedisClusterConnection<byte[], byte[]> source,
            StatefulRedisClusterConnection<byte[], byte[]> target,
            List<ClusterMaster> masters, int sizeKiB, LargeWrites writes, String mode) throws Exception {
        assertTrue(PROBE_SECONDS >= 3, "need at least two in-load samples");
        boolean sourceOnly = runner == null;
        var cursors = sourceOnly
                ? List.<byte[]>of()
                : masters.stream()
                        .map(m -> ClusterSlotKeyspace.cursor(limits.id(), channelId(m), m.slotStart())).toList();
        if (!sourceOnly)
            awaitLargeCursors(runner, target, cursors, offsets(writes));
        var acknowledged = new AtomicInteger();
        var heap = java.lang.management.ManagementFactory.getMemoryMXBean();
        var peak = new java.util.concurrent.atomic.AtomicLong();
        int offered = Math.multiplyExact(PROBE_SECONDS, 1000);
        var cpuBefore = cpuTicks();
        long start = System.nanoTime();
        long until = start + TimeUnit.SECONDS.toNanos(PROBE_SECONDS);
        long written;
        long confirmed;
        List<LoadSample> samples;
        try (var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var observations = executor.submit(() -> {
                var points = new ArrayList<LoadSample>();
                for (int second = 1; second < PROBE_SECONDS; second++) {
                    long due = start + TimeUnit.SECONDS.toNanos(second);
                    long wait;
                    while ((wait = due - System.nanoTime()) > 0)
                        TimeUnit.NANOSECONDS.sleep(wait);
                    peak.accumulateAndGet(heap.getHeapMemoryUsage().getUsed(), Math::max);
                    int replies = acknowledged.get();
                    long gap = sourceOnly ? 0 : cursorGapBytes(target, cursors, offsets(writes));
                    long now = System.nanoTime();
                    if (now >= until)
                        break;
                    points.add(new LoadSample(now - start, replies, gap,
                            sourceOnly ? 0 : runner.observe(SyncFlowMetrics.Reading.SPOOL),
                            sourceOnly ? 0 : runner.observe(SyncFlowMetrics.Reading.UNFLUSHED),
                            sourceOnly ? 0 : runner.observe(SyncFlowMetrics.Reading.ACK_GAP),
                            sourceOnly ? 0 : runner.observe(SyncFlowMetrics.Reading.APPLY_GAP)));
                }
                return points;
            });
            try {
                boolean receiving = "PSYNC".equals(mode);
                writes.send(start, until, offered, sourceOnly && !receiving, acknowledged);
                written = System.nanoTime();
                if (receiving)
                    writes.awaitReceived();
                if (!sourceOnly)
                    awaitLargeCursors(runner, target, cursors, offsets(writes));
                confirmed = System.nanoTime();
                samples = observations.get();
            } finally {
                observations.cancel(true);
            }
        }
        var cpuAfter = cpuTicks();
        if (cpuBefore.length > 0 && cpuAfter.length > 0) {
            long total = 0;
            for (int i = 0; i < 8; i++)
                total += cpuAfter[i] - cpuBefore[i];
            double idle = (cpuAfter[3] - cpuBefore[3]) * 100.0 / Math.max(1, total);
            double io = (cpuAfter[4] - cpuBefore[4]) * 100.0 / Math.max(1, total);
            System.out.printf(Locale.ROOT, "SYNC_CPU mode=%s size_KiB=%d host_idle_pct=%.2f host_iowait_pct=%.2f%n",
                    mode, sizeKiB, idle, io);
        }
        writes.verify(target == null ? source : target);
        assertTrue(samples.size() >= 2, "insufficient in-load samples");
        var first = samples.getFirst();
        var last = samples.getLast();
        double slope = (last.gap() - first.gap()) * 1e9 / (last.nanos() - first.nanos());
        for (var point : samples)
            System.out.printf(Locale.ROOT,
                    "SYNC_LOAD_SAMPLE mode=%s size_KiB=%d elapsed_ms=%.3f source_acks=%d gap_bytes=%d spool_bytes=%d unflushed=%d ack_gap=%d apply_gap=%d%n",
                    mode, sizeKiB, point.nanos() / 1e6, point.replies(), point.gap(),
                    point.spool(), point.unflushed(), point.ackGap(), point.applyGap());
        if (!sourceOnly) {
            var reserved = probeMeters.find("sync_cluster_target_pipeline_reserved").summary();
            var outstanding = probeMeters.find("sync_cluster_target_pipeline_outstanding").summary();
            System.out.printf(Locale.ROOT,
                    "SYNC_QUEUE mode=%s size_KiB=%d heap_sample_max_MiB=%.1f reserved_peak=%.0f in_flight_peak=%.0f%n",
                    mode, sizeKiB, peak.get() / 1048576.0, reserved == null ? 0 : reserved.max(),
                    outstanding == null ? 0 : outstanding.max());
        }
        System.out.printf(Locale.ROOT,
                "SYNC_LOAD_RESULT mode=%s size_KiB=%d seconds=%d limit_Bps=%d offered_ops=1000 submitted=%d "
                        + "source_acks=%d actual_ops=%.2f input=%s guard_ms=%.3f%s "
                        + "gap_slope_Bps=%s sampled_peak_gap_bytes=%d catchup_ms=%.3f confirmed_ops=%.2f verified_keys=%d%n",
                mode, sizeKiB, PROBE_SECONDS,
                sourceOnly ? 0 : limits.bandwidthLimitBytesPerSecond(), writes.frames, acknowledged.get(),
                (double) acknowledged.get() / PROBE_SECONDS,
                acknowledged.get() == offered ? "MET" : "INSUFFICIENT_INPUT", writes.held / 1e6, writes.timings(),
                sourceOnly ? "NA" : String.format(Locale.ROOT, "%.1f", slope),
                samples.stream().mapToLong(LoadSample::gap).max().orElseThrow(), (confirmed - written) / 1e6,
                writes.frames * 1e9 / (confirmed - start), writes.keys.length);
    }

    private static long[] cpuTicks() throws IOException {
        var stat = Path.of("/proc/stat");
        if (!Files.isReadable(stat))
            return new long[0];
        try (var reader = Files.newBufferedReader(stat)) {
            return Arrays.stream(reader.readLine().trim().split(" +")).skip(1).mapToLong(Long::parseLong).toArray();
        }
    }

    private record LoadSample(long nanos, int replies, long gap, long spool, long unflushed, long ackGap,
            long applyGap) {
    }

    private static long[] offsets(LargeWrites writes) {
        return writes.nodes.stream().mapToLong(ClusterSyncTaskRunnerIntegrationTest::masterOffset).toArray();
    }

    private long count(String name) {
        var summary = probeMeters.find(name).summary();
        return summary == null ? 0 : summary.count();
    }

    /** Sample in thirds by frame count or by time. Reuse 24 keys per source with a unique sequence in each payload. */
    private void largeBurst(ClusterSyncTaskRunner runner, WorkerSyncTask limits,
            StatefulRedisClusterConnection<byte[], byte[]> source,
            StatefulRedisClusterConnection<byte[], byte[]> target, List<ClusterMaster> masters,
            int sizeKiB, int segmentMiB, Path spoolDirectory) throws Exception {
        var writes = new LargeWrites(source, masters, sizeKiB);
        var nodes = writes.nodes;
        var cursors = masters.stream().map(m -> ClusterSlotKeyspace.cursor(limits.id(), channelId(m),
                m.slotStart())).toList();
        long[] ends = new long[nodes.size()];
        for (int i = 0; i < nodes.size(); i++)
            ends[i] = masterOffset(nodes.get(i));
        awaitLargeCursors(runner, target, cursors, ends);
        var cumulative = new java.util.StringJoiner(",");
        var gaps = new java.util.StringJoiner(",");
        var elapsed = new java.util.StringJoiner(",");
        var pipelineWait = probeMeters.get("sync_cluster_target_pipeline_wait").timer();
        double initialWait = pipelineWait.totalTime(TimeUnit.MILLISECONDS);
        long initialCommits = targetCommits(target);
        var flushes = probeMeters.find("sync_cluster_target_flush_commands").summary();
        long initialFlushes = flushes == null ? 0 : flushes.count();
        double initialSent = flushes == null ? 0 : flushes.totalAmount();
        long initialReads = count("sync_cluster_window_source_commands");
        long initialWindows = count("sync_cluster_window_checkpoint_commands");
        var pacer = probeMeters.find("sync_apply_pacer_wait").timer();
        long beforeParks = pacer == null ? 0 : pacer.count();
        double beforeWait = pacer == null ? 0 : pacer.totalTime(TimeUnit.MILLISECONDS);
        var heap = java.lang.management.ManagementFactory.getMemoryMXBean();
        long sampledHeap = heap.getHeapMemoryUsage().getUsed();
        long start;
        long written;
        long confirmed;
        String forces = "";
        try (var recording = FIXED ? new Recording() : null) {
            if (recording != null) {
                recording.enable("jdk.FileForce").withThreshold(Duration.ZERO).withoutStackTrace();
                recording.enable("jdk.GCHeapSummary").withoutStackTrace();
                recording.start();
            }
            start = System.nanoTime();
            written = start;
            for (int sample = 0; sample < 3; sample++) {
                writes.sample(start, sample, false);
                written = System.nanoTime();
                elapsed.add(Long.toString(TimeUnit.NANOSECONDS.toMillis(written - start)));
                cumulative.add(Integer.toString(writes.frames));
                for (int i = 0; i < nodes.size(); i++)
                    ends[i] = masterOffset(nodes.get(i));
                gaps.add(Long.toString(cursorGapBytes(target, cursors, ends)));
                sampledHeap = Math.max(sampledHeap, heap.getHeapMemoryUsage().getUsed());
            }
            awaitLargeCursors(runner, target, cursors, ends);
            confirmed = System.nanoTime();
            sampledHeap = Math.max(sampledHeap, heap.getHeapMemoryUsage().getUsed());
            if (recording != null) {
                recording.stop();
                assertEquals(writes.perSample * 3, writes.frames);
                forces = spoolForces(recording, spoolDirectory, dataDirectory.resolve("force-" + sizeKiB + ".jfr"),
                        sampledHeap);
            }
        }
        String pacing = pacer == null
                ? " pacer_wait_ms=NA pacer_parks=NA"
                : String.format(Locale.ROOT, " pacer_wait_ms=%.3f pacer_parks=%d",
                        pacer.totalTime(TimeUnit.MILLISECONDS) - beforeWait, pacer.count() - beforeParks);
        writes.verify(target);
        var keys = writes.keys;
        int frames = writes.frames;
        long held = writes.held;
        long bytes = (long) frames * sizeKiB * 1024;
        long commits = targetCommits(target) - initialCommits;
        assertTrue(commits > 0, "no target cursor commits observed");
        if (flushes != null) {
            long sent = Math.round(flushes.totalAmount() - initialSent);
            long flushCount = flushes.count() - initialFlushes;
            assertEquals(frames, sent, "each synthetic SET must traverse the shared target channel once");
            assertTrue(flushCount > 0);
            pacing += String.format(Locale.ROOT,
                    " target_flushes=%d frames_per_flush=%.2f window_reads=%d window_checkpoints=%d"
                            + " pipeline_wait_ms=%.3f pipeline_peak_since_start=%.0f",
                    flushCount, (double) sent / flushCount, count("sync_cluster_window_source_commands") - initialReads,
                    count("sync_cluster_window_checkpoint_commands") - initialWindows,
                    pipelineWait.totalTime(TimeUnit.MILLISECONDS) - initialWait,
                    probeMeters.get("sync_cluster_target_pipeline_outstanding").summary().max());
        }
        System.out.printf(Locale.ROOT,
                "SYNC_LARGE_BASELINE size_KiB=%d limit_Bps=%d spool_limit_bytes=%d offered_ops=1000 "
                        + "actual_ops=%.2f frames=%d payload_bytes=%d source_write_ms=%.3f replica_guard_ms=%.3f "
                        + "sample_ms=%s completed_total=%s cursor_gap_bytes=%s catchup_ms=%.3f "
                        + "segment_MiB=%d fixed=%b tmpfs=%b confirmed_ops=%.2f confirmed_MiB_s=%.2f%s "
                        + "pipeline=%d target_commits=%d frames_per_commit=%.2f verified_keys=%d final_gap_bytes=0%n",
                sizeKiB, limits.bandwidthLimitBytesPerSecond(), limits.spoolLimitBytes(),
                frames * 1e9 / (written - start),
                frames, bytes, (written - start) / 1e6, held / 1e6, elapsed, cumulative, gaps,
                (confirmed - written) / 1e6, segmentMiB, FIXED, TMPFS, frames * 1e9 / (confirmed - start),
                bytes * 1e9 / (confirmed - start) / (1024 * 1024), forces + writes.timings() + pacing,
                limits.incrementalApplyPipelineSize(), commits, frames / (double) commits, keys.length);
    }

    // During the isolated SET workload only the cursor uses EVAL. A master need not host any anchor.
    private static long targetCommits(StatefulRedisClusterConnection<byte[], byte[]> target) {
        long calls = 0;
        for (int port : TARGET_PORTS) {
            var matcher = java.util.regex.Pattern.compile("cmdstat_eval:calls=(\\d+)")
                    .matcher(target.getConnection("127.0.0.1", port).sync().info("commandstats"));
            if (matcher.find())
                calls += Long.parseLong(matcher.group(1));
        }
        return calls;
    }

    /** FileForce durations overlap across channels. Count only the test's plaintext incremental segments. */
    private static String spoolForces(Recording recording, Path spoolDirectory, Path trace, long sampledHeap)
            throws IOException {
        recording.dump(trace);
        var all = new LongSummaryStatistics();
        var timer = new LongSummaryStatistics();
        var reader = new LongSummaryStatistics();
        for (var event : RecordingFile.readAllEvents(trace)) {
            if ("jdk.GCHeapSummary".equals(event.getEventType().getName()))
                sampledHeap = Math.max(sampledHeap, event.getLong("heapUsed"));
            if (!"jdk.FileForce".equals(event.getEventType().getName()))
                continue;
            String path = event.getString("path");
            if (path == null || !path.endsWith(".pseg") || !Path.of(path).startsWith(spoolDirectory))
                continue;
            long nanos = event.getDuration().toNanos();
            all.accept(nanos);
            var thread = event.getThread();
            String name = thread == null ? null : thread.getJavaName();
            if (name != null && name.startsWith("sync-spool-fsync"))
                timer.accept(nanos);
            else if (name != null && name.startsWith("redis-cluster-sync-"))
                reader.accept(nanos);
        }
        assertTrue(all.getCount() > 0, "JFR did not observe a spool segment force");
        return String.format(Locale.ROOT,
                " jvm_heap_sample_max_MiB=%.1f force_count=%d force_total_ms=%.3f force_max_ms=%.3f timer_force_count=%d timer_force_ms=%.3f "
                        + "reader_force_count=%d reader_force_ms=%.3f",
                sampledHeap / 1048576.0, all.getCount(), all.getSum() / 1e6, all.getMax() / 1e6,
                timer.getCount(), timer.getSum() / 1e6,
                reader.getCount(), reader.getSum() / 1e6);
    }

    private static long cursorGapBytes(StatefulRedisClusterConnection<byte[], byte[]> target,
            List<byte[]> cursors, long[] ends) {
        long gap = 0;
        for (int i = 0; i < cursors.size(); i++) {
            var checkpoint = TargetCheckpoint.decode(target.sync().get(cursors.get(i)));
            gap += Math.max(0, ends[i] - checkpoint.appliedOffset());
        }
        return gap;
    }

    private static void awaitLargeCursors(ClusterSyncTaskRunner runner,
            StatefulRedisClusterConnection<byte[], byte[]> target, List<byte[]> cursors, long[] ends)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        while (cursorGapBytes(target, cursors, ends) != 0) {
            assertTrue(System.nanoTime() < deadline && runner.lastFailure() == null,
                    () -> "large probe failed to catch up in phase " + runner.phase());
            Thread.sleep(2);
        }
    }

    /** Continue the baseline with an empty local spool. Cut only the Worker's path to one anchor. */
    @Test
    @EnabledIfEnvironmentVariable(named = "SYNC_CLUSTER_OUTAGE_PROBE", matches = "true")
    void spoolsThroughAnAnchorOutageAndResumes() throws Exception {
        var task = task(901, 1, 2, "epoch-cluster-spool-baseline");
        var saved = new ObjectMapper().readTree(Files.readString(assignmentPath()));
        assertEquals(task.fullSyncEpoch(), saved.path("epoch").asText());
        List<WorkerSyncChannelCheckpoint> records = new ArrayList<>();
        saved.path("anchors").fields().forEachRemaining(e -> records.add(new WorkerSyncChannelCheckpoint(
                task.id(), e.getKey(), null, e.getValue().asText(), null, -1, -1, "FULL_SYNCING", null, null)));
        assertTrue(!records.isEmpty());
        assignments.put(task.fullSyncEpoch(), records);
        verifyAnchorOutage(task);
    }

    private static Path assignmentPath() {
        return Path.of(System.getenv("SYNC_IT_ASSIGNMENT_DIR"), "anchors.json");
    }

    @Test
    void hybridBuffersDuringAnAnchorOutageWithoutAcknowledgingUnconfirmedCommands() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        var task = task(902, 1, 2, "epoch-cluster-hybrid-outage", "{}", "[\"*\"]", 100,
                50_000, 64L * 1024 * 1024, 100_000_000L, "HYBRID");
        try (var first = runner(task, false, clusterProfiles(), keyRing())) {
            first.prepare();
            first.leaseAcquired(runtime(task.id(), 1));
            first.prepareFreshTarget();
            first.start();
            awaitPhase(first, "CAUGHT_UP");
            first.pause();
        }
        verifyAnchorOutage(task);
    }

    private void verifyAnchorOutage(WorkerSyncTask task) throws Exception {
        assertNotNull(System.getenv("SYNC_IT_CLUSTER_SOURCE_PORTS"));
        assertNotNull(System.getenv("SYNC_IT_CLUSTER_TARGET_PORTS"));
        assertTrue(java.util.Collections.disjoint(SOURCE_PORTS, TARGET_PORTS));
        var direct = new RedisDataEndpointResolver(5000);
        var profiles = clusterProfiles();
        var sources = localMasters(direct, profiles.get(1), SOURCE_PORTS);
        var destinations = localMasters(direct, profiles.get(2), TARGET_PORTS);
        var first = sources.stream().min(Comparator.comparingInt(ClusterMaster::slotStart)).orElseThrow();
        var last = sources.stream().max(Comparator.comparingInt(ClusterMaster::slotStart)).orElseThrow();
        var anchorNode = destinations.stream().filter(node -> node.slotStart() == first.slotStart())
                .findFirst().orElseThrow();
        assertTrue(last.slotStart() > anchorNode.slotEnd(), "a healthy channel must have its own anchor");
        String channel = channelId(first);
        String counter = keyOn(first, "outage");
        String healthy = keyOn(last, "outage-healthy");
        var sourceClient = clusterClient(SOURCE_PORTS);
        var targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect();
                var target = targetClient.connect();
                var proxy = new TargetRejectingProxy(anchorNode.endpoint().port())) {
            var node = source.getConnection(first.endpoint().host(), first.endpoint().port());
            var anchor = target.getConnection(anchorNode.endpoint().host(), anchorNode.endpoint().port());
            var inherited = channelCursor(anchor, task.id(), channel, first.slotStart());
            assertEquals(task.fullSyncEpoch(), inherited.epoch());
            assertEquals(1, inherited.generation());
            assertEquals("0", infoField(node.sync().info("replication"), "connected_slaves"));
            var port = new AtomicInteger(proxy.port());
            var resolutions = new AtomicInteger();
            var routed = throughProxy(direct, () -> {
                resolutions.incrementAndGet();
                return port.get();
            }, task.targetClusterId(), first.slotStart());
            try (var runner = runner(task, true, profiles, keyRing(), mock(WorkerSyncExecutionPort.class),
                    mock(SyncRunnerStateReporter.class), routed)) {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 2));
                runner.leaseRenewed(Duration.ofMinutes(2));
                runner.resume();
                awaitPhase(runner, "CAUGHT_UP");
                // Settle a non-idempotent write on this generation before the first failed EVAL.
                assertTrue(source.sync().incr(counter) == 1);
                long warm = masterOffset(node);
                await(() -> channelCursor(anchor, task.id(), channel, first.slotStart()).appliedOffset() >= warm,
                        runner);
                assertTrue("1".equals(target.sync().get(counter)));
                int before = resolutions.get();
                var endpoint = new RedisEndpoint(anchorNode.endpoint().host(), proxy.port());
                assertTrue(hasSharedChannel(runner, endpoint), "warm write did not use the proxy");
                long cut = System.nanoTime();
                proxy.close();
                // This scenario covers an outage BEFORE a write, not loss of an INCR reply.
                // If the writer races the idle EOF it must block on the unknown outcome.
                await(() -> !hasSharedChannel(runner, endpoint), runner);
                var confirmed = channelCursor(anchor, task.id(), channel, first.slotStart());
                long spoolBefore = runner.spoolBytes();
                source.sync().incr(counter);
                await(() -> resolutions.get() > before, runner);
                // Keep the proxy down beyond the old session rebuild budget. A later burst must still
                // be received while replication ACK stays at or behind this channel's confirmed cursor.
                Thread.sleep(5000);
                int frames = 8;
                int payloadBytes = 256 * 1024;
                for (int i = 0; i < frames; i++) {
                    source.sync().set(counter + "-" + i, Integer.toString(i).repeat(payloadBytes));
                    source.sync().incr(counter);
                }
                long end = masterOffset(node);
                source.sync().incr(healthy);
                await(() -> "1".equals(target.sync().get(healthy)), runner);
                await(() -> runner.spoolBytes() - spoolBefore >= (long) frames * payloadBytes, runner);
                assertTrue(replicaAck(node.sync().info("replication")) <= confirmed.appliedOffset(),
                        "spooled commands cannot raise ACK during the outage");
                long growth = runner.spoolBytes() - spoolBefore;
                assertTrue(growth >= (long) frames * payloadBytes, "outage writes missing from spool");
                assertEquals(confirmed, channelCursor(anchor, task.id(), channel, first.slotStart()));
                assertTrue("1".equals(target.sync().get(counter)));
                assertEquals(0L, target.sync().exists(counter + "-0"));

                long restored = System.nanoTime();
                port.set(anchorNode.endpoint().port());
                await(() -> channelCursor(anchor, task.id(), channel, first.slotStart()).appliedOffset() >= end,
                        runner);
                long caughtUp = System.nanoTime();
                await(() -> replicaAck(node.sync().info("replication")) >= end, runner);
                for (int i = 0; i < frames; i++)
                    assertTrue(Integer.toString(i).repeat(payloadBytes).equals(target.sync().get(counter + "-" + i)),
                            "outage payload mismatch");
                assertTrue(Integer.toString(frames + 2).equals(target.sync().get(counter)), "INCR lost or repeated");
                System.out.printf(Locale.ROOT,
                        "%s outage_ms=%.3f catchup_ms=%.3f spool_growth_bytes=%d "
                                + "ack_covered_bytes=%d cursor_drift=0 verified_incr=%d verified_values=%d healthy_channel=1%n",
                        task.streamFull() ? "SYNC_HYBRID_OUTAGE" : "SYNC_OUTAGE",
                        (restored - cut) / 1e6, (caughtUp - restored) / 1e6, growth, end - confirmed.appliedOffset(),
                        frames + 2, frames);
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    private static long replicaAck(String info) {
        assertEquals("1", infoField(info, "connected_slaves"));
        var matcher = java.util.regex.Pattern.compile("(?:^|,)offset=(\\d+)")
                .matcher(infoField(info, "slave0"));
        assertTrue(matcher.find(), "replica ACK missing from INFO replication");
        return Long.parseLong(matcher.group(1));
    }

    private static List<ClusterMaster> localMasters(RedisDataEndpointResolver resolver,
            WorkerRedisConnectionProfile profile, List<Integer> ports) throws IOException {
        try (profile) {
            var masters = resolver.resolveClusterMasters(profile);
            assertEquals(3, masters.size());
            assertEquals(Set.copyOf(endpoints(ports)),
                    Set.copyOf(masters.stream().map(master -> master.endpoint().address()).toList()));
            return masters;
        }
    }

    private static List<ClusterMaster> emptyLocalMasters(RedisDataEndpointResolver resolver,
            WorkerRedisConnectionProfile profile, List<Integer> ports) throws IOException {
        var masters = localMasters(resolver, profile, ports);
        for (int port : ports) {
            RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
            try (var connection = client.connect()) {
                assertEquals(0L, connection.sync().dbsize(), "baseline requires empty masters");
            } finally {
                client.shutdown();
            }
        }
        return masters;
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"SPOOL", "MEMORY", "HYBRID"})
    void copiesAllSourceMastersAndRecoversFromClusterCheckpoints(String mode) throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("{orders}:one", "order-1");
            sourceCommands.hset("{accounts}:profile", "name", "redis-ops");
            sourceCommands.rpush("{events}:queue", "created", "paid");
            sourceCommands.set("{binary}:value", "payload");
            for (int i = 0; i < 300; i++)
                sourceCommands.set("cluster-full:" + i, "value-" + i);

            WorkerSyncTask task = task(193, 1, 2, "epoch-cluster-it",
                    v3() ? "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}" : "{}",
                    "[\"*\"]", 100, 50_000, 64L * 1024 * 1024, 100_000_000L, mode);
            WorkerRedisConnectionProfilePort profiles = clusterProfiles();
            String keyRing = keyRing();
            ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing);
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "order-1".equals(targetCommands.get("{orders}:one"))
                        && "redis-ops".equals(targetCommands.hget("{accounts}:profile", "name"))
                        && List.of("created", "paid").equals(targetCommands.lrange("{events}:queue", 0, -1))
                        && "value-299".equals(targetCommands.get("cluster-full:299")), runner);

                sourceCommands.incr("{orders}:counter");
                sourceCommands.lpush("{events}:queue", "received");
                sourceCommands.set("{accounts}:incremental", "copied");
                // Exercise the actual shared transport with different reply types and a value
                // larger than the retired 1 MiB chunk. Never print the payload on mismatch.
                String large = "a".repeat(1280 * 1024);
                sourceCommands.set("{accounts}:ttl", large, io.lettuce.core.SetArgs.Builder.px(120_000));
                sourceCommands.hset("{accounts}:profile", "state", "active");
                sourceCommands.sadd("{events}:members", "m1", "m2");
                sourceCommands.srem("{events}:members", "m1");
                sourceCommands.zadd("{orders}:ranking", 12, "m2");
                sourceCommands.del("{binary}:value");
                await(() -> large.equals(targetCommands.get("{accounts}:ttl"))
                        && targetCommands.pttl("{accounts}:ttl") > 0
                        && "active".equals(targetCommands.hget("{accounts}:profile", "state"))
                        && java.util.Set.of("m2").equals(targetCommands.smembers("{events}:members"))
                        && Double.valueOf(12).equals(targetCommands.zscore("{orders}:ranking", "m2"))
                        && targetCommands.get("{binary}:value") == null
                        && "1".equals(targetCommands.get("{orders}:counter"))
                        && List.of("received", "created", "paid")
                                .equals(targetCommands.lrange("{events}:queue", 0, -1))
                        && "copied".equals(targetCommands.get("{accounts}:incremental")), runner);

                runner.pause();
                sourceCommands.incr("{orders}:paused");
                if (v3())
                    sourceCommands.eval("redis.call('INCR',KEYS[1]); redis.call('INCR',KEYS[2]); return 1",
                            io.lettuce.core.ScriptOutputType.INTEGER, new String[]{"{orders}:tx-a", "{orders}:tx-b"});
                Thread.sleep(500);
                assertEquals(null, targetCommands.get("{orders}:paused"));
                if (v3())
                    assertEquals(null, targetCommands.get("{orders}:tx-a"));
                runner.resume();
                await(() -> "1".equals(targetCommands.get("{orders}:paused")), runner);
                if (v3())
                    await(() -> "1".equals(targetCommands.get("{orders}:tx-a"))
                            && "1".equals(targetCommands.get("{orders}:tx-b")), runner);
                // Business values may be visible before checkpoint confirmation. This is the
                // confirmed-boundary recovery test; interrupted pending is tested separately.
                runner.pause();
            } finally {
                runner.close();
            }

            ClusterSyncTaskRunner recovered = runner(task, true, profiles, keyRing);
            try {
                recovered.prepare();
                recovered.leaseAcquired(runtime(task.id(), 2));
                recovered.resume();
                Thread.sleep(500);
                assertEquals("1", targetCommands.get("{orders}:counter"),
                        "checkpoint recovery must not replay a committed INCR");
                if (v3()) {
                    assertEquals("1", targetCommands.get("{orders}:tx-a"));
                    assertEquals("1", targetCommands.get("{orders}:tx-b"));
                }
                sourceCommands.incr("{orders}:counter");
                sourceCommands.lpush("{events}:queue", "recovered");
                await(() -> "2".equals(targetCommands.get("{orders}:counter"))
                        && "recovered".equals(targetCommands.lindex("{events}:queue", 0)), recovered);
            } finally {
                recovered.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void convertsStandaloneToClusterAndSplitsSafeMultiKeyWrites() throws Exception {
        flushStandalone(STANDALONE_SOURCE);
        flushMasters(TARGET_PORTS);
        RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:" + STANDALONE_SOURCE);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().mset(Map.of("{north}:one", "n1", "{south}:one", "s1"));
            source.sync().set("{west}:full", "w1");
            WorkerSyncTask task = task(194, 3, 2, "epoch-standalone-cluster");
            WorkerRedisConnectionProfilePort profiles = clusterId -> {
                if (clusterId == 3)
                    return new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.STANDALONE,
                            List.of("127.0.0.1:" + STANDALONE_SOURCE), null, null, "NONE", null);
                return new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.CLUSTER, endpoints(TARGET_PORTS),
                        null, null, "NONE", null);
            };
            ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "n1".equals(target.sync().get("{north}:one"))
                        && "s1".equals(target.sync().get("{south}:one"))
                        && "w1".equals(target.sync().get("{west}:full")), runner);

                source.sync().mset(Map.of("{north}:two", "n2", "{south}:two", "s2"));
                await(() -> "n2".equals(target.sync().get("{north}:two"))
                        && "s2".equals(target.sync().get("{south}:two")), runner);
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-041 §1 / §2 on a Cluster target: the full RDB of a 7.x source is encoded for the version
     * its masters name, each value lands on its slot's master with its TTL, incremental commands of
     * the old syntax go on on top, and a value with no re-encoding fails the task naming the key
     * and the type. Disposable instances only (standalone source on 7.x, Cluster target below 7.0).
     */
    @Test
    void reEncodesTheFullRdbForAClusterTargetOlderThan7() throws Exception {
        flushStandalone(STANDALONE_SOURCE);
        flushMasters(TARGET_PORTS);
        RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:" + STANDALONE_SOURCE);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            String sourceVersion = infoField(sourceCommands.info("server"), "redis_version");
            assumeTrue(major(sourceVersion) >= 7, "a 7.x source is needed, not " + sourceVersion);
            String targetVersion = null;
            for (int port : TARGET_PORTS) {
                String nodeVersion = nodeVersion(port);
                assumeTrue(major(nodeVersion) < 7,
                        "a target master below 7.0 is needed, not " + nodeVersion + " on " + port);
                assertTrue(targetVersion == null || targetVersion.equals(nodeVersion),
                        "the masters of the fixture differ: " + targetVersion + " and " + nodeVersion);
                targetVersion = nodeVersion;
            }
            // A tag per type, so the values spread over the masters; and one key without a tag.
            sourceCommands.set("{a}:str", "plain");
            sourceCommands.setex("{a}:ttl", 600, "with a ttl");
            sourceCommands.rpush("{b}:list", "a", "b", "c");
            sourceCommands.expire("{b}:list", 600);
            sourceCommands.hset("{c}:hash", "field", "value");
            sourceCommands.expire("{c}:hash", 600);
            sourceCommands.zadd("{d}:zset", 1.5, "one");
            sourceCommands.sadd("{e}:set", "x", "y");
            sourceCommands.sadd("dg:plain:set", "1", "2", "3");
            sourceCommands.set("dg:plain:str", "x".repeat(200));

            WorkerSyncTask task = task(198, 3, 2, "epoch-standalone-cluster-downgrade");
            ClusterSyncTaskRunner runner = runner(task, false, mixedProfiles(), keyRing());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();

                await(() -> "plain".equals(targetCommands.get("{a}:str")), runner);
                List<String> keys = List.of("{a}:str", "{a}:ttl", "{b}:list", "{c}:hash", "{d}:zset", "{e}:set",
                        "dg:plain:set", "dg:plain:str");
                assertEquals(List.of("string", "string", "list", "hash", "zset", "set", "set", "string"),
                        keys.stream().map(targetCommands::type).toList());
                assertEquals(sourceCommands.get("{a}:str"), targetCommands.get("{a}:str"));
                assertEquals("x".repeat(200), targetCommands.get("dg:plain:str"));
                assertEquals(List.of("a", "b", "c"), targetCommands.lrange("{b}:list", 0, -1));
                assertEquals(Map.of("field", "value"), targetCommands.hgetall("{c}:hash"));
                assertEquals(sourceCommands.zrangeWithScores("{d}:zset", 0, -1),
                        targetCommands.zrangeWithScores("{d}:zset", 0, -1));
                assertEquals(sourceCommands.smembers("{e}:set"), targetCommands.smembers("{e}:set"));
                assertEquals(sourceCommands.smembers("dg:plain:set"), targetCommands.smembers("dg:plain:set"));
                for (String key : List.of("{a}:ttl", "{b}:list", "{c}:hash")) {
                    assertTrue(targetCommands.pttl(key) > 0, key + " lost its TTL");
                    assertTrue(targetCommands.pttl(key) <= 600_000, key + " got the wrong TTL");
                }
                // The target rebuilt the compact encodings of a 5.x server.
                assertEquals("quicklist", targetCommands.objectEncoding("{b}:list"));
                assertEquals("ziplist", targetCommands.objectEncoding("{c}:hash"));
                assertEquals("ziplist", targetCommands.objectEncoding("{d}:zset"));
                assertEquals("intset", targetCommands.objectEncoding("dg:plain:set"));

                sourceCommands.rpush("{b}:list", "d");
                sourceCommands.hset("{c}:hash", "field2", "value2");
                sourceCommands.incr("dg:plain:counter");
                await(() -> List.of("a", "b", "c", "d").equals(targetCommands.lrange("{b}:list", 0, -1))
                        && "value2".equals(targetCommands.hget("{c}:hash", "field2"))
                        && "1".equals(targetCommands.get("dg:plain:counter")), runner);
            } finally {
                runner.close();
            }

            // A stream has no re-encoding for a target below 7.0: the task fails on it and the
            // record names the key and the type. Streams are type 19 up to 7.1 and type 21 from 7.2.
            sourceCommands.xadd("{f}:events", Map.of("type", "created"));
            WorkerSyncTask streamTask = task(199, 3, 2, "epoch-standalone-cluster-stream");
            SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
            ClusterSyncTaskRunner failing = runner(streamTask, false, mixedProfiles(), keyRing(),
                    mock(WorkerSyncExecutionPort.class), reporter, new RedisDataEndpointResolver(5000));
            try {
                failing.prepare();
                failing.leaseAcquired(runtime(streamTask.id(), 1));
                failing.prepareFreshTarget();
                failing.start();
                awaitPhase(failing, "FAILED");
                String stream = "cannot deliver RDB type "
                        + (major(sourceVersion) == 7 && minor(sourceVersion) < 2 ? 19 : 21) + " (stream)";
                // last_error is the phase and the chain; the event names the channel in front, and
                // the runner's own record its source.
                assertTrue(failing.lastFailure().contains("source (RedisEndpoint[host=127.0.0.1, port="
                        + STANDALONE_SOURCE + "], RDB "), failing.lastFailure());
                assertTrue(failing.lastFailure().contains(stream), failing.lastFailure());
                ArgumentCaptor<String> lastError = ArgumentCaptor.forClass(String.class);
                verify(reporter).transition(eq(streamTask.id()), eq(SyncContractStatus.FAILED), isNull(), isNull(),
                        lastError.capture(), startsWith("Cluster channel failed: source (FULL_SYNCING): " + stream));
                assertTrue(lastError.getValue().startsWith("FULL_SYNCING: "), lastError.getValue());
                assertTrue(lastError.getValue().contains("to target Redis " + major(targetVersion) + "."
                        + minor(targetVersion) + " (RDB version 9)"), lastError.getValue());
                assertTrue(lastError.getValue().contains("; key={f}:events"), lastError.getValue());
            } finally {
                failing.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-041 §1 & ADR-045 on a Cluster target: a 6.0+ master propagates {@code INCRBYFLOAT} as
     * {@code SET key <new value> KEEPTTL}, and {@code KEEPTTL} exists from 6.0 only (not rewritten
     * by Class A). The worker forwards the command as it travelled, the master that owns the key
     * refuses it, and the channel blocks with the key, the command name as the source propagated
     * it, the error word and the node in the record. Disposable instances only (standalone source
     * on 7.x, Cluster target before 6.0).
     */
    @Test
    void anIncrbyfloatA7xSourceRewroteBlocksAClusterTargetBefore60WithTheNodeInTheRecord() throws Exception {
        flushStandalone(STANDALONE_SOURCE);
        flushMasters(TARGET_PORTS);
        RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:" + STANDALONE_SOURCE);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            String sourceVersion = infoField(sourceCommands.info("server"), "redis_version");
            assumeTrue(major(sourceVersion) >= 7, "a 7.x source is needed, not " + sourceVersion);
            for (int port : TARGET_PORTS)
                assumeTrue(olderThan(nodeVersion(port), 6, 0),
                        "a target master before 6.0 is needed, not " + port);
            sourceCommands.set("{a}:str", "plain");
            WorkerSyncTask task = task(202, 3, 2, "epoch-standalone-cluster-keepttl");
            SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            ClusterSyncTaskRunner runner = runner(task, false, mixedProfiles(), keyRing(), sync, reporter,
                    new RedisDataEndpointResolver(5000));
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "plain".equals(targetCommands.get("{a}:str"))
                        && "CAUGHT_UP".equals(runner.phase()), runner);

                sourceCommands.incrbyfloat("{a}:float", 1.5);
                awaitPhase(runner, "BLOCKED");
                // What shares the batch with the refused command is not fixed, so neither the
                // index nor what took effect ahead of it is asserted; the node is always named.
                String versions = TargetCommandRejectedException.parameterVersions("SET", "ERR");
                ArgumentCaptor<String> events = ArgumentCaptor.forClass(String.class);
                verify(sync, atLeastOnce()).appendTaskEvent(eq(task.id()), anyString(), events.capture());
                String poison = events.getAllValues().stream()
                        .filter(line -> line.startsWith("TARGET_COMMAND_REJECTED ")).findFirst()
                        .orElseThrow(() -> new AssertionError(
                                "no TARGET_COMMAND_REJECTED event among " + events.getAllValues()));
                assertTrue(poison.matches("TARGET_COMMAND_REJECTED key=\\{a}:float command=SET error=ERR "
                        + "index=\\d+ rejected=\\d+ node=127\\.0\\.0\\.1:75\\d\\d"
                        + java.util.regex.Pattern.quote(" 参数版本：" + versions)), poison);
                // The reporter gets the chain as the blocked reason's detail; last_error names the
                // channel and its source in front of it.
                ArgumentCaptor<String> detail = ArgumentCaptor.forClass(String.class);
                verify(reporter).transition(eq(task.id()), eq(SyncContractStatus.BLOCKED), isNull(),
                        eq("BLOCKED_TARGET_COMMAND_REJECTED"), detail.capture(),
                        startsWith("Cluster channel blocked: "));
                assertTrue(detail.getValue().matches(".+: the target kept refusing a command of the batch: "
                        + "target rejected SET at index \\d+ \\(ERR, (nothing applied|after other commands "
                        + "took effect), node 127\\.0\\.0\\.1:75\\d\\d\\)"
                        + java.util.regex.Pattern.quote("；参数版本：" + versions)), detail.getValue());
                assertTrue(runner.lastFailure().endsWith("): " + detail.getValue()), runner.lastFailure());
                assertNull(targetCommands.get("{a}:float"), "the refused command must not take effect");
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-045 Class A on a Cluster target: all four Class A rules ({@code SET PXAT/EXAT} via
     * {@code SETEX/PSETEX/SET EX/EXAT}, {@code XADD NOMKSTREAM}, {@code LMOVE RIGHT LEFT} within
     * one hash slot, and v10 -&gt; v9 {@code RESTORE} payload re-encoding) automatically succeed
     * across target masters when downgrading from 7.x to &lt;6.2.
     */
    @Test
    void classARewritesSucceedAgainstAClusterTargetBefore62() throws Exception {
        flushStandalone(STANDALONE_SOURCE);
        flushMasters(TARGET_PORTS);
        RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:" + STANDALONE_SOURCE);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            String sourceVersion = infoField(sourceCommands.info("server"), "redis_version");
            assumeTrue(major(sourceVersion) >= 7, "a 7.x source is needed, not " + sourceVersion);
            for (int port : TARGET_PORTS)
                assumeTrue(olderThan(nodeVersion(port), 6, 2),
                        "a target master before 6.2 is needed, not " + port);
            sourceCommands.set("{a}:plain", "ok");
            sourceCommands.rpush("{a}:lsrc", "x", "y");
            sourceCommands.hset("{b}:src-hash", Map.of("k1", "v1", "k2", "v2"));
            WorkerSyncTask task = task(207, 3, 2, "epoch-standalone-cluster-class-a",
                    "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}");
            ClusterSyncTaskRunner runner = runner(task, false, mixedProfiles(), keyRing());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "ok".equals(targetCommands.get("{a}:plain"))
                        && "CAUGHT_UP".equals(runner.phase()), runner);

                sourceCommands.setex("{a}:setex", 600, "v1");
                sourceCommands.psetex("{b}:psetex", 600_000, "v2");
                sourceCommands.set("{c}:exat", "v3", SetArgs.Builder.exAt(Instant.now().getEpochSecond() + 600));
                sourceCommands.xadd("{a}:stream", Map.of("init", "1"));
                sourceCommands.xadd("{a}:stream", new XAddArgs().nomkstream(), Map.of("NOMKSTREAM", "val"));
                assertEquals("y", sourceCommands.lmove("{a}:lsrc", "{a}:ldst", LMoveArgs.Builder.rightLeft()));
                byte[] hashDump = sourceCommands.dump("{b}:src-hash");
                sourceCommands.restore("{c}:rest-hash", hashDump, new RestoreArgs().ttl(600_000).replace(true));

                await(() -> "v1".equals(targetCommands.get("{a}:setex"))
                        && "v2".equals(targetCommands.get("{b}:psetex"))
                        && "v3".equals(targetCommands.get("{c}:exat"))
                        && Map.of("k1", "v1", "k2", "v2").equals(targetCommands.hgetall("{c}:rest-hash")), runner);

                assertTrue(targetCommands.pttl("{a}:setex") > 0);
                assertTrue(targetCommands.pttl("{b}:psetex") > 0);
                assertTrue(targetCommands.pttl("{c}:exat") > 0);
                assertTrue(targetCommands.pttl("{c}:rest-hash") > 0);
                assertEquals(List.of("x"), targetCommands.lrange("{a}:lsrc", 0, -1));
                assertEquals(List.of("y"), targetCommands.lrange("{a}:ldst", 0, -1));
                var entries = targetCommands.xrange("{a}:stream", Range.unbounded());
                assertEquals(2, entries.size());
                assertEquals(Map.of("NOMKSTREAM", "val"), entries.get(1).getBody());
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void mergesClusterMasterChannelsIntoStandalone() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushStandalone(STANDALONE_TARGET);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClient targetClient = RedisClient.create("redis://127.0.0.1:" + STANDALONE_TARGET);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            source.sync().set("{alpha}:full", "a1");
            source.sync().hset("{beta}:hash", "field", "b1");
            source.sync().rpush("{gamma}:list", "g1", "g2");
            WorkerSyncTask task = task(195, 1, 4, "epoch-cluster-standalone");
            WorkerRedisConnectionProfilePort profiles = clusterId -> {
                if (clusterId == 1)
                    return new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.CLUSTER,
                            endpoints(SOURCE_PORTS),
                            null, null, "NONE", null);
                return new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.STANDALONE,
                        List.of("127.0.0.1:" + STANDALONE_TARGET), null, null, "NONE", null);
            };
            ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "a1".equals(target.sync().get("{alpha}:full"))
                        && "b1".equals(target.sync().hget("{beta}:hash", "field"))
                        && List.of("g1", "g2").equals(target.sync().lrange("{gamma}:list", 0, -1)), runner);

                source.sync().incr("{alpha}:counter");
                source.sync().hset("{beta}:hash", "next", "b2");
                await(() -> "1".equals(target.sync().get("{alpha}:counter"))
                        && "b2".equals(target.sync().hget("{beta}:hash", "next")), runner);
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void splitsOversizeKeysThroughSlotSafeTempKeys() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("small:str", "ok");
            sourceCommands.set("big:str", "x".repeat(8192));
            // One key per temp-naming case (§6.1): hash-tagged, untagged, untagged with '}'.
            String member = "m".repeat(100);
            for (int i = 0; i < 60; i++)
                sourceCommands.rpush("{bigtag}:list", member + ":" + i);
            sourceCommands.expire("{bigtag}:list", 600);
            for (int i = 0; i < 30; i++)
                sourceCommands.hset("big:plain:hash", "field:" + i, "v".repeat(200));
            for (int i = 0; i < 60; i++)
                sourceCommands.rpush("weird}big:list", member + ":" + i);
            // Incompressible value over the hard cap: skipped with an alert, never applied.
            var random = new java.util.Random(42);
            var huge = new StringBuilder(200_000);
            String alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
            for (int i = 0; i < 200_000; i++)
                huge.append(alphabet.charAt(random.nextInt(alphabet.length())));
            sourceCommands.set("huge:str", huge.toString());

            var task = task(197, 1, 2, "epoch-cluster-split", "{\"allowSafeSplit\":true}");
            WorkerRedisConnectionProfilePort profiles = clusterProfiles();
            String keyRing = keyRing();
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            // 4KB restore threshold, 8-command batches, 64KB hard cap.
            var split = new SplitKeySettings(4096, 4096, 8, 65536, false);
            ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing, sync, split);
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();

                await(() -> "ok".equals(targetCommands.get("small:str"))
                        && sourceCommands.get("big:str").equals(targetCommands.get("big:str"))
                        && sourceCommands.lrange("{bigtag}:list", 0, -1)
                                .equals(targetCommands.lrange("{bigtag}:list", 0, -1))
                        && sourceCommands.hgetall("big:plain:hash")
                                .equals(targetCommands.hgetall("big:plain:hash"))
                        && sourceCommands.lrange("weird}big:list", 0, -1)
                                .equals(targetCommands.lrange("weird}big:list", 0, -1)),
                        runner);
                assertTrue(targetCommands.pttl("{bigtag}:list") > 0, "TTL must survive the RENAME finalize");
                assertNull(targetCommands.get("huge:str"), "over-hard-cap key must be skipped");
                for (int port : TARGET_PORTS)
                    assertTrue(nodeKeys(port, "*ropstmppart*").isEmpty(),
                            "no split temp key residue on 127.0.0.1:" + port);
                verify(sync).appendTaskEvent(eq(task.id()), eq("sync:split"),
                        contains("SPLIT_KEY_SKIPPED"));

                // Splitting hands control back cleanly: incremental replication keeps working.
                sourceCommands.incr("{bigtag}:counter");
                await(() -> "1".equals(targetCommands.get("{bigtag}:counter")), runner);
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-040 §3 on a Cluster target: a channel whose batch is entirely skipped (keys outside the
     * include patterns) advances in memory only, and a drain writes the deferred anchor cursor —
     * once — before it returns. The test makes the carrying batch itself, with a second write, and
     * works in the second right after it (before ADR-043 the channel's own heartbeat key, written
     * once a second, was that batch); the five-second idle flush is covered by the standalone
     * runner.
     */
    @Test
    @EnabledIfEnvironmentVariable(named = "SYNC_IT_POLICY_VERSION", matches = "v3")
    void fullySkippedBatchesDeferTheChannelCursorUntilDrain() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("kept:{defer}:full", "copied");
            WorkerSyncTask task = task(196, 1, 2, "epoch-cluster-defer",
                    "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}", "[\"kept:*\"]");
            WorkerRedisConnectionProfilePort profiles = clusterProfiles();
            var resolver = new RedisDataEndpointResolver(5000);
            int slot = RedisSlot.of("kept:{defer}:full");
            var sourceRange = resolver.resolveClusterMasters(profiles.get(1)).stream()
                    .filter(range -> range.slotStart() <= slot && slot <= range.slotEnd()).findFirst()
                    .orElseThrow();
            int anchorSlot = sourceRange.slotStart();
            String channel = "master-" + (sourceRange.endpoint().host() + "-" + sourceRange.endpoint().port())
                    .replaceAll("[^A-Za-z0-9._-]", "_");
            RedisEndpoint anchorNode = resolver.resolveClusterMasters(profiles.get(2)).stream()
                    .filter(range -> range.slotStart() <= anchorSlot && anchorSlot <= range.slotEnd())
                    .map(RedisDataEndpointResolver.ClusterMaster::endpoint).findFirst().orElseThrow();
            RedisClient sourceNodeClient = RedisClient
                    .create("redis://" + sourceRange.endpoint().host() + ":" + sourceRange.endpoint().port());
            RedisClient anchorNodeClient = RedisClient.create("redis://" + anchorNode.host() + ":" + anchorNode.port());
            try (var sourceNode = sourceNodeClient.connect(); var anchor = anchorNodeClient.connect()) {
                ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing());
                try {
                    runner.prepare();
                    runner.leaseAcquired(runtime(task.id(), 1));
                    runner.prepareFreshTarget();
                    runner.start();
                    await(() -> "copied".equals(targetCommands.get("kept:{defer}:full")), runner);
                    sourceCommands.set("kept:{defer}:incremental", "copied");
                    await(() -> "copied".equals(targetCommands.get("kept:{defer}:incremental")), runner);
                    long before = channelCursor(anchor, task.id(), channel, anchorSlot).appliedOffset();
                    assertTrue(before > 0, "the carrying batch must have written the cursor");

                    // The window opens once the channel has consumed everything the master has
                    // propagated: one more carrying write, and right after it the channel sees
                    // nothing but this test's traffic for a second.
                    sourceCommands.set("kept:{defer}:again", "copied");
                    await(() -> channelCursor(anchor, task.id(), channel, anchorSlot).appliedOffset() > before,
                            runner);
                    await(() -> channelCursor(anchor, task.id(), channel, anchorSlot)
                            .appliedOffset() >= masterOffset(sourceNode), runner);
                    long carried = channelCursor(anchor, task.id(), channel, anchorSlot).appliedOffset();
                    long writes = sets(anchor);

                    // Fifty skipped keys: no cursor write while they are consumed.
                    for (int i = 0; i < 50; i++)
                        sourceCommands.set("skipped:{defer}:" + i, "must-not-copy");
                    long sourceOffset = masterOffset(sourceNode);
                    Thread.sleep(300);
                    assertEquals(carried, channelCursor(anchor, task.id(), channel, anchorSlot).appliedOffset(),
                            "a fully skipped batch must not write the cursor");
                    assertEquals(writes, sets(anchor), "no SET on the anchor node for a skipped batch");
                    assertNull(targetCommands.get("skipped:{defer}:49"));

                    // A drain writes what they deferred — once — before it returns.
                    assertTrue(runner.drain(Duration.ofSeconds(10)));
                    assertTrue(channelCursor(anchor, task.id(), channel, anchorSlot).appliedOffset() >= sourceOffset,
                            "a drain must write the deferred cursor");
                    assertEquals(writes + 1, sets(anchor), "the drain's single cursor write");
                } finally {
                    runner.close();
                }
            } finally {
                sourceNodeClient.shutdown();
                anchorNodeClient.shutdown();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-040 §3 on a cluster channel: the task row's batch size (5) bounds the commands in one pipeline
     * round and with it one cursor write; a row pushed through updateLimits that names no size returns the
     * channel to the worker default (100) from the next batch on. Forty INCRs on one hash tag - one source
     * master, one channel - queued while the apply gate is closed are at least eight batches of five and
     * then one batch of forty. Every batch with target commands starts with the anchor read-check, so
     * EVAL calls on the anchor node count batches; the upper bound of each count leaves room for a
     * cursor write that is not the burst's (the idle flush of a deferred cursor).
     */
    @Test
    void channelBatchesFollowTheTaskRowIncrementalBatchSize() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("{batch}:full", "copied");
            String policy = v3() ? "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}" : "{}";
            WorkerSyncTask task = task(197, 1, 2, "epoch-cluster-batch", policy, "[\"*\"]", 5);
            WorkerRedisConnectionProfilePort profiles = clusterProfiles();
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            var resolver = new RedisDataEndpointResolver(5000);
            var sourceRange = resolver.resolveClusterMasters(profiles.get(1)).stream()
                    .filter(range -> range.slotStart() <= RedisSlot.of("{batch}:full")
                            && RedisSlot.of("{batch}:full") <= range.slotEnd())
                    .findFirst().orElseThrow();
            int anchorSlot = sourceRange.slotStart();
            String channel = "master-" + (sourceRange.endpoint().host() + "-" + sourceRange.endpoint().port())
                    .replaceAll("[^A-Za-z0-9._-]", "_");
            RedisEndpoint anchorNode = resolver.resolveClusterMasters(profiles.get(2)).stream()
                    .filter(range -> range.slotStart() <= anchorSlot && anchorSlot <= range.slotEnd())
                    .map(RedisDataEndpointResolver.ClusterMaster::endpoint).findFirst().orElseThrow();
            RedisClient sourceNodeClient = RedisClient
                    .create("redis://" + sourceRange.endpoint().host() + ":" + sourceRange.endpoint().port());
            RedisClient anchorNodeClient = RedisClient.create("redis://" + anchorNode.host() + ":" + anchorNode.port());
            try (var sourceNode = sourceNodeClient.connect(); var anchor = anchorNodeClient.connect()) {
                ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing(), sync,
                        new SplitKeySettings(0, 64 * 1024, 128, 0, false));
                try {
                    runner.prepare();
                    runner.leaseAcquired(runtime(task.id(), 1));
                    runner.prepareFreshTarget();
                    runner.start();
                    await(() -> "copied".equals(targetCommands.get("{batch}:full"))
                            && "CAUGHT_UP".equals(runner.phase()), runner);

                    long five = queuedBatches(runner, sync, sourceCommands, targetCommands, sourceNode, anchor,
                            channel, "five");
                    assertTrue(five >= 8 && five <= 10, "batches of five: " + five);
                    // The platform's limits update reaches the runner as a new task row without a size.
                    runner.updateLimits(task(197, 1, 2, "epoch-cluster-batch", policy, "[\"*\"]", 0));
                    long workerDefault = queuedBatches(runner, sync, sourceCommands, targetCommands, sourceNode,
                            anchor, channel, "default");
                    assertTrue(workerDefault >= 1 && workerDefault <= 3, "one batch of forty: " + workerDefault);
                } finally {
                    runner.close();
                }
            } finally {
                sourceNodeClient.shutdown();
                anchorNodeClient.shutdown();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-049 on a channel, since ADR-054 the only path: the applier is held to 5,000 commands a second
     * and thirty thousand arrive in one burst on a single hash tag - one source master, one channel. The
     * reader puts every command on disk and reads on instead of waiting for the applier, so the whole
     * burst is received while most of it is still to be applied; the applier takes the difference from
     * the spool at its own pace, and the channel neither blocks nor fails.
     */
    @Test
    void spillsABurstIntoTheSpoolWhileTheApplierIsRateLimited() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("{spill}:full", "copied");
            WorkerSyncTask task = task(210, 1, 2, "epoch-cluster-spill",
                    v3() ? "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}" : "{}", "[\"*\"]", 100, SPILL_RATE);
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            WorkerRedisConnectionProfilePort profiles = clusterProfiles();
            // The source master of the hash tag's slot, on a connection of its own: its replication
            // offset is what the channel has to receive.
            var resolver = new RedisDataEndpointResolver(5000);
            int slot = RedisSlot.of("{spill}:full");
            var sourceMaster = resolver.resolveClusterMasters(profiles.get(1)).stream()
                    .filter(range -> range.slotStart() <= slot && slot <= range.slotEnd()).findFirst()
                    .orElseThrow();
            String channel = channelId(sourceMaster);
            RedisClient sourceNodeClient = RedisClient
                    .create("redis://" + sourceMaster.endpoint().host() + ":" + sourceMaster.endpoint().port());
            var sourceNode = sourceNodeClient.connect();
            ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing(), sync,
                    new SplitKeySettings(0, 64 * 1024, 128, 0, false));
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(targetCommands.get("{spill}:full"))
                        && "CAUGHT_UP".equals(runner.phase()), runner);

                int reserved = reservedKeyCount("__redis_ops_sync_*");
                long before = masterOffset(sourceNode);
                long started = System.nanoTime();
                source.setAutoFlushCommands(false);
                List<RedisFuture<String>> replies = new ArrayList<>();
                for (int i = 0; i < SPILLED; i++)
                    replies.add(source.async().set("{spill}:key:" + i, "value-" + i));
                source.flushCommands();
                assertTrue(LettuceFutures.awaitAll(Duration.ofSeconds(20), replies.toArray(new RedisFuture[0])),
                        "the source did not take the burst");
                source.setAutoFlushCommands(true);
                // The source holds the whole burst here. The applier takes 5,000 commands a second, so
                // what the target holds of it is about a second of its work, not the burst.
                double seconds = (System.nanoTime() - started) / 1e9;
                assertTrue(targetCommands.dbsize() - reserved <= (long) (SPILL_RATE * seconds) + SPILL_RATE,
                        "the target must lag the burst: dbsize=" + targetCommands.dbsize() + " after "
                                + seconds + " s");
                // Received whole while most of it is still to be applied: the reader never waits for the
                // applier, which has about six seconds of the burst left at its rate. The report is a
                // second behind at most, and the applier applies a thousand in the time it settles.
                long burstEnd = masterOffset(sourceNode);
                awaitChannelReceived(sync, channel, burstEnd);
                WorkerSyncChannelCheckpoint checkpoint = channelCheckpoint(sync, channel);
                assertNotNull(checkpoint, "the channel reported where it stands");
                assertTrue(checkpoint.appliedOffset() < before + (burstEnd - before) / 2,
                        "the applier must lag the read burst: applied " + checkpoint.appliedOffset()
                                + " of received " + checkpoint.receivedOffset() + ", the burst ran "
                                + before + " to " + burstEnd);
                await(() -> targetCommands.dbsize() == sourceCommands.dbsize() + reserved, runner);
                assertTrue(System.nanoTime() - started >= Duration.ofSeconds(4).toNanos(),
                        "the catch-up from the spool stays within the rate limit: "
                                + (System.nanoTime() - started) / 1e9 + " s for " + SPILLED + " commands");

                // One more write behind the backlog: handed out from the spool like the rest.
                sourceCommands.set("{spill}:after", "copied");
                await(() -> "copied".equals(targetCommands.get("{spill}:after")), runner);
                Set<String> sourceKeys = new HashSet<>(sourceCommands.keys("*"));
                Set<String> targetKeys = new HashSet<>(targetCommands.keys("*"));
                targetKeys.removeIf(key -> key.startsWith("__redis_ops_sync_"));
                assertEquals(sourceKeys, targetKeys, "the target must hold exactly the source's keys");
                assertEquals(SPILLED + 2, sourceKeys.size());
                for (int i = 0; i < SPILLED; i += 1_000)
                    assertEquals("value-" + i, targetCommands.get("{spill}:key:" + i));
                assertTrue("INCR_SYNCING".equals(runner.phase()) || "CAUGHT_UP".equals(runner.phase()),
                        runner.phase());
            } finally {
                runner.close();
                sourceNodeClient.shutdown();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * A spool limit under what a channel's spool is held to (ADR-053, the live finding of 2026-12-19): a
     * channel's limit is {@code max(segment bytes, task limit / source masters)}, here the 1 MiB segment,
     * and the reader waits at nine tenths of it. The active segment used to close only when the next
     * record did not fit it, so that one segment held the channel over the line for good: received
     * froze, nothing failed. The wait now seals the active segment and goes by the channel's own limit -
     * not the task's, under which the channel's spool would have blocked first - and the idle applier
     * prunes; the burst on one hash tag gets through in rounds of wait and resume, the spool never past
     * the channel's limit.
     */
    @Test
    void waitsOutASmallSpoolLimitOnAChannelAndReadsOnAsTheApplierFreesIt() throws Exception {
        long segmentBytes = 1024 * 1024L;
        long spoolLimit = 512 * 1024L;
        // What the channel's spool is held to: the task's limit is under the segment, so the floor wins.
        long channelLimit = Math.max(segmentBytes, spoolLimit / SOURCE_PORTS.size());
        int burst = 60_000;
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("{limit}:full", "copied");
            WorkerSyncTask task = task(217, 1, 2, "epoch-cluster-spool-limit",
                    v3() ? "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}" : "{}", "[\"*\"]", 100, 10_000,
                    spoolLimit);
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            WorkerRedisConnectionProfilePort profiles = clusterProfiles();
            // The source master of the hash tag's slot, on a connection of its own: its replication
            // offset is what the channel has to receive.
            var resolver = new RedisDataEndpointResolver(5000);
            int slot = RedisSlot.of("{limit}:full");
            var sourceMaster = resolver.resolveClusterMasters(profiles.get(1)).stream()
                    .filter(range -> range.slotStart() <= slot && slot <= range.slotEnd()).findFirst()
                    .orElseThrow();
            RedisClient sourceNodeClient = RedisClient
                    .create("redis://" + sourceMaster.endpoint().host() + ":" + sourceMaster.endpoint().port());
            var sourceNode = sourceNodeClient.connect();
            ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing(), sync,
                    new SplitKeySettings(0, 64 * 1024, 128, 0, false));
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "copied".equals(targetCommands.get("{limit}:full"))
                        && "CAUGHT_UP".equals(runner.phase()), runner);

                int reserved = reservedKeyCount("__redis_ops_sync_*");
                long before = masterOffset(sourceNode);
                long started = System.nanoTime();
                source.setAutoFlushCommands(false);
                List<RedisFuture<String>> replies = new ArrayList<>();
                for (int i = 0; i < burst; i++)
                    replies.add(source.async().set("{limit}:key:" + i, "value-" + i));
                source.flushCommands();
                assertTrue(LettuceFutures.awaitAll(Duration.ofSeconds(20), replies.toArray(new RedisFuture[0])),
                        "the source did not take the burst");
                source.setAutoFlushCommands(true);
                long burstEnd = masterOffset(sourceNode);
                // Three times the channel's limit on the wire, half as much again in the spool.
                assertTrue(burstEnd - before > 2 * channelLimit, "the burst must fill the spool several times over: "
                        + (burstEnd - before) + " bytes against a channel limit of " + channelLimit);
                AtomicLong peak = new AtomicLong();
                await(() -> {
                    peak.accumulateAndGet(runner.spoolBytes(), Math::max);
                    return targetCommands.dbsize() == sourceCommands.dbsize() + reserved;
                }, runner);
                long seconds = (System.nanoTime() - started) / 1_000_000_000;
                assertTrue(peak.get() >= channelLimit * 9 / 10, "the reader must have waited on the limit: the spool "
                        + "peaked at " + peak.get() + " bytes, the line is " + channelLimit * 9 / 10);
                assertTrue(peak.get() <= channelLimit,
                        "the spool passed the channel's limit: " + peak.get() + " bytes");
                assertTrue(seconds >= 2, "the catch-up runs at the applier's rate: " + seconds + " s");
                Set<String> sourceKeys = new HashSet<>(sourceCommands.keys("*"));
                Set<String> targetKeys = new HashSet<>(targetCommands.keys("*"));
                targetKeys.removeIf(key -> key.startsWith("__redis_ops_sync_"));
                assertEquals(sourceKeys, targetKeys, "the target must hold exactly the source's keys");
                assertEquals(burst + 1, sourceKeys.size());
                for (int i = 0; i < burst; i += 1_000)
                    assertEquals("value-" + i, targetCommands.get("{limit}:key:" + i));
                assertTrue("INCR_SYNCING".equals(runner.phase()) || "CAUGHT_UP".equals(runner.phase()),
                        runner.phase());
            } finally {
                runner.close();
                sourceNodeClient.shutdown();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-040 §2 on a Cluster target: a recovery whose fence publication the target answers with
     * CLUSTERDOWN — the two seconds a master needs after rejoining — is waited out on reopened
     * sessions and the channels continue from their cursors. The proxy sits in front of the master
     * serving the first channel's anchor slot and refuses its first two EVAL calls; nothing else
     * is refused, so the other channels never notice.
     */
    @Test
    void fenceRefusedWithClusterDownIsWaitedOutOnRecovery() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        WorkerRedisConnectionProfilePort profiles = clusterProfiles();
        RedisDataEndpointResolver direct = new RedisDataEndpointResolver(5000);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("{fence}:full", "copied");
            WorkerSyncTask task = task(198, 1, 2, "epoch-cluster-fence-refused");
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
            int anchorSlot = firstAnchorSlot(direct, profiles.get(1));
            RedisEndpoint anchorNode = masterOf(direct, profiles.get(2), anchorSlot);
            try (TargetRejectingProxy proxy = new TargetRejectingProxy(anchorNode.port(), anchorSlot)) {
                ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing(), sync, reporter, direct);
                try {
                    runner.prepare();
                    runner.leaseAcquired(runtime(task.id(), 1));
                    runner.prepareFreshTarget();
                    runner.start();
                    await(() -> "copied".equals(targetCommands.get("{fence}:full")), runner);
                    sourceCommands.incr("{fence}:counter");
                    await(() -> "1".equals(targetCommands.get("{fence}:counter"))
                            && "CAUGHT_UP".equals(runner.phase()), runner);
                    runner.pause();
                } finally {
                    runner.close();
                }

                proxy.rejectNextCommits(2, "-CLUSTERDOWN The cluster is down\r\n");
                ClusterSyncTaskRunner recovered = runner(task, true, profiles, keyRing(), sync, reporter,
                        throughProxy(direct, proxy::port, task.targetClusterId(), anchorSlot));
                try {
                    recovered.prepare();
                    recovered.leaseAcquired(runtime(task.id(), 2));
                    recovered.resume();
                    await(() -> "CAUGHT_UP".equals(recovered.phase()), recovered);
                    assertEquals(2, proxy.rejectedCommits());
                    verify(sync).appendTaskEvent(eq(task.id()), eq("sync:worker"),
                            contains("TARGET_FENCE_REFUSED attempt=1 error=CLUSTERDOWN"));
                    verify(sync).appendTaskEvent(eq(task.id()), eq("sync:worker"),
                            contains("TARGET_FENCE_REFUSED attempt=2 error=CLUSTERDOWN"));
                    verify(sync, never()).appendTaskEvent(eq(task.id()), anyString(),
                            contains("TARGET_FENCE_REFUSED attempt=3"));
                    verify(reporter, never()).transition(eq(task.id()), eq(SyncContractStatus.BLOCKED), any(),
                            any(), any(), any());
                    verify(reporter, never()).transition(eq(task.id()), eq(SyncContractStatus.FAILED), any(),
                            any(), any(), any());
                    verify(reporter, never()).purgeTargetIfTerminal(anyLong());
                    sourceCommands.incr("{fence}:counter");
                    await(() -> "2".equals(targetCommands.get("{fence}:counter")), recovered);
                } finally {
                    recovered.close();
                }
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * The defect of the 2026-12-04 end-to-end run: a resume while the target Cluster was still
     * {@code cluster_state:fail}. Refused through the whole budget, the channel now blocks with
     * {@code BLOCKED_TARGET_UNREACHABLE} and the task keeps its keys — the raw error reply used to
     * end in FAILED and a purge — and the next resume, with the target answering, continues from
     * the cursors.
     */
    @Test
    void fenceRefusedThroughTheBudgetBlocksAndKeepsTheChannelKeys() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        WorkerRedisConnectionProfilePort profiles = clusterProfiles();
        RedisDataEndpointResolver direct = new RedisDataEndpointResolver(5000);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("{fence}:full", "copied");
            WorkerSyncTask task = task(199, 1, 2, "epoch-cluster-fence-blocked");
            WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
            SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
            int anchorSlot = firstAnchorSlot(direct, profiles.get(1));
            RedisEndpoint anchorNode = masterOf(direct, profiles.get(2), anchorSlot);
            try (TargetRejectingProxy proxy = new TargetRejectingProxy(anchorNode.port(), anchorSlot)) {
                RedisDataEndpointResolver throughProxy = throughProxy(direct, proxy::port, task.targetClusterId(),
                        anchorSlot);
                ClusterSyncTaskRunner runner = runner(task, false, profiles, keyRing(), sync, reporter, direct);
                try {
                    runner.prepare();
                    runner.leaseAcquired(runtime(task.id(), 1));
                    runner.prepareFreshTarget();
                    runner.start();
                    await(() -> "copied".equals(targetCommands.get("{fence}:full")), runner);
                    sourceCommands.incr("{fence}:counter");
                    await(() -> "1".equals(targetCommands.get("{fence}:counter"))
                            && "CAUGHT_UP".equals(runner.phase()), runner);
                    runner.pause();
                } finally {
                    runner.close();
                }

                proxy.rejectEveryCommit("-CLUSTERDOWN The cluster is down\r\n");
                ClusterSyncTaskRunner recovered = runner(task, true, profiles, keyRing(), sync, reporter,
                        throughProxy);
                try {
                    recovered.prepare();
                    recovered.leaseAcquired(runtime(task.id(), 2));
                    recovered.resume();
                    awaitPhase(recovered, "BLOCKED");
                    assertEquals(FencePublicationRetry.MAX_REFUSED_RETRIES + 1, proxy.rejectedCommits());
                    for (int attempt = 1; attempt <= FencePublicationRetry.MAX_REFUSED_RETRIES; attempt++)
                        verify(sync).appendTaskEvent(eq(task.id()), eq("sync:worker"),
                                contains("TARGET_FENCE_REFUSED attempt=" + attempt + " error=CLUSTERDOWN"));
                    verify(sync, never()).appendTaskEvent(eq(task.id()), anyString(),
                            contains("TARGET_FENCE_REFUSED attempt=5"));
                    verify(reporter).transition(eq(task.id()), eq(SyncContractStatus.BLOCKED), isNull(),
                            eq("BLOCKED_TARGET_UNREACHABLE"), anyString(), anyString());
                    verify(reporter, never()).transition(eq(task.id()), eq(SyncContractStatus.FAILED), any(),
                            any(), any(), any());
                    verify(reporter, never()).purgeTargetIfTerminal(anyLong());
                    assertEquals(3, reservedKeyCount("__redis_ops_sync_fence__*"), "one fence per channel");
                    assertEquals(3, reservedKeyCount("__redis_ops_sync_cursor__*"), "one cursor per channel");
                    assertTrue(recovered.lastFailure().contains("CLUSTERDOWN"), recovered.lastFailure());
                } finally {
                    recovered.close();
                }

                proxy.stopRejecting();
                ClusterSyncTaskRunner resumed = runner(task, true, profiles, keyRing(), sync, reporter,
                        throughProxy);
                try {
                    resumed.prepare();
                    resumed.leaseAcquired(runtime(task.id(), 2));
                    resumed.resume();
                    await(() -> "CAUGHT_UP".equals(resumed.phase()), resumed);
                    assertEquals("1", targetCommands.get("{fence}:counter"), "resume replays from the cursor");
                    sourceCommands.incr("{fence}:counter");
                    await(() -> "2".equals(targetCommands.get("{fence}:counter")), resumed);
                    assertEquals(FencePublicationRetry.MAX_REFUSED_RETRIES + 1, proxy.rejectedCommits());
                } finally {
                    resumed.close();
                }
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * A channel that consumed nothing after its full sync cannot PSYNC its way back: Redis refuses
     * a partial resync before the first byte of the backlog, and a backlog is created one byte past
     * the offset the full resync was requested at. Recovery of such a channel used to be
     * BLOCKED_REQUIRES_FULL_RESYNC. A FULLRESYNC that names the channel's replication id and starts
     * exactly at the offset the channel stopped at means nothing was written on the source since,
     * so the RDB is what the target already holds: every channel drains it and continues, and the
     * first write on a quiet shard replicates. The attempt is repeated when a source moved its offset
     * while the first runner was attached (before ADR-043 that was the runner's own heartbeat,
     * written once a second on an idle link).
     */
    @Test
    void recoversChannelsThatConsumedNothingAfterTheFullSync() throws Exception {
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        WorkerRedisConnectionProfilePort profiles = clusterProfiles();
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            WorkerSyncTask task = task(200, 1, 2, "epoch-cluster-nothing-consumed");
            boolean quiet = false;
            for (int attempt = 1; attempt <= 3 && !quiet; attempt++)
                quiet = primeChannelsAtRest(task, profiles, sourceCommands, targetCommands);
            assertTrue(quiet, "a source master's offset moved while the first runner was attached");

            ClusterSyncTaskRunner recovered = runner(task, true, profiles, keyRing());
            try {
                recovered.prepare();
                recovered.leaseAcquired(runtime(task.id(), 2));
                recovered.resume();
                // Caught up means every channel PSYNCed again. A write before that lands after the
                // channel's offset but before the backlog's first byte, where no PSYNC can resume.
                await(() -> "CAUGHT_UP".equals(recovered.phase()), recovered);
                sourceCommands.set("{quiet}:after-recovery", "copied");
                await(() -> "copied".equals(targetCommands.get("{quiet}:after-recovery"))
                        && "CAUGHT_UP".equals(recovered.phase()), recovered);
            } finally {
                recovered.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * The same recovery, with the source written to while the task was down. The write lands after the
     * channel's offset and before the backlog's first byte, so the source cannot resume from that
     * offset and answers FULLRESYNC - at the new offset, under the same replication id. Nothing is
     * missing (the backlog starts one byte past the channel's offset), so recovery PSYNCs again for
     * the next byte, continues, and the write replicates. It used to be BLOCKED_REQUIRES_FULL_RESYNC,
     * which on a diskless source also hit channels that had missed nothing: the full resync's reply is
     * written when the child forks, and the master's periodic PING can move the offset in between.
     */
    @Test
    void recoversChannelsTheSourceWroteToWhileTheTaskWasDown() throws Exception {
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        WorkerRedisConnectionProfilePort profiles = clusterProfiles();
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            WorkerSyncTask task = task(201, 1, 2, "epoch-cluster-written-while-down");
            boolean quiet = false;
            for (int attempt = 1; attempt <= 3 && !quiet; attempt++)
                quiet = primeChannelsAtRest(task, profiles, sourceCommands, targetCommands);
            assertTrue(quiet, "a source master's offset moved while the first runner was attached");

            // The write every channel missed, on the hash tag whose source master the first runner
            // synced from, so that channel's backlog holds it.
            sourceCommands.set("{quiet}:while-down", "copied");
            ClusterSyncTaskRunner recovered = runner(task, true, profiles, keyRing());
            try {
                recovered.prepare();
                recovered.leaseAcquired(runtime(task.id(), 2));
                recovered.resume();
                await(() -> "copied".equals(targetCommands.get("{quiet}:while-down"))
                        && "CAUGHT_UP".equals(recovered.phase()), recovered);
                sourceCommands.set("{quiet}:after-recovery", "copied");
                await(() -> "copied".equals(targetCommands.get("{quiet}:after-recovery"))
                        && "CAUGHT_UP".equals(recovered.phase()), recovered);
            } finally {
                recovered.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * Both source addresses relay the same Redis history. Keep the old socket open while the
     * resolver announces the new address, then simulate a slot migration. No live reshard or
     * role modification is performed by this fault-injection test.
     */
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"MEMORY", "HYBRID"})
    void aLiveSourceAddressChangeReconnectsOnlyTheAffectedChannel(String mode) throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        var profiles = clusterProfiles();
        var direct = new RedisDataEndpointResolver(5000);
        var original = direct.resolveClusterMasters(profiles.get(1));
        var moved = original.getFirst();
        var steady = original.getLast();
        var stage = new AtomicInteger();
        var sourceClient = clusterClient(SOURCE_PORTS);
        var targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect();
                var target = targetClient.connect();
                var before = new ClusterSourceFailureIntegrationTest.SourceProxy(moved.endpoint().port());
                var after = new ClusterSourceFailureIntegrationTest.SourceProxy(moved.endpoint().port());
                var unaffected = new ClusterSourceFailureIntegrationTest.SourceProxy(steady.endpoint().port())) {
            var resolver = new RedisDataEndpointResolver(5000) {
                @Override
                public List<ClusterMaster> resolveClusterMasters(WorkerRedisConnectionProfile profile)
                        throws IOException {
                    if (profile.clusterId() != 1)
                        return direct.resolveClusterMasters(profile);
                    int step = stage.get();
                    var topology = new ArrayList<>(original);
                    topology.set(0, new ClusterMaster(new RedisEndpoint("127.0.0.1",
                            step == 0 ? before.port() : after.port()), moved.nodeId(), moved.slotStart(),
                            moved.slotEnd() - (step == 2 ? 1 : 0)));
                    topology.set(topology.size() - 1, new ClusterMaster(new RedisEndpoint("127.0.0.1",
                            unaffected.port()), steady.nodeId(), steady.slotStart(), steady.slotEnd()));
                    if (step == 2) {
                        var next = topology.get(1);
                        topology.set(1, new ClusterMaster(next.endpoint(), next.nodeId(),
                                moved.slotEnd(), next.slotEnd()));
                    }
                    return topology;
                }
            };
            var task = task(214, 1, 2, "epoch-online-address", "{}", "[\"*\"]", 100,
                    50_000, 64L * 1024 * 1024, 100_000_000L, mode);
            var reporter = mock(SyncRunnerStateReporter.class);
            try (var runner = runner(task, false, profiles, keyRing(), mock(WorkerSyncExecutionPort.class),
                    reporter, resolver)) {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                awaitPhase(runner, "CAUGHT_UP");
                String key = keyOn(moved, "moving");
                source.sync().incr(key);
                await(() -> "1".equals(target.sync().get(key)), runner);
                assertEquals(1, before.openReplicationConnections());
                stage.set(1);
                await(() -> after.openReplicationConnections() == 1 && before.openReplicationConnections() == 0,
                        runner);
                source.sync().incr(key);
                await(() -> "2".equals(target.sync().get(key)), runner);
                assertEquals(1, unaffected.psyncs(), "unchanged channels retain their original links");
                assertEquals(1, after.psyncs());
                stage.set(2);
                awaitPhase(runner, "BLOCKED");
                verify(reporter, org.mockito.Mockito.timeout(3000)).transition(eq(task.id()),
                        eq(SyncContractStatus.BLOCKED), any(), eq("BLOCKED_CLUSTER_TOPOLOGY_CHANGED"), any(), any());
                assertEquals(1, after.psyncs(), "a changed slot set must not trigger another PSYNC");
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void coldTakeoverUsesTheOldAnchorAfterTheAddressChanges() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        var profiles = clusterProfiles();
        var direct = new RedisDataEndpointResolver(5000);
        var masters = direct.resolveClusterMasters(profiles.get(1));
        var moved = masters.getFirst();
        var task = task(216, 1, 2, "epoch-promoted-takeover", "{}", "[\"*\"]", 100,
                50_000, 64L * 1024 * 1024, 100_000_000L, "HYBRID");
        var sourceClient = clusterClient(SOURCE_PORTS);
        var targetClient = clusterClient(TARGET_PORTS);
        var keyRing = keyRing();
        var sync = mock(WorkerSyncExecutionPort.class);
        var rows = new java.util.concurrent.ConcurrentHashMap<String, WorkerSyncChannelCheckpoint>();
        org.mockito.Mockito.doAnswer(call -> {
            WorkerSyncChannelCheckpoint checkpoint = call.getArgument(0);
            rows.put(checkpoint.channelId(), checkpoint);
            return null;
        }).when(sync).upsertChannel(any(), eq(task.fullSyncEpoch()), eq(1L));
        try (var source = sourceClient.connect();
                var target = targetClient.connect();
                var promoted = new ClusterSourceFailureIntegrationTest.SourceProxy(moved.endpoint().port())) {
            String key = keyOn(moved, "cold");
            source.sync().incr(key);
            try (var first = runner(task, false, profiles, keyRing, sync,
                    mock(SyncRunnerStateReporter.class), direct)) {
                first.prepare();
                first.leaseAcquired(runtime(task.id(), 1));
                first.prepareFreshTarget();
                first.start();
                awaitPhase(first, "CAUGHT_UP");
                first.pause();
            }
            assertEquals(masters.size(), rows.size());
            assertEquals("1", target.sync().get(key));
            source.sync().incr(key);
            org.mockito.Mockito.when(sync.sourceChannels(task.id())).thenReturn(List.copyOf(rows.values()));
            var resolver = throughProxy(direct, promoted::port, 1L, moved.slotStart());
            var reporter = mock(SyncRunnerStateReporter.class);
            try (var recovered = runner(task, true, profiles, keyRing, sync, reporter, resolver)) {
                recovered.prepare();
                recovered.leaseAcquired(runtime(task.id(), 2));
                recovered.resume();
                await(() -> "CAUGHT_UP".equals(recovered.phase()) && "2".equals(target.sync().get(key)), recovered);
                assertEquals(1, promoted.psyncs());
                verify(reporter).transition(eq(task.id()), eq(SyncContractStatus.INCR_SYNCING), any(), any(), any(),
                        any());
                verify(reporter, never()).transition(eq(task.id()), eq(SyncContractStatus.FULL_SYNCING), any(), any(),
                        any(), any());
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void incompleteFullSyncCannotReplayLocalRdbEvenWithSourceBacklog() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var profiles = clusterProfiles();
            var masters = new RedisDataEndpointResolver(5000).resolveClusterMasters(profiles.get(1));
            for (var master : masters)
                source.sync().incr(keyOn(master, "partial"));
            var task = task(211, 1, 2, "epoch-cluster-no-redo");
            String keyRing = keyRing();
            var sync = mock(WorkerSyncExecutionPort.class);
            var reporter = mock(SyncRunnerStateReporter.class);
            try (var first = runner(task, false, profiles, keyRing)) {
                first.prepare();
                first.leaseAcquired(runtime(task.id(), 1));
                first.prepareFreshTarget();
                first.pause();
                first.start();
                long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                while (true) {
                    try (var files = Files.walk(dataDirectory)) {
                        if (files.filter(path -> path.endsWith("full.meta")).count() == masters.size())
                            break;
                    }
                    if (System.nanoTime() >= deadline)
                        fail("full RDB metadata missing");
                    Thread.sleep(50);
                }
                // Simulate a crash leaving complete files. Keep the first run open and locked.
                first.revokeLease();
                try (var recovered = runner(task, true, profiles, keyRing, sync, reporter,
                        new RedisDataEndpointResolver(5000))) {
                    recovered.prepare();
                    recovered.leaseAcquired(runtime(task.id(), 2));
                    recovered.resume();
                    awaitPhase(recovered, "BLOCKED");
                    verify(reporter, org.mockito.Mockito.timeout(3000)).transition(eq(task.id()),
                            eq(SyncContractStatus.BLOCKED), any(), eq("BLOCKED_REQUIRES_FULL_RESYNC"), any(), any());
                    verify(sync, never()).deleteFullProgress(anyLong(), anyString(), anyString());
                    verify(reporter, never()).purgeTargetIfTerminal(anyLong());
                    for (var master : masters)
                        assertNull(target.sync().get(keyOn(master, "partial")));
                }
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void aLateFullResyncRefusalKeepsEveryOtherSourceBehindTheResumeBarrier() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        var profiles = clusterProfiles();
        var direct = new RedisDataEndpointResolver(5000);
        var masters = direct.resolveClusterMasters(profiles.get(1));
        var refused = masters.getLast();
        var accepted = masters.getFirst();
        var sourceClient = clusterClient(SOURCE_PORTS);
        var targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect();
                var target = targetClient.connect();
                var proxy = new ClusterSourceFailureIntegrationTest.SourceProxy(refused.endpoint().port());
                var healthy = new ClusterSourceFailureIntegrationTest.SourceProxy(accepted.endpoint().port())) {
            var withRefusal = throughProxy(direct, proxy::port, 1L, refused.slotStart());
            var resolver = throughProxy(withRefusal, healthy::port, 1L, accepted.slotStart());
            var task = task(215, 1, 2, "epoch-partial-continue", "{}", "[\"*\"]", 100,
                    50_000, 64L * 1024 * 1024, 100_000_000L, "HYBRID");
            var reporter = mock(SyncRunnerStateReporter.class);
            try (var runner = runner(task, false, profiles, keyRing(), mock(WorkerSyncExecutionPort.class),
                    reporter, resolver)) {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                awaitPhase(runner, "CAUGHT_UP");
                runner.pause();
                proxy.forceFullResyncOnReconnect();
                proxy.holdNextPsync();
                String pending = keyOn(accepted, "barrier");
                source.sync().incr(pending);
                runner.resume();
                await(() -> healthy.psyncs() == 2 && proxy.psyncs() == 2, runner);
                Thread.sleep(300);
                assertNull(target.sync().get(pending), "an accepted channel must still wait for its peers");
                proxy.releasePsync();
                awaitPhase(runner, "BLOCKED");
                assertNull(target.sync().get(pending));
                verify(reporter, org.mockito.Mockito.timeout(3000)).transition(eq(task.id()),
                        eq(SyncContractStatus.BLOCKED), any(), eq("BLOCKED_REQUIRES_FULL_RESYNC"), any(), any());
                verify(reporter, never()).purgeTargetIfTerminal(anyLong());
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    void aMissingCursorPreventsOtherChannelsFromApplying() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var profiles = clusterProfiles();
            var masters = new RedisDataEndpointResolver(5000).resolveClusterMasters(profiles.get(1));
            var task = task(213, 1, 2, "epoch-one-missing-cursor");
            String keyRing = keyRing();
            try (var first = runner(task, false, profiles, keyRing)) {
                first.prepare();
                first.leaseAcquired(runtime(task.id(), 1));
                first.prepareFreshTarget();
                first.start();
                awaitPhase(first, "CAUGHT_UP");
                first.pause();
            }
            var missing = masters.getLast();
            String cursor = new String(ClusterSlotKeyspace.cursor(task.id(), channelId(missing),
                    missing.slotStart()), java.nio.charset.StandardCharsets.US_ASCII);
            assertEquals(1L, target.sync().del(cursor));
            for (var master : masters)
                source.sync().incr(keyOn(master, "held"));
            try (var recovered = runner(task, true, profiles, keyRing)) {
                recovered.prepare();
                recovered.leaseAcquired(runtime(task.id(), 2));
                recovered.resume();
                awaitPhase(recovered, "BLOCKED");
                for (var master : masters)
                    assertNull(target.sync().get(keyOn(master, "held")));
                assertNull(target.sync().get(cursor));
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /** The channel id the runner gives a source master ({@code ClusterSyncTaskRunner#sourceSpecs}). */
    private static String channelId(ClusterMaster master) {
        return "master-" + (master.endpoint().host() + "-" + master.endpoint().port())
                .replaceAll("[^A-Za-z0-9._-]", "_");
    }

    /** A key with a hash tag whose slot {@code master} serves: a write to it lands on that master. */
    private static String keyOn(ClusterMaster master, String prefix) {
        for (int i = 0; i < 10_000; i++) {
            String key = "{" + prefix + ":" + i + "}:key";
            int slot = RedisSlot.of(key);
            if (slot >= master.slotStart() && slot <= master.slotEnd())
                return key;
        }
        throw new IllegalStateException(
                "no hash tag found for slots " + master.slotStart() + "-" + master.slotEnd());
    }

    /**
     * One full sync from masters without a backlog, so that the backlog every channel gets is
     * created at its own full resync and holds nothing; the runner is closed as soon as the data is
     * on the target and the task caught up. Returns whether no source moved its offset meanwhile,
     * with the masters' own periodic PING silenced: it travels through the replication stream and
     * moves the offset of a master that has a replica attached, and the first runner is attached for
     * its whole full sync - five seconds on a 7.x source with default settings, which waits that
     * long for more replicas to join before the fork.
     */
    private boolean primeChannelsAtRest(WorkerSyncTask task, WorkerRedisConnectionProfilePort profiles,
            io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands<String, String> sourceCommands,
            io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands<String, String> targetCommands)
            throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        releaseReplicationBacklogs(SOURCE_PORTS);
        String pingPeriod = setSourcePingPeriod("3600");
        try {
            sourceCommands.set("{quiet}:full", "copied");
            List<Long> before = masterOffsets(SOURCE_PORTS);
            ClusterSyncTaskRunner first = runner(task, false, profiles, keyRing());
            try {
                first.prepare();
                first.leaseAcquired(runtime(task.id(), 1));
                first.prepareFreshTarget();
                first.start();
                await(() -> "copied".equals(targetCommands.get("{quiet}:full"))
                        && "CAUGHT_UP".equals(first.phase()), first);
            } finally {
                first.close();
            }
            return before.equals(masterOffsets(SOURCE_PORTS));
        } finally {
            setSourcePingPeriod(pingPeriod);
        }
    }

    /** Sets {@code repl-ping-slave-period} on every source master; returns the period they had. */
    private static String setSourcePingPeriod(String period) throws Exception {
        String previous = null;
        for (int port : SOURCE_PORTS) {
            RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
            try (var connection = client.connect()) {
                var commands = connection.sync();
                previous = commands.configGet("repl-ping-slave-period").get("repl-ping-slave-period");
                commands.configSet("repl-ping-slave-period", period);
            } finally {
                client.shutdown();
            }
        }
        return previous;
    }

    /**
     * Close only the apply gate so the full burst is available at once. User PAUSE would close
     * the replication sockets and introduce fresh connection and fence calls in this measurement.
     * Reopen the gate and return the EVAL calls the anchor node counted in between: the
     * read-check of every batch the applier needed for the burst.
     */
    private static long queuedBatches(ClusterSyncTaskRunner runner, WorkerSyncExecutionPort sync,
            io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands<String, String> sourceCommands,
            io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands<String, String> targetCommands,
            StatefulRedisConnection<String, String> sourceNode, StatefulRedisConnection<String, String> anchor,
            String channel, String prefix) throws Exception {
        assertTrue(runner.drain(Duration.ofSeconds(5)));
        for (int i = 0; i < 40; i++)
            sourceCommands.incr("{batch}:" + prefix + ":" + i);
        awaitChannelReceived(sync, channel, masterOffset(sourceNode));
        long before = commits(anchor);
        runner.resume();
        await(() -> {
            for (int i = 0; i < 40; i++)
                if (!"1".equals(targetCommands.get("{batch}:" + prefix + ":" + i)))
                    return false;
            return true;
        }, runner);
        return commits(anchor) - before;
    }

    /** Waits until the channel reported having received everything its master had replicated at {@code offset}. */
    private static void awaitChannelReceived(WorkerSyncExecutionPort sync, String channel, long offset)
            throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (channelReceived(sync, channel) < offset) {
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for channel " + channel + " to receive offset " + offset);
            Thread.sleep(50);
        }
        // The report is throttled to once a second and trails the publish by a hair: let it settle.
        Thread.sleep(200);
    }

    private static long channelReceived(WorkerSyncExecutionPort sync, String channel) {
        WorkerSyncChannelCheckpoint checkpoint = channelCheckpoint(sync, channel);
        return checkpoint == null ? -1 : checkpoint.receivedOffset();
    }

    /** The checkpoint the runner reported furthest for {@code channel}: where it stands, or null. */
    private static WorkerSyncChannelCheckpoint channelCheckpoint(WorkerSyncExecutionPort sync, String channel) {
        WorkerSyncChannelCheckpoint latest = null;
        for (Invocation invocation : mockingDetails(sync).getInvocations())
            if (invocation.getMethod().getName().equals("upsertChannel")) {
                WorkerSyncChannelCheckpoint checkpoint = (WorkerSyncChannelCheckpoint) invocation.getArguments()[0];
                if (checkpoint.channelId().equals(channel)
                        && (latest == null || checkpoint.receivedOffset() >= latest.receivedOffset()))
                    latest = checkpoint;
            }
        return latest;
    }

    /** EVAL calls the node counted so far: one confirmation per committed prefix. */
    private static long commits(StatefulRedisConnection<String, String> node) {
        var matcher = java.util.regex.Pattern.compile("cmdstat_eval:calls=(\\d+)")
                .matcher(node.sync().info("commandstats"));
        assertTrue(matcher.find(), "cmdstat_eval missing from INFO commandstats");
        return Long.parseLong(matcher.group(1));
    }

    /**
     * The channel's cursor as the runner leaves it, read directly from the target master owning its
     * anchor slot; the test's own connection never writes.
     */
    private static TargetCheckpoint channelCursor(StatefulRedisConnection<String, String> node, long taskId,
            String channel, int anchorSlot) {
        String key = new String(ClusterSlotKeyspace.cursor(taskId, channel, anchorSlot),
                java.nio.charset.StandardCharsets.US_ASCII);
        String value = node.sync().get(key);
        assertNotNull(value, "channel cursor missing on the anchor node");
        return TargetCheckpoint.decode(value.getBytes(java.nio.charset.StandardCharsets.US_ASCII));
    }

    /**
     * ADR-044 on Redis Cluster: newly supported SINGLE_KEY and same-slot CONDITIONAL_MULTI_KEY
     * commands replicate end-to-end, and when both clusters are Redis 7.0+, a {@code FUNCTION LOAD}
     * on one source master is broadcast via {@code ALL_MASTERS_SLOT} to every target master.
     */
    @Test
    void adr044CommandsAndFunctionLoadBroadcastReplicateOnCluster() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        boolean sourceAtLeast70 = major(nodeVersion(SOURCE_PORTS.get(0))) >= 7;
        boolean targetAtLeast70 = major(nodeVersion(TARGET_PORTS.get(0))) >= 7;
        if (sourceAtLeast70)
            flushFunctions(SOURCE_PORTS);
        if (targetAtLeast70)
            flushFunctions(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("{adr}:str", "hello world");
            sourceCommands.lpush("{adr}:list", "mid");
            sourceCommands.zadd("{adr}:zset", 1.0, "m1", 2.0, "m2", 3.0, "m3");
            sourceCommands.geoadd("{adr}:geo", 13.361389, 38.115556, "Palermo", 15.087269, 37.502669, "Catania");

            WorkerSyncTask task = task(202, 1, 2, "epoch-cluster-adr044",
                    "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}", "[\"*\"]", 0);
            ClusterSyncTaskRunner runner = runner(task, false, clusterProfiles(), keyRing());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "hello world".equals(targetCommands.get("{adr}:str")), runner);

                sourceCommands.setrange("{adr}:str", 6, "redis");
                sourceCommands.lpushx("{adr}:list", "head");
                sourceCommands.rpushx("{adr}:list", "tail");
                sourceCommands.zpopmin("{adr}:zset");
                sourceCommands.zpopmax("{adr}:zset");
                String streamId = sourceCommands.xadd("{adr}:stream", Map.of("k", "v"));
                sourceCommands.xgroupCreate(XReadArgs.StreamOffset.from("{adr}:stream", "0-0"), "grp");
                sourceCommands.xreadgroup(Consumer.from("grp", "c1"),
                        XReadArgs.StreamOffset.lastConsumed("{adr}:stream"));
                sourceCommands.xclaim("{adr}:stream", Consumer.from("grp", "c2"), 0L, streamId);
                sourceCommands.dispatch(ClusterRawKeyword.GEORADIUS, new IntegerOutput<>(StringCodec.UTF8),
                        new CommandArgs<String, String>(StringCodec.UTF8).addKey("{adr}:geo")
                                .add(15.0).add(37.0).add(200.0).add("km").add("ASC").add("STORE")
                                .addKey("{adr}:geodst"));

                if (sourceAtLeast70 && targetAtLeast70) {
                    String lib = "#!lua name=adr044cluster\n"
                            + "redis.register_function('adr044ping', function(keys, args) return args[1] end)";
                    RedisClient singleMaster = RedisClient.create("redis://127.0.0.1:" + SOURCE_PORTS.get(0));
                    try (var conn = singleMaster.connect()) {
                        conn.sync().dispatch(ClusterRawKeyword.FUNCTION, new ValueOutput<>(StringCodec.UTF8),
                                new CommandArgs<String, String>(StringCodec.UTF8).add("LOAD").add(lib));
                    } finally {
                        singleMaster.shutdown();
                    }
                }

                sourceCommands.set("{adr}:done", "yes");
                await(() -> "yes".equals(targetCommands.get("{adr}:done")) && "CAUGHT_UP".equals(runner.phase()),
                        runner);

                assertEquals("hello redis", targetCommands.get("{adr}:str"));
                assertEquals(List.of("head", "mid", "tail"), targetCommands.lrange("{adr}:list", 0, -1));
                assertEquals(List.of("m2"), targetCommands.zrange("{adr}:zset", 0, -1));
                assertEquals(Long.valueOf(1L),
                        targetCommands.xpending("{adr}:stream", "grp").getConsumerMessageCount().get("c2"));
                // STORE (without STOREDIST) stores the 52-bit geohash as ZSET score: Palermo < Catania.
                assertEquals(List.of("Palermo", "Catania"), targetCommands.zrange("{adr}:geodst", 0, -1));

                if (sourceAtLeast70 && targetAtLeast70) {
                    await(() -> {
                        for (int targetPort : TARGET_PORTS) {
                            RedisClient masterClient = RedisClient.create("redis://127.0.0.1:" + targetPort);
                            try (var conn = masterClient.connect()) {
                                String reply = conn.sync().dispatch(ClusterRawKeyword.FCALL,
                                        new ValueOutput<>(StringCodec.UTF8),
                                        new CommandArgs<String, String>(StringCodec.UTF8).add("adr044ping").add(0)
                                                .add("port-" + targetPort));
                                if (!("port-" + targetPort).equals(reply))
                                    return false;
                            } catch (RuntimeException notYetLoaded) {
                                return false;
                            } finally {
                                masterClient.shutdown();
                            }
                        }
                        return true;
                    }, runner);
                }
            } finally {
                runner.close();
                if (sourceAtLeast70)
                    flushFunctions(SOURCE_PORTS);
                if (targetAtLeast70)
                    flushFunctions(TARGET_PORTS);
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /**
     * ADR-044 §8 on Redis Cluster: {@code SCRIPT LOAD} / {@code SCRIPT FLUSH} on every source
     * master are skipped by its channel, a script's writes land as their effects, and every target
     * master keeps its own script cache.
     */
    @Test
    void adr044ScriptLoadAndFlushAreSkippedOnEveryChannel() throws Exception {
        flushMasters(SOURCE_PORTS);
        flushMasters(TARGET_PORTS);
        RedisClusterClient sourceClient = clusterClient(SOURCE_PORTS);
        RedisClusterClient targetClient = clusterClient(TARGET_PORTS);
        try (var source = sourceClient.connect(); var target = targetClient.connect()) {
            var sourceCommands = source.sync();
            var targetCommands = target.sync();
            sourceCommands.set("{adr}:script", "ready");
            String targetSha = loadScript(TARGET_PORTS.get(0), "return 'target-only'");
            for (int port : TARGET_PORTS)
                loadScript(port, "return 'target-only'");

            WorkerSyncTask task = task(212, 1, 2, "epoch-cluster-adr044-script",
                    "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}", "[\"*\"]", 0);
            ClusterSyncTaskRunner runner = runner(task, false, clusterProfiles(), keyRing());
            try {
                runner.prepare();
                runner.leaseAcquired(runtime(task.id(), 1));
                runner.prepareFreshTarget();
                runner.start();
                await(() -> "ready".equals(targetCommands.get("{adr}:script")) && "CAUGHT_UP".equals(runner.phase()),
                        runner);

                String sourceSha = loadScript(SOURCE_PORTS.get(0), "return 42");
                for (int port : SOURCE_PORTS)
                    loadScript(port, "return 42");
                Long written = sourceCommands.eval(
                        "redis.replicate_commands() redis.call('SET', KEYS[1], ARGV[1]) return 1",
                        io.lettuce.core.ScriptOutputType.INTEGER, new String[]{"{adr}:lua"}, "from-lua");
                flushScripts(SOURCE_PORTS);
                sourceCommands.set("{adr}:after-flush", "yes");

                await(() -> "yes".equals(targetCommands.get("{adr}:after-flush")) && "CAUGHT_UP".equals(runner.phase()),
                        runner);
                assertEquals(1L, written);
                assertEquals("from-lua", targetCommands.get("{adr}:lua"));
                for (int port : TARGET_PORTS) {
                    assertEquals("target-only", evalshaOn(port, targetSha));
                    assertThrows(RedisCommandExecutionException.class, () -> evalshaOn(port, sourceSha));
                }
            } finally {
                runner.close();
            }
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    /** {@code SCRIPT LOAD <script>} on one node; the reply is the script's sha on every version. */
    private static String loadScript(int port, String script) {
        RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
        try (var connection = client.connect()) {
            return connection.sync().dispatch(ClusterRawKeyword.SCRIPT, new ValueOutput<>(StringCodec.UTF8),
                    new CommandArgs<String, String>(StringCodec.UTF8).add("LOAD").add(script));
        } finally {
            client.shutdown();
        }
    }

    private static void flushScripts(List<Integer> ports) {
        for (int port : ports) {
            RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
            try (var connection = client.connect()) {
                connection.sync().dispatch(ClusterRawKeyword.SCRIPT, new StatusOutput<>(StringCodec.UTF8),
                        new CommandArgs<String, String>(StringCodec.UTF8).add("FLUSH"));
            } finally {
                client.shutdown();
            }
        }
    }

    /** {@code EVALSHA} of a key-less script on one node: NOSCRIPT when the node's cache lacks it. */
    private static String evalshaOn(int port, String sha) {
        RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
        try (var connection = client.connect()) {
            return connection.sync().evalsha(sha, io.lettuce.core.ScriptOutputType.VALUE);
        } finally {
            client.shutdown();
        }
    }

    private static void flushFunctions(List<Integer> ports) {
        for (int port : ports) {
            RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
            try (var connection = client.connect()) {
                connection.sync().dispatch(ClusterRawKeyword.FUNCTION, new StatusOutput<>(StringCodec.UTF8),
                        new CommandArgs<String, String>(StringCodec.UTF8).add("FLUSH"));
            } finally {
                client.shutdown();
            }
        }
    }

    private enum ClusterRawKeyword implements ProtocolKeyword {
        GEORADIUS, FUNCTION, FCALL, SCRIPT;

        @Override
        public byte[] getBytes() {
            return name().getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        }
    }

    private static String nodeVersion(int port) {
        RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
        try (var connection = client.connect()) {
            return infoField(connection.sync().info("server"), "redis_version");
        } finally {
            client.shutdown();
        }
    }

    private static int major(String redisVersion) {
        return Integer.parseInt(redisVersion.substring(0, redisVersion.indexOf('.')));
    }

    private static int minor(String redisVersion) {
        return Integer.parseInt(redisVersion.substring(redisVersion.indexOf('.') + 1, redisVersion.lastIndexOf('.')));
    }

    /** Whether a {@code redis_version} is older than {@code major.minor}, such as {@code 6.2}. */
    private static boolean olderThan(String redisVersion, int atMajor, int atMinor) {
        return major(redisVersion) < atMajor || major(redisVersion) == atMajor && minor(redisVersion) < atMinor;
    }

    /** The source master's replication offset: what the channel has to consume to be current. */
    private static long masterOffset(StatefulRedisConnection<?, ?> master) {
        var matcher = java.util.regex.Pattern.compile("master_repl_offset:(\\d+)")
                .matcher(master.sync().info("replication"));
        assertTrue(matcher.find(), "master_repl_offset missing from INFO replication");
        return Long.parseLong(matcher.group(1));
    }

    /** SET calls the node counted so far; a cursor write is a SET on the anchor node. */
    private static long sets(StatefulRedisConnection<String, String> node) {
        var matcher = java.util.regex.Pattern.compile("cmdstat_set:calls=(\\d+)")
                .matcher(node.sync().info("commandstats"));
        assertTrue(matcher.find(), "cmdstat_set missing from INFO commandstats");
        return Long.parseLong(matcher.group(1));
    }

    private ClusterSyncTaskRunner runner(WorkerSyncTask task, boolean recovery,
            WorkerRedisConnectionProfilePort profiles, String keyRing) {
        return runner(task, recovery, profiles, keyRing, mock(WorkerSyncExecutionPort.class),
                new SplitKeySettings(0, 64 * 1024, 128, 0, false));
    }

    private ClusterSyncTaskRunner runner(WorkerSyncTask task, boolean recovery,
            WorkerRedisConnectionProfilePort profiles, String keyRing, WorkerSyncExecutionPort sync,
            SplitKeySettings split) {
        return runner(task, recovery, profiles, keyRing, sync, mock(SyncRunnerStateReporter.class),
                new RedisDataEndpointResolver(5000), split);
    }

    private ClusterSyncTaskRunner runner(WorkerSyncTask task, boolean recovery,
            WorkerRedisConnectionProfilePort profiles, String keyRing, WorkerSyncExecutionPort sync,
            SyncRunnerStateReporter reporter, RedisDataEndpointResolver resolver) {
        return runner(task, recovery, profiles, keyRing, sync, reporter, resolver,
                new SplitKeySettings(0, 64 * 1024, 128, 0, false));
    }

    private ClusterSyncTaskRunner runner(WorkerSyncTask task, boolean recovery,
            WorkerRedisConnectionProfilePort profiles, String keyRing, WorkerSyncExecutionPort sync,
            SyncRunnerStateReporter reporter, RedisDataEndpointResolver resolver, SplitKeySettings split) {
        return runner(task, recovery, profiles, keyRing, sync, reporter, resolver, split, 1024 * 1024, dataDirectory);
    }

    private ClusterSyncTaskRunner runner(WorkerSyncTask task, boolean recovery,
            WorkerRedisConnectionProfilePort profiles, String keyRing, WorkerSyncExecutionPort sync,
            SyncRunnerStateReporter reporter, RedisDataEndpointResolver resolver, SplitKeySettings split,
            long segmentBytes, Path spoolDirectory) {
        if (recovery) {
            if (sync.sourceChannels(task.id()).isEmpty())
                org.mockito.Mockito.when(sync.sourceChannels(task.id()))
                        .thenReturn(assignments.getOrDefault(task.fullSyncEpoch(), List.of()));
        } else {
            org.mockito.Mockito.doAnswer(call -> {
                List<WorkerSyncChannelCheckpoint> rows = call.getArgument(0);
                assignments.put(task.fullSyncEpoch(), List.copyOf(rows));
                return null;
            }).when(sync).registerSourceChannels(any(), eq(task.fullSyncEpoch()), anyLong());
        }
        return new ClusterSyncTaskRunner(task, recovery, profiles, sync, reporter,
                new SpoolKeyProvider(keyRing), resolver, new ObjectMapper(),
                spoolDirectory, segmentBytes, Duration.ofSeconds(5), Duration.ofSeconds(10), 4, 32, 8, 100,
                4 * 1024 * 1024L, 64 * 1024 * 1024L, Duration.ofSeconds(2), Duration.ofMillis(200), split,
                probeMeters);
    }

    private static boolean hasSharedChannel(ClusterSyncTaskRunner runner, RedisEndpoint endpoint) {
        var pool = org.springframework.test.util.ReflectionTestUtils.getField(runner, "targetChannels");
        synchronized (pool) {
            var channels = (Map<?, ?>) org.springframework.test.util.ReflectionTestUtils.getField(pool, "channels");
            return channels.containsKey(endpoint);
        }
    }

    /**
     * The real topology, except that the target master serving {@code slot} is reached through the
     * proxy; the source is resolved as before.
     */
    private static RedisDataEndpointResolver throughProxy(RedisDataEndpointResolver direct,
            IntSupplier proxyPort, long targetClusterId, int slot) {
        return new RedisDataEndpointResolver(5000) {
            @Override
            public List<ClusterMaster> resolveClusterMasters(WorkerRedisConnectionProfile profile)
                    throws IOException {
                List<ClusterMaster> masters = direct.resolveClusterMasters(profile);
                if (profile.clusterId() != targetClusterId)
                    return masters;
                List<ClusterMaster> rerouted = new ArrayList<>(masters.size());
                for (ClusterMaster master : masters)
                    rerouted.add(master.slotStart() <= slot && slot <= master.slotEnd()
                            ? new ClusterMaster(new RedisEndpoint(master.endpoint().host(), proxyPort.getAsInt()),
                                    master.nodeId(), master.slotStart(), master.slotEnd())
                            : master);
                return rerouted;
            }
        };
    }

    /** The lowest slot of the first source master: the anchor slot of its channel. */
    private static int firstAnchorSlot(RedisDataEndpointResolver resolver, WorkerRedisConnectionProfile source)
            throws IOException {
        return resolver.resolveClusterMasters(source).stream().mapToInt(ClusterMaster::slotStart).min()
                .orElseThrow();
    }

    /** The target master serving {@code slot}. */
    private static RedisEndpoint masterOf(RedisDataEndpointResolver resolver, WorkerRedisConnectionProfile target,
            int slot) throws IOException {
        return resolver.resolveClusterMasters(target).stream()
                .filter(range -> range.slotStart() <= slot && slot <= range.slotEnd())
                .map(ClusterMaster::endpoint).findFirst().orElseThrow();
    }

    /** Keys matching {@code pattern} over every target master; the cluster client cannot target one node. */
    private static int reservedKeyCount(String pattern) {
        int count = 0;
        for (int port : TARGET_PORTS)
            count += nodeKeys(port, pattern).size();
        return count;
    }

    /** Waits for one phase; a FAILED runner, or a BLOCKED one on the way to another phase, ends the wait. */
    private static void awaitPhase(ClusterSyncTaskRunner runner, String phase) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(40).toNanos();
        while (!phase.equals(runner.phase())) {
            if ("FAILED".equals(runner.phase())
                    || "BLOCKED".equals(runner.phase()) && !"BLOCKED".equals(phase))
                fail("Cluster runner entered " + runner.phase() + " instead of " + phase + ": "
                        + runner.lastFailure());
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for phase " + phase + "; phase=" + runner.phase() + ": "
                        + runner.lastFailure());
            Thread.sleep(50);
        }
    }

    /** Standalone {@code 3} as the source and Cluster {@code 2} as the target, both disposable. */
    private static WorkerRedisConnectionProfilePort mixedProfiles() {
        return clusterId -> {
            if (clusterId == 3)
                return new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.STANDALONE,
                        List.of("127.0.0.1:" + STANDALONE_SOURCE), null, null, "NONE", null);
            return new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.CLUSTER, endpoints(TARGET_PORTS),
                    null, null, "NONE", null);
        };
    }

    private static WorkerRedisConnectionProfilePort clusterProfiles() {
        return clusterId -> new WorkerRedisConnectionProfile(clusterId, WorkerClusterMode.CLUSTER,
                endpoints(clusterId == 1 ? SOURCE_PORTS : TARGET_PORTS), null, null, "NONE", null);
    }

    private static WorkerSyncTask task(long id, long sourceClusterId, long targetClusterId, String epoch) {
        return task(id, sourceClusterId, targetClusterId, epoch,
                v3() ? "{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}" : "{}");
    }

    private static WorkerSyncTask task(long id, long sourceClusterId, long targetClusterId, String epoch,
            String policy) {
        return task(id, sourceClusterId, targetClusterId, epoch, policy, "[\"*\"]");
    }

    private static WorkerSyncTask task(long id, long sourceClusterId, long targetClusterId, String epoch,
            String policy, String includes) {
        return task(id, sourceClusterId, targetClusterId, epoch, policy, includes, 100);
    }

    /** {@code incrementalApplyPipelineSize} 0 stands for a row that names no size (worker default). */
    private static WorkerSyncTask task(long id, long sourceClusterId, long targetClusterId, String epoch,
            String policy, String includes, int incrementalApplyPipelineSize) {
        return task(id, sourceClusterId, targetClusterId, epoch, policy, includes, incrementalApplyPipelineSize,
                50_000);
    }

    private static WorkerSyncTask task(long id, long sourceClusterId, long targetClusterId, String epoch,
            String policy, String includes, int incrementalApplyPipelineSize, long rateLimitOps) {
        return task(id, sourceClusterId, targetClusterId, epoch, policy, includes, incrementalApplyPipelineSize,
                rateLimitOps, 64L * 1024 * 1024);
    }

    private static WorkerSyncTask task(long id, long sourceClusterId, long targetClusterId, String epoch,
            String policy, String includes, int incrementalApplyPipelineSize, long rateLimitOps,
            long spoolLimitBytes) {
        return task(id, sourceClusterId, targetClusterId, epoch, policy, includes, incrementalApplyPipelineSize,
                rateLimitOps, spoolLimitBytes, 100_000_000L);
    }

    private static WorkerSyncTask task(long id, long sourceClusterId, long targetClusterId, String epoch,
            String policy, String includes, int incrementalApplyPipelineSize, long rateLimitOps,
            long spoolLimitBytes, long bandwidthLimitBytesPerSecond) {
        return task(id, sourceClusterId, targetClusterId, epoch, policy, includes, incrementalApplyPipelineSize,
                rateLimitOps,
                spoolLimitBytes, bandwidthLimitBytesPerSecond, "SPOOL");
    }

    private static WorkerSyncTask task(long id, long sourceClusterId, long targetClusterId, String epoch,
            String policy, String includes, int incrementalApplyPipelineSize, long rateLimitOps,
            long spoolLimitBytes, long bandwidthLimitBytesPerSecond, String bufferMode) {
        Instant now = Instant.now();
        return new WorkerSyncTask(id, "SYNC-CLUSTER-IT-" + id, null, sourceClusterId, targetClusterId,
                "MIGRATION", "FULL_AND_INCREMENTAL", SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0,
                includes, "[]", policy, "FLUSH",
                rateLimitOps,
                bandwidthLimitBytesPerSecond, spoolLimitBytes, 4, 8, incrementalApplyPipelineSize, bufferMode, "START",
                true,
                "cluster integration", null, epoch, null, null, 0, now, now, null);
    }

    private static WorkerSyncRuntime runtime(long taskId, long generation) {
        return new WorkerSyncRuntime(taskId, "runtime-" + generation, "worker", Instant.now().plusSeconds(30),
                generation, "CLAIMED", Instant.now(), 0, null, null, 0,
                null, null, Instant.now(), Instant.now());
    }

    private static boolean v3() {
        return "v3".equals(System.getenv("SYNC_IT_POLICY_VERSION"));
    }

    private static RedisClusterClient clusterClient(List<Integer> ports) {
        return RedisClusterClient.create(ports.stream()
                .map(port -> RedisURI.create("redis://127.0.0.1:" + port)).toList());
    }

    private static List<Integer> ports(String variable, String defaults) {
        return Arrays.stream(System.getenv().getOrDefault(variable, defaults).split(","))
                .map(String::trim).map(Integer::parseInt).toList();
    }

    private static int port(String variable, int defaults) {
        return Integer.parseInt(System.getenv().getOrDefault(variable, Integer.toString(defaults)).trim());
    }

    private static List<String> endpoints(List<Integer> ports) {
        return ports.stream().map(port -> "127.0.0.1:" + port).toList();
    }

    private static void flushMasters(List<Integer> ports) {
        for (int port : ports) {
            RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
            try (var connection = client.connect()) {
                connection.sync().flushall();
            } finally {
                client.shutdown();
            }
        }
    }

    /**
     * Frees the replication backlog an earlier test's replica left on each node, so that the next
     * full sync creates its own: a master keeps its backlog for {@code repl-backlog-ttl} seconds
     * after the last replica leaves, and every write is counted into it meanwhile. The TTL is
     * lowered for the wait and restored; freeing also changes the replication id, so a task's
     * channel can never continue at an offset counted before its own full sync.
     */
    private static void releaseReplicationBacklogs(List<Integer> ports) throws Exception {
        for (int port : ports) {
            RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
            try (var connection = client.connect()) {
                var commands = connection.sync();
                String ttl = commands.configGet("repl-backlog-ttl").get("repl-backlog-ttl");
                commands.configSet("repl-backlog-ttl", "1");
                try {
                    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                    while (!"0".equals(infoField(commands.info("replication"), "repl_backlog_active"))) {
                        if (System.nanoTime() >= deadline)
                            fail("node " + port + " still keeps a replication backlog: a replica is still attached");
                        Thread.sleep(100);
                    }
                } finally {
                    commands.configSet("repl-backlog-ttl", ttl);
                }
            } finally {
                client.shutdown();
            }
        }
    }

    /** Every node's replication offset: what it propagated so far, the same number a FULLRESYNC starts at. */
    private static List<Long> masterOffsets(List<Integer> ports) {
        List<Long> offsets = new ArrayList<>();
        for (int port : ports) {
            RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
            try (var connection = client.connect()) {
                offsets.add(Long.parseLong(
                        infoField(connection.sync().info("replication"), "master_repl_offset")));
            } finally {
                client.shutdown();
            }
        }
        return offsets;
    }

    private static String infoField(String info, String field) {
        var matcher = java.util.regex.Pattern.compile("^" + field + ":(.+)$", java.util.regex.Pattern.MULTILINE)
                .matcher(info);
        assertTrue(matcher.find(), field + " missing from INFO");
        return matcher.group(1).trim();
    }

    private static void flushStandalone(int port) {
        RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
        try (var connection = client.connect()) {
            connection.sync().flushall();
        } finally {
            client.shutdown();
        }
    }

    /** KEYS on one specific node — the cluster client cannot target a single master. */
    private static List<String> nodeKeys(int port, String pattern) {
        RedisClient client = RedisClient.create("redis://127.0.0.1:" + port);
        try (var connection = client.connect()) {
            return connection.sync().keys(pattern);
        } finally {
            client.shutdown();
        }
    }

    private static String keyRing() {
        byte[] key = new byte[32];
        Arrays.fill(key, (byte) 17);
        return "v1:" + Base64.getEncoder().encodeToString(key);
    }

    private static void await(Check check, ClusterSyncTaskRunner runner) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!check.done()) {
            if ("FAILED".equals(runner.phase()) || "BLOCKED".equals(runner.phase()))
                fail("Cluster runner entered " + runner.phase() + ": " + runner.lastFailure());
            if (System.nanoTime() >= deadline)
                fail("timed out waiting for Cluster replication; phase=" + runner.phase()
                        + ", spoolBytes=" + runner.spoolBytes());
            Thread.sleep(50);
        }
    }

    @FunctionalInterface
    private interface Check {
        boolean done();
    }
}
