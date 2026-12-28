package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.domain.WorkerSyncChannelCheckpoint;
import io.github.susongyan.redisops.worker.runtime.ClusterSyncTaskRunner.SourceSpec;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.runtime.RedisDataEndpointResolver.ClusterMaster;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.BitSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ClusterSyncTaskRunnerTest {
    @Test
    void channelMappingMustFitWithoutTruncationBeforeFullSync() {
        var address = new RedisEndpoint("a".repeat(155), 6379);
        var slots = new BitSet();
        slots.set(0, 16384);
        assertDoesNotThrow(() -> new SourceSpec("a".repeat(160), address, slots));
        assertThrows(SyncBlockedException.class, () -> new SourceSpec("a".repeat(161), address, slots));
        assertThrows(SyncBlockedException.class,
                () -> new SourceSpec("source", new RedisEndpoint("b".repeat(156), 6379), slots));
        for (int i = 1; i < 512; i += 2)
            slots.clear(i);
        var failure = assertThrows(SyncBlockedException.class, () -> new SourceSpec("master-a", address, slots));
        assertEquals("BLOCKED_CLUSTER_TOPOLOGY", failure.reason());
    }

    @Test
    void prepareReadsOneTargetTopologyAndProbesEveryDistinctMasterInParallel(@TempDir Path data) throws Exception {
        var source = profile(1L);
        var target = profile(2L);
        var endpoints = mock(RedisDataEndpointResolver.class);
        var sources = List.of(master("s1", 0, 5999), master("s2", 6000, 11999), master("s3", 12000, 16383));
        // Different slot boundaries, including two non-contiguous ranges owned by the same endpoint.
        var targets = List.of(master("t1", 0, 999), master("t2", 1000, 2999), master("t3", 3000, 5999),
                master("t4", 6000, 8999), master("t5", 9000, 11999), master("t6", 12000, 14999),
                master("t1", 15000, 16383));
        when(endpoints.resolveClusterMasters(source)).thenReturn(sources);
        when(endpoints.resolveClusterMasters(target)).thenReturn(targets);
        expectConcurrentProbes(endpoints, source, 3);
        expectConcurrentProbes(endpoints, target, 6);

        Instant now = Instant.now();
        var task = new WorkerSyncTask(17L, "SYNC-17", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{}", "PRESERVE", 50_000,
                100_000_000, 64L * 1024 * 1024, 1, 100, 100, "SPOOL", "START", true, "ticket", null, "epoch", null,
                null, 1, now, now, null);
        var meters = new SimpleMeterRegistry();
        try (var runner = new ClusterSyncTaskRunner(task, false, id -> id == 1 ? source : target,
                mock(WorkerSyncExecutionPort.class), mock(SyncRunnerStateReporter.class),
                new SpoolKeyProvider("", "NONE"), endpoints, new ObjectMapper(), data, 1024,
                Duration.ofSeconds(1), Duration.ofSeconds(10), 1, 1, 1, 100, 1024, 64 * 1024 * 1024L,
                Duration.ZERO, Duration.ofSeconds(1), new SplitKeySettings(0, 64 * 1024, 128, 0, false),
                meters)) {
            runner.prepare();
            assertEquals("PREPARED", runner.phase());
            assertEquals(3, meters.find("sync_source_watermark_failed_total").counters().size());
            verify(endpoints).resolveClusterMasters(source);
            verify(endpoints).resolveClusterMasters(target);
            for (var master : sources)
                verify(endpoints).readServerVersion(source, master.endpoint());
            for (var endpoint : targets.stream().map(ClusterMaster::endpoint).distinct().toList())
                verify(endpoints).readServerVersion(target, endpoint);
            verifyNoMoreInteractions(endpoints);
        } finally {
            meters.close();
        }
    }

    @Test
    void coldTakeoverMatchesDisjointSlotsToTheOriginalAnchorNameDespitePromotion() {
        var slots = new BitSet();
        slots.set(0, 2);
        slots.set(80);
        var current = new SourceSpec("master-new-6379", new RedisEndpoint("new", 6379), slots);
        var observed = row("master-old-6379", "[\"0-1\", \"80\"]");
        var mapped = ClusterSyncTaskRunner.recoverySources(List.of(current), List.of(observed), new ObjectMapper());
        assertEquals("master-old-6379", mapped.getFirst().channel());
        assertEquals(current.endpoint(), mapped.getFirst().endpoint());
        assertEquals(current.slots(), mapped.getFirst().slots());
    }

    @Test
    void coldTakeoverRejectsAChangedSlotSetOrAmbiguousAnchors() {
        var slots = new BitSet();
        slots.set(0, 2);
        var current = List.of(new SourceSpec("master-a", new RedisEndpoint("a", 6379), slots));
        for (var rows : List.of(List.of(row("master-a", "[\"0\"]")),
                List.of(row("master-a", "[\"0-1\"]"), row("master-b", "[\"0-1\"]")),
                List.of(row("master-a", "[\"0-1\"]"), row("master-b", "[\"2\"]")),
                List.of(row("master-a", "malformed")))) {
            var failure = assertThrows(SyncBlockedException.class,
                    () -> ClusterSyncTaskRunner.recoverySources(current, rows, new ObjectMapper()));
            assertEquals("BLOCKED_CLUSTER_TOPOLOGY_CHANGED", failure.reason());
        }
    }

    private static WorkerSyncChannelCheckpoint row(String name, String slots) {
        return new WorkerSyncChannelCheckpoint(17, name, "old:6379", slots, "unknown", 200, 100,
                "RUNNING", Instant.EPOCH, Instant.EPOCH);
    }

    private static void expectConcurrentProbes(RedisDataEndpointResolver endpoints,
            WorkerRedisConnectionProfile profile, int count) throws Exception {
        var arrived = new CountDownLatch(count);
        when(endpoints.readServerVersion(eq(profile), any())).thenAnswer(call -> {
            arrived.countDown();
            assertTrue(arrived.await(5, TimeUnit.SECONDS), "every master must receive INFO before any reply");
            return "7.0.10";
        });
    }

    private static WorkerRedisConnectionProfile profile(long id) {
        return new WorkerRedisConnectionProfile(id, WorkerClusterMode.CLUSTER,
                List.of("seed:6379"), null, null, "NONE", null);
    }

    private static ClusterMaster master(String name, int start, int end) {
        return new ClusterMaster(new RedisEndpoint(name, 6379), name, start, end);
    }
}
