package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.domain.WorkerSyncChannelCheckpoint;
import io.github.susongyan.redisops.worker.runtime.ClusterSyncTaskRunner.SourceSpec;
import io.github.susongyan.redisops.worker.runtime.SourceReplicationSessionTest.ScriptedMaster;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.runtime.RedisDataEndpointResolver.ClusterMaster;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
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
        var sync = mock(WorkerSyncExecutionPort.class);
        try (var runner = new ClusterSyncTaskRunner(task, false, id -> id == 1 ? source : target,
                sync, mock(SyncRunnerStateReporter.class),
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
            // No pipeline can begin until all anchors are recorded under the acquired generation.
            verify(sync, never()).registerSourceChannels(any(), any(), anyLong());
            var registration = new IllegalStateException("assignment unavailable");
            doAnswer(call -> {
                List<WorkerSyncChannelCheckpoint> rows = call.getArgument(0);
                assertEquals(List.of("[\"0-5999\"]", "[\"6000-11999\"]", "[\"12000-16383\"]"),
                        rows.stream().map(WorkerSyncChannelCheckpoint::slotRangesJson).toList());
                assertTrue(rows.stream().allMatch(row -> row.receivedOffset() == -1 && row.appliedOffset() == -1
                        && row.replicationId() == null && "FULL_SYNCING".equals(row.status())));
                throw registration;
            }).when(sync).registerSourceChannels(any(), eq("epoch"), eq(3L));
            runner.leaseAcquired(new WorkerSyncRuntime(17, "rid", "wid", now.plusSeconds(90), 3, "STARTING",
                    now, 0, null, null, 0, null, null, now, now));
            assertSame(registration, assertThrows(IllegalStateException.class, runner::start));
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
        var rest = ClusterTargetRouter.allSlots();
        rest.andNot(slots);
        var peer = new SourceSpec("master-b", new RedisEndpoint("b", 6379), rest);
        var mapped = ClusterSyncTaskRunner.recoverySources(List.of(current, peer),
                List.of(observed, row("master-b", "[\"2-79\",\"81-16383\"]")), new ObjectMapper());
        assertEquals("master-old-6379", mapped.getFirst().channel());
        assertEquals(current.endpoint(), mapped.getFirst().endpoint());
        assertEquals(current.slots(), mapped.getFirst().slots());
    }

    @Test
    void coldTakeoverRejectsAChangedSlotSetOrAmbiguousAnchors() {
        var all = ClusterTargetRouter.allSlots();
        var current = List.of(new SourceSpec("master-a", new RedisEndpoint("a", 6379), all));
        for (var rows : List.of(List.<WorkerSyncChannelCheckpoint>of(), List.of(row("master-a", "[\"0-8191\"]")),
                List.of(row("master-a", "[\"0-16383\"]"), row("master-b", "[\"0-16383\"]")),
                List.of(row("master-a", "[\"0-16383\"]"), row("master-b", "[\"2\"]")),
                List.of(row("master-a", "malformed")))) {
            var failure = assertThrows(SyncBlockedException.class,
                    () -> ClusterSyncTaskRunner.recoverySources(current, rows, new ObjectMapper()));
            assertEquals("BLOCKED_CLUSTER_TOPOLOGY_CHANGED", failure.reason());
        }
        all.clear(8192, 16384);
        // The same omission on both sides is not a valid assignment.
        var half = List.of(new SourceSpec("master-a", new RedisEndpoint("a", 6379), all));
        assertThrows(SyncBlockedException.class, () -> ClusterSyncTaskRunner.recoverySources(half,
                List.of(row("master-a", "[\"0-8191\"]")), new ObjectMapper()));
    }

    @Test
    void missingOriginalChannelsStopTakeoverBeforeAnyTargetOrSourceHandshake(@TempDir Path data)
            throws Exception {
        try (var fixture = new Recovery(data, false)) {
            fixture.runner.resume();
            verify(fixture.reporter, timeout(3000)).transition(eq(17L), eq(SyncContractStatus.BLOCKED),
                    isNull(), eq("BLOCKED_CLUSTER_TOPOLOGY_CHANGED"), any(), any());
            verify(fixture.router, never()).publishFences(any(), any(), any());
            verify(fixture.endpoints).resolveClusterMasters(fixture.source);
        }
    }

    @Test
    void coldPauseWaitsForPendingTargetCursorThenSkipsTheSourceHandshake(@TempDir Path data)
            throws Exception {
        try (var fixture = new Recovery(data, true); var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            when(fixture.router.publishFences(any(), any(), any())).thenAnswer(call -> {
                entered.countDown();
                assertTrue(release.await(10, TimeUnit.SECONDS));
                return fixture.publication(call.getArgument(1));
            });
            fixture.runner.resume();
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            var pause = executor.submit(fixture.runner::pause);
            try {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (!"PAUSING".equals(fixture.runner.phase()) && !pause.isDone() && System.nanoTime() < deadline)
                    Thread.sleep(5);
                assertEquals("PAUSING", fixture.runner.phase());
                assertFalse(pause.isDone());
            } finally {
                release.countDown();
            }
            pause.get(5, TimeUnit.SECONDS);
            assertEquals("PAUSED", fixture.runner.phase());
            assertFalse(fixture.runner.pausedDuringFull());
            verify(fixture.endpoints).resolveClusterMasters(fixture.source);
            verify(fixture.router).readWindowState(any());
            verify(fixture.reporter, never()).purgeTargetIfTerminal(anyLong());
            // The first new lookup is allowed only on the next RESUME. Recheck the same target cursor.
            fixture.runner.resume();
            fixture.verifyProtocolBlock();
            verify(fixture.router, times(2)).readWindowState(any());
        }
    }

    @Test
    void aRefusedTargetCursorReadAfterDisconnectDoesNotPurgeTheCheckpoint(@TempDir Path data) throws Exception {
        try (var fixture = new Recovery(data, true)) {
            var channels = (List<?>) org.springframework.test.util.ReflectionTestUtils.getField(fixture.runner,
                    "channels");
            var outage = (SpoolTargetRecovery) org.springframework.test.util.ReflectionTestUtils
                    .getField(channels.getFirst(), "outage");
            outage.confirmed(fixture.cursor);
            doThrow(new RespProtocolException("GET checkpoint refused")).when(fixture.router).readWindowState(any());
            fixture.runner.resume();
            verify(fixture.reporter, timeout(3000)).transition(eq(17L), eq(SyncContractStatus.BLOCKED),
                    isNull(), eq("BLOCKED_TARGET_UNREACHABLE"), any(), any());
            verify(fixture.router, never()).publishFences(any(), any(), any());
            verify(fixture.reporter, never()).purgeTargetIfTerminal(anyLong());
        }
    }

    @Test
    void continuationProtocolRefusalKeepsTargetCursor(@TempDir Path data) throws Exception {
        try (var fixture = new Recovery(data, true)) {
            when(fixture.router.publishFences(any(), any(), any()))
                    .thenAnswer(call -> fixture.publication(call.getArgument(1)));
            fixture.runner.resume();
            fixture.verifyProtocolBlock();
        }
    }

    @Test
    void coldPauseRetiresAChannelAtTheHistoryBarrierBeforeItsPeerHasACursor(@TempDir Path data)
            throws Exception {
        try (var a = new ScriptedMaster();
                var b = new ScriptedMaster();
                var fixture = new Recovery(data, a, b);
                var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var release = new CountDownLatch(1);
            when(fixture.router.publishFences(any(), any(), any())).thenAnswer(call -> {
                if (call.<BitSet>getArgument(0).get(8192))
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                return fixture.publication(call.getArgument(1));
            });
            fixture.runner.resume();
            assertTrue(a.historyChecked.await(5, TimeUnit.SECONDS));
            var pause = executor.submit(fixture.runner::pause);
            try {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (!"PAUSING".equals(fixture.runner.phase()) && !pause.isDone() && System.nanoTime() < deadline)
                    Thread.sleep(5);
                assertEquals("PAUSING", fixture.runner.phase());
                // The checked channel must leave the barrier without waiting for its peer.
                verify(fixture.router, timeout(3000)).readWindowState(any());
            } finally {
                release.countDown();
            }
            pause.get(5, TimeUnit.SECONDS);
            assertEquals("PAUSED", fixture.runner.phase());
            assertEquals(List.of(), a.psyncsSoFar());
            assertEquals(List.of(), b.psyncsSoFar());
            assertEquals(0, a.acksSoFar(0) + b.acksSoFar(0));
            verify(fixture.router, times(2)).readWindowState(any());
        }
    }

    @Test
    void coldPauseClosesInFlightPsyncAndDoesNotAckAnAcceptedPeer(@TempDir Path data) throws Exception {
        try (var a = new ScriptedMaster(); var b = new ScriptedMaster(); var fixture = new Recovery(data, a, b)) {
            b.answerPsyncWith("", new byte[0]);
            when(fixture.router.publishFences(any(), any(), any()))
                    .thenAnswer(call -> fixture.publication(call.getArgument(1)));
            fixture.runner.resume();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while ((a.psyncsSoFar().isEmpty() || b.psyncsSoFar().isEmpty()) && System.nanoTime() < deadline)
                Thread.sleep(5);
            fixture.runner.pause();
            var requested = List.of("PSYNC " + SourceReplicationSessionTest.REPLICATION_ID + " 201");
            assertEquals(requested, a.psyncsSoFar());
            assertEquals(requested, b.psyncsSoFar());
            assertEquals("PAUSED", fixture.runner.phase());
            assertEquals(0, a.acksSoFar(0) + b.acksSoFar(0));
            verify(fixture.router, times(2)).readWindowState(any());
            verify(fixture.reporter, never()).purgeTargetIfTerminal(anyLong());
        }
    }

    @Test
    void commandRefusalAfterInfoKeepsEveryTargetCursor(@TempDir Path data) throws Exception {
        try (var a = new ScriptedMaster(); var b = new ScriptedMaster(); var fixture = new Recovery(data, a, b)) {
            b.answerPsyncWith("-NOPERM PSYNC denied\r\n", new byte[0]);
            when(fixture.router.publishFences(any(), any(), any()))
                    .thenAnswer(call -> fixture.publication(call.getArgument(1)));
            fixture.runner.resume();
            fixture.verifyProtocolBlock();
            assertEquals(List.of("PSYNC " + SourceReplicationSessionTest.REPLICATION_ID + " 201"), b.psyncsSoFar());
            assertEquals(0, a.acksSoFar(0) + b.acksSoFar(0));
        }
    }

    private static final class Recovery implements AutoCloseable {
        final WorkerRedisConnectionProfile source = profile(1);
        final RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
        final SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
        final ClusterTargetRouter router = mock(ClusterTargetRouter.class);
        final SimpleMeterRegistry meters = new SimpleMeterRegistry();
        final AtomicReference<TargetFence> owner = new AtomicReference<>();
        final TargetCheckpoint cursor = new TargetCheckpoint("epoch", 1, SourceReplicationSessionTest.REPLICATION_ID,
                200, 0, Instant.now());
        final ClusterSyncTaskRunner runner;

        Recovery(Path data, boolean registered) throws Exception {
            this(data, registered ? List.of(row("master-source-6379", "[\"0-16383\"]")) : List.of(),
                    List.of(master("source", 0, 16383)), true);
        }

        Recovery(Path data, ScriptedMaster a, ScriptedMaster b) throws Exception {
            this(data, List.of(row("master-a", "[\"0-8191\"]"), row("master-b", "[\"8192-16383\"]")),
                    List.of(new ClusterMaster(new RedisEndpoint("127.0.0.1", a.port()), "a", 0, 8191),
                            new ClusterMaster(new RedisEndpoint("127.0.0.1", b.port()), "b", 8192, 16383)),
                    false);
        }

        Recovery(Path data, List<WorkerSyncChannelCheckpoint> rows, List<ClusterMaster> topology,
                boolean refuseLookup) throws Exception {
            var target = profile(2);
            var sync = mock(WorkerSyncExecutionPort.class);
            when(sync.sourceChannels(17)).thenReturn(rows);
            var lookup = when(endpoints.resolveClusterMasters(source)).thenReturn(topology);
            if (refuseLookup)
                lookup.thenThrow(new RespProtocolException("CLUSTER SLOTS refused during resume"));
            when(endpoints.resolveClusterMasters(target)).thenReturn(List.of(master("target", 0, 16383)));
            when(endpoints.readServerVersion(any(), any())).thenReturn("7.4.2");
            Instant now = Instant.now();
            var task = new WorkerSyncTask(17L, "SYNC-17", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                    SyncContractStatus.RESUMING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{}", "PRESERVE", 50_000,
                    100_000_000, 64L * 1024 * 1024, 1, 100, 100, "HYBRID", "RESUME", true, "ticket", null,
                    "epoch", null, null, 1, now, now, null);
            runner = new ClusterSyncTaskRunner(task, true, id -> id == 1 ? source : target,
                    sync, reporter, new SpoolKeyProvider("", "NONE"), endpoints, new ObjectMapper(), data, 1024,
                    Duration.ofSeconds(8), Duration.ofSeconds(5), 1, 1, 1, 100, 1024, 64 * 1024 * 1024L,
                    Duration.ZERO, Duration.ofSeconds(1), new SplitKeySettings(0, 64 * 1024, 128, 0, false),
                    meters);
            runner.prepare();
            runner.leaseAcquired(new WorkerSyncRuntime(17, "rid", "wid", now.plusSeconds(90), 2, "RESUMING",
                    now, 0, null, null, 0, null, null, now, now));
            var channels = ClusterSyncTaskRunner.class.getDeclaredField("channels");
            channels.setAccessible(true);
            for (var channel : (List<?>) channels.get(runner)) {
                var routedTarget = channel.getClass().getDeclaredField("routedTarget");
                routedTarget.setAccessible(true);
                routedTarget.set(channel, router);
            }
            when(router.readWindowState(any())).thenAnswer(
                    call -> new TargetCommandSession.ControlState(Optional.of(owner.get()), Optional.of(cursor)));
        }

        TargetCommandSession.FencePublication publication(TargetFence fence) {
            owner.set(fence);
            return new TargetCommandSession.FencePublication(fence, Optional.of(cursor));
        }

        void verifyProtocolBlock() throws Exception {
            verify(reporter, timeout(3000)).transition(eq(17L), eq(SyncContractStatus.BLOCKED), isNull(),
                    eq("BLOCKED_SOURCE_TRANSIENT"), any(), any());
            assertEquals("BLOCKED", runner.phase());
            verify(reporter, never()).purgeTargetIfTerminal(anyLong());
            verify(reporter, never()).transition(eq(17L), eq(SyncContractStatus.FAILED), any(), any(), any(), any());
            verify(endpoints, times(2)).resolveClusterMasters(source);
        }

        @Override
        public void close() {
            runner.close();
            meters.close();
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
