package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.CommandPlan.PlannedCommand;
import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.github.susongyan.redisops.worker.runtime.RedisDataEndpointResolver.ClusterMaster;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;

import java.io.DataOutputStream;
import java.io.FileOutputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicLong;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.util.ReflectionTestUtils.*;

@Timeout(15)
class RunnerFailureBoundaryTest {
    @TempDir
    Path directory;

    private final WorkerSyncExecutionPort sync = mock(WorkerSyncExecutionPort.class);
    private final SyncRunnerStateReporter reporter = mock(SyncRunnerStateReporter.class);
    private final RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
    private final ReplicationCommand increment = new ReplicationCommand("INCR",
            List.of("INCR".getBytes(US_ASCII), "k".getBytes(US_ASCII)), 1, 21);

    @Test
    void emptyReplacementQueueCannotReportCaughtUpUntilTheSourceWatermarkIsCovered() throws Exception {
        try (var runner = runner(false)) {
            var watermark = mock(SourceOffsetWatermark.class, withSettings().mockMaker("mock-maker-inline"));
            setField(runner, "watermark", watermark);
            setField(runner, "replicationId", "history");
            setField(runner, "awaitingResumeWatermark", true);
            ((AtomicLong) getField(runner, "appliedOffset")).set(100);
            ((AtomicLong) getField(runner, "receivedOffset")).set(100);
            invokeMethod(runner, "markCaughtUpIfNeeded");
            when(watermark.watermark()).thenReturn(new SourceOffsetWatermark.Watermark(
                    new SourceOffsetWatermark.MasterOffset("history", 200), Instant.now()));
            invokeMethod(runner, "markCaughtUpIfNeeded");
            verifyNoInteractions(reporter);
            ((AtomicLong) getField(runner, "appliedOffset")).set(200);
            ((AtomicLong) getField(runner, "receivedOffset")).set(200);
            invokeMethod(runner, "markCaughtUpIfNeeded");
            verify(reporter).transition(eq(17L), eq(SyncContractStatus.CAUGHT_UP), eq(0L), isNull(), isNull(), any());
        }
    }

    @Test
    void revocationCancelsPendingWritesWithoutFailingOrPurgingTheSuccessor() throws Exception {
        try (var runner = runner(true);
                var server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            server.setSoTimeout(5000);
            var target = new RedisEndpoint("127.0.0.1", server.getLocalPort());
            var channels = (ClusterTargetChannels) getField(runner, "targetChannels");
            var result = channels.submit(target, 0, List.of(new PlannedCommand(0, increment.arguments())));
            try (var peer = server.accept()) {
                peer.setSoTimeout(5000);
                assertEquals('*', peer.getInputStream().read());
                runner.revokeLease();
                // Deliver the interrupted apply before the manager calls cancel().
                var interrupted = assertThrows(RuntimeException.class, result::join);
                assertTrue(interrupted instanceof CancellationException
                        || interrupted.getCause() instanceof LeaseGuard.LeaseLostException);
                invokeMethod(runner, "channelFailed", channel(runner), interrupted);
                assertEquals("LEASE_LOST", runner.phase());
                verifyNoInteractions(reporter);
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void sourceLossWithFailedRpoInvalidationPreservesTheConfirmedCursor(boolean cluster) throws Exception {
        try (var runner = runner(cluster)) {
            var input = channel(runner);
            setField(runner, "phase", "CAUGHT_UP");
            setField(input, "caughtUp", true);
            setField(input, cluster ? "disconnecting" : "disconnected", true);
            if (cluster)
                setField(input, "incremental", true);
            else
                setField(input, "persistedOffset", 0L);
            doThrow(new IllegalStateException("lock timeout")).doNothing().when(sync).updateTaskRpo(17L, null);
            var blocked = assertThrows(SyncBlockedException.class, () -> invokeMethod(input, "applyLive"));
            if (cluster)
                invokeMethod(runner, "channelFailed", input, blocked);
            else
                invokeMethod(runner, "fail", blocked);
            assertEquals("BLOCKED", runner.phase());
            verify(reporter).transition(eq(17L), eq(SyncContractStatus.BLOCKED), isNull(),
                    eq("BLOCKED_RPO_UPDATE"), anyString(), anyString());
            verify(reporter, never()).purgeTargetIfTerminal(anyLong());
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,true", "true,true", "false,false", "true,false"})
    void failedForceAfterWritingARecordBlocksInsteadOfReconnecting(boolean cluster, boolean incremental)
            throws Exception {
        try (var runner = runner(cluster)) {
            var reader = channel(runner);
            // SPOOL starts the reader before RESTORE completes. A failure during that overlap
            // needs fresh authorization even though a reader exists.
            setField(runner, "phase", incremental ? "INCR_SYNCING" : "FULL_SYNCING");
            if (cluster)
                setField(reader, "incremental", incremental);
            else if (incremental)
                setField(reader, "persistedOffset", 0L);
            var source = mock(SourceReplicationSession.class, withSettings().mockMaker("mock-maker-inline"));
            when(source.readCommand()).thenReturn(increment);
            setField(reader, "source", source);
            var spool = (EncryptedSpool) getField(reader, "spool");
            // Write the full record to the real stream, then fail only its durability barrier.
            invokeMethod(spool, "rotate");
            var closed = new FileOutputStream(directory.resolve("closed").toFile());
            closed.close();
            setField(spool, "commandFile", closed);
            clearInvocations(endpoints);

            invokeMethod(reader, "readLoop");

            assertEquals("BLOCKED", runner.phase());
            verify(reporter).transition(eq(17L), eq(SyncContractStatus.BLOCKED), isNull(),
                    eq(incremental ? "BLOCKED_SOURCE_READER_EXITED" : "BLOCKED_REQUIRES_FULL_RESYNC"),
                    contains("spool"), anyString());
            verify(reporter, never()).purgeTargetIfTerminal(anyLong());
            verify(source, never()).acknowledge(anyLong());
            verifyNoInteractions(endpoints);
        }
    }

    @Test
    void sealingALostSegmentStopsTheReader() throws Exception {
        try (var spool = spool()) {
            spool.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE);
            spool.prepare();
            var inbox = new IncrementalInbox(spool, new AtomicLong(), () -> 0L);
            inbox.publish(increment);
            ((FileOutputStream) getField(spool, "commandFile")).close();
            var blocked = assertThrows(SyncBlockedException.class, inbox::sealForPressure);
            assertEquals("BLOCKED_SOURCE_READER_EXITED", blocked.reason());
            assertEquals(-1, spool.durableEndOffset());
        }
    }

    @Test
    void partialWriteForcesTailValidationEvenIfCloseCanFlush() throws Exception {
        var received = new AtomicLong();
        try (var spool = spool()) {
            spool.prepare();
            var inbox = new IncrementalInbox(spool, received, () -> 0L);
            inbox.publish(increment);
            var stream = (DataOutputStream) getField(spool, "commandOutput");
            setField(spool, "commandOutput", new DataOutputStream(new FilterOutputStream(stream) {
                @Override
                public void write(byte[] bytes, int start, int count) throws IOException {
                    out.write(bytes, start, 2);
                    throw new IOException("partial record");
                }
            }));
            var next = new ReplicationCommand("INCR", increment.arguments(), 22, 42);
            assertThrows(SyncBlockedException.class, () -> inbox.publish(next));
            assertEquals(21, received.get());
        }
        try (var reopened = spool()) {
            assertFalse(Files.exists(reopened.directory().resolve(".clean")));
            reopened.prepare();
            assertEquals(21, reopened.durableEndOffset());
            assertEquals(1, reopened.commandsAfter(0).size());
        }
    }

    private EncryptedSpool spool() {
        return new EncryptedSpool(directory, 17, null, null, SpoolEncryption.NONE, 1024, 16384);
    }

    private static Object channel(SyncTaskRunner runner) {
        return runner instanceof ClusterSyncTaskRunner ? ((List<?>) getField(runner, "channels")).getFirst() : runner;
    }

    private SyncTaskRunner runner(boolean cluster) throws IOException {
        var now = Instant.now();
        var task = new WorkerSyncTask(17L, "SYNC-17", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.INCR_SYNCING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{}", "PRESERVE",
                50000, 100_000_000, 16384L, 1, 100, 100, "SPOOL", "START", true, "ticket", null, "epoch",
                null, null, 1, now, now, null);
        var keys = new SpoolKeyProvider("", "NONE");
        var split = new SplitKeySettings(0, 64 * 1024, 128, 0, false);
        var timeout = Duration.ofSeconds(5);
        SyncTaskRunner runner;
        if (cluster) {
            when(endpoints.resolveClusterMasters(any())).thenReturn(List.of(
                    new ClusterMaster(new RedisEndpoint("node", 6379), "node", 0, 16383)));
            when(endpoints.readServerVersion(any(), any())).thenReturn("7.0.15");
            runner = new ClusterSyncTaskRunner(task, false, id -> new WorkerRedisConnectionProfile(id,
                    WorkerClusterMode.CLUSTER, List.of("node:6379"), null, null, "NONE", null),
                    sync, reporter, keys, endpoints, new ObjectMapper(), directory, 1024, timeout, timeout,
                    1, 1, 1, 100, 1024, 16384, Duration.ZERO, timeout, split, new SimpleMeterRegistry());
            ((ClusterSyncTaskRunner) runner).configureSpoolFsync(0, 1);
            runner.prepare();
        } else {
            runner = new StandaloneSyncTaskRunner(task, false, null, sync, reporter, keys, endpoints,
                    new ObjectMapper(), directory, 1024, timeout, timeout, 1, 1, 1, 100, 1024, 16384,
                    Duration.ZERO, timeout, split, new SimpleMeterRegistry());
            ((StandaloneSyncTaskRunner) runner).configureSpoolFsync(0, 1);
            invokeMethod(runner, "prepareSpool");
        }
        runner.leaseAcquired(new WorkerSyncRuntime(17, "runtime", "worker", now.plusSeconds(60), 1,
                "INCR_SYNCING", now, 0, 1L, now, 0, null, null, now, now));
        return runner;
    }
}
