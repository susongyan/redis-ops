package io.github.susongyan.redisops.worker.runtime;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SyncControlWorkerTest {
    private static WorkerIdentity identity(String name) {
        return new WorkerIdentity(name, "", 8081, -1);
    }

    @Test
    void reportsClaimAndExecutionTimesOnPrecheckReturnAndStartFailureWithoutTokensOrPayloads() throws Exception {
        var jobs = mock(WorkerControlJobPort.class);
        var coordinator = mock(NativeSyncCoordinator.class);
        var check = new WorkerControlJob(12, "SYNC_PRECHECK", 4, "scan-token", null, 1, 60000, 240);
        var start = new WorkerControlJob(13, "SYNC_START", 5, "start-token", "epoch", 3, 85000, 175);
        when(jobs.claim(eq(check.type()), anyString(), any(), anyString(), anyLong(), anyBoolean()))
                .thenReturn(Optional.of(check));
        when(jobs.claim(eq(start.type()), anyString(), any(), anyString(), anyLong(), anyBoolean()))
                .thenReturn(Optional.of(start));
        var scan = new CompletableFuture<Thread>();
        doAnswer(call -> {
            scan.complete(Thread.currentThread());
            return null;
        }).when(coordinator).precheck(check);
        doThrow(new IllegalStateException("probe failure")).when(coordinator).start(5, "epoch");
        when(jobs.retryOrFail(eq(13L), eq("start-token"), anyString())).thenReturn(true);
        Logger logger = (Logger) LoggerFactory.getLogger(SyncControlWorker.class);
        var messages = new ListAppender<ILoggingEvent>();
        messages.start();
        logger.addAppender(messages);
        try {
            var worker = new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60);
            worker.poll();
            assertTrue(scan.get(3, TimeUnit.SECONDS).join(Duration.ofSeconds(3)));
            worker.stop();
            var timings = messages.list.stream().map(ILoggingEvent::getFormattedMessage)
                    .filter(line -> line.startsWith("SYNC_CONTROL "))
                    .map(line -> line.replaceFirst("executeMs=[0-9]+", "executeMs=<ms>")).sorted().toList();
            assertEquals(List.of(
                    "SYNC_CONTROL taskId=4 jobId=12 action=SYNC_PRECHECK attempt=1 ageMs=60000 dueMs=240 "
                            + "executeMs=<ms> outcome=RETURNED",
                    "SYNC_CONTROL taskId=5 jobId=13 action=SYNC_START attempt=3 ageMs=85000 dueMs=175 "
                            + "executeMs=<ms> outcome=FAILED"),
                    timings);
        } finally {
            logger.detachAppender(messages);
            messages.stop();
        }
    }

    @Test
    void independentPrechecksUseTheExplicitAllowanceAndLeaveTheRestInMysql() throws Exception {
        var jobs = mock(WorkerControlJobPort.class);
        var coordinator = mock(NativeSyncCoordinator.class);
        var first = new WorkerControlJob(1, "SYNC_PRECHECK", 4, "first", null);
        var second = new WorkerControlJob(2, "SYNC_PRECHECK", 5, "second", null);
        when(jobs.claim(eq(first.type()), anyString(), any(), anyString(), anyLong(), anyBoolean()))
                .thenReturn(Optional.of(first), Optional.of(second));
        var entered = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        doAnswer(call -> {
            entered.countDown();
            release.await(10, TimeUnit.SECONDS);
            return null;
        }).when(coordinator).precheck(any(WorkerControlJob.class));
        var worker = new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60, 5, 30, 2);
        try {
            worker.poll();
            worker.poll();
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            worker.poll();
            verify(jobs, times(2)).claim(eq(first.type()), anyString(), any(), anyString(), anyLong(), anyBoolean());
        } finally {
            release.countDown();
            worker.stop();
        }
    }

    @Test
    void slowPrecheckRenewsWithoutBlockingCancelOrClaimingAnotherScan() throws Exception {
        var jobs = mock(WorkerControlJobPort.class);
        var coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-1");
        Duration lease = Duration.ofSeconds(1);
        var check = new WorkerControlJob(12L, "SYNC_PRECHECK", 4L, "scan-token", null);
        var cancel = new WorkerControlJob(13L, "SYNC_CANCEL", 7L, "cancel-token", null);
        when(jobs.claim(eq(check.type()), anyString(), eq(lease), anyString(), anyLong(), anyBoolean()))
                .thenReturn(Optional.of(check));
        when(jobs.claimForRuntime(eq(cancel.type()), anyString(), anyString(), eq(lease), anyBoolean()))
                .thenReturn(Optional.empty(), Optional.of(cancel));
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var scan = new AtomicReference<Thread>();
        doAnswer(call -> {
            scan.set(Thread.currentThread());
            entered.countDown();
            assertTrue(release.await(10, TimeUnit.SECONDS));
            return null;
        }).when(coordinator).precheck(check);
        when(jobs.renew(check.id(), check.leaseOwner(), lease)).thenReturn(true);
        var worker = new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60, 5, 1);
        try {
            worker.poll();
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            worker.poll();
            verify(coordinator).cancel(7L);
            verify(jobs).complete(13L, "cancel-token");
            verify(jobs).claim(eq(check.type()), anyString(), eq(lease), anyString(), anyLong(), anyBoolean());
            verify(jobs, timeout(3000).atLeastOnce()).renew(12L, "scan-token", lease);
        } finally {
            release.countDown();
            if (scan.get() != null)
                assertTrue(scan.get().join(Duration.ofSeconds(3)));
        }
        verify(jobs, never()).complete(eq(12L), anyString());
    }

    @Test
    void slowStartsRenewWithoutBlockingOtherTasksOrOverlappingTheSameTask() throws Exception {
        var jobs = mock(WorkerControlJobPort.class);
        var coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-1");
        Duration lease = Duration.ofSeconds(1);
        var start = new WorkerControlJob(7, "SYNC_START", 1, "start-token", "first");
        var restart = new WorkerControlJob(8, "SYNC_RESTART_FULL", 2, "restart-token", "second");
        var cancel = new WorkerControlJob(9, "SYNC_CANCEL", 3, "cancel-token", null);
        var limits = new WorkerControlJob(10, "SYNC_RATE_LIMIT", 1, "limits-token", null);
        when(jobs.claim(eq(start.type()), anyString(), eq(lease), anyString(), anyLong(), anyBoolean()))
                .thenReturn(Optional.of(start), Optional.empty());
        when(jobs.claimForRuntime(eq(restart.type()), anyString(), anyString(), eq(lease), anyBoolean()))
                .thenReturn(Optional.of(restart), Optional.empty());
        when(jobs.claimForRuntime(eq(cancel.type()), anyString(), anyString(), eq(lease), anyBoolean()))
                .thenReturn(Optional.empty(), Optional.of(cancel));
        when(jobs.claimForRuntime(eq(limits.type()), anyString(), anyString(), eq(lease), anyBoolean()))
                .thenReturn(Optional.empty(), Optional.of(limits));
        when(jobs.renew(anyLong(), anyString(), eq(lease))).thenReturn(true);
        var entered = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        org.mockito.stubbing.Answer<Void> waitForRelease = call -> {
            entered.countDown();
            assertTrue(release.await(10, TimeUnit.SECONDS));
            return null;
        };
        doAnswer(waitForRelease).when(coordinator).start(1, "first");
        doAnswer(waitForRelease).when(coordinator).restartFull(2, "second");
        var worker = new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60, 5, 1);
        try {
            CompletableFuture.runAsync(worker::poll).get(3, TimeUnit.SECONDS);
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            CompletableFuture.runAsync(worker::poll).get(3, TimeUnit.SECONDS);
            verify(coordinator).cancel(3);
            verify(jobs).complete(9, "cancel-token");
            verify(jobs).defer(eq(10L), eq("limits-token"), eq(Duration.ofSeconds(1)), contains("in progress"));
            verify(coordinator, never()).limits(1);
            verify(jobs, timeout(3000).atLeastOnce()).renew(7, "start-token", lease);
            verify(jobs, timeout(3000).atLeastOnce()).renew(8, "restart-token", lease);
            var stopping = CompletableFuture.runAsync(worker::stop);
            assertThrows(TimeoutException.class, () -> stopping.get(100, TimeUnit.MILLISECONDS));
            release.countDown();
            stopping.get(3, TimeUnit.SECONDS);
            worker.poll();
            verify(jobs, times(2)).claim(eq(start.type()), anyString(), eq(lease), anyString(), anyLong(),
                    anyBoolean());
        } finally {
            release.countDown();
            worker.stop();
        }
        verify(jobs).complete(7, "start-token");
        verify(jobs).complete(8, "restart-token");
        verify(jobs, never()).retryOrFail(anyLong(), anyString(), anyString());
    }

    @Test
    void failedStartSettlementDoesNotStrandTheTaskOnThisWorker() throws Exception {
        var jobs = mock(WorkerControlJobPort.class);
        var coordinator = mock(NativeSyncCoordinator.class);
        var first = new WorkerControlJob(7, "SYNC_START", 1, "first", "epoch");
        var retry = new WorkerControlJob(7, "SYNC_START", 1, "retry", "epoch");
        when(jobs.claim(eq(first.type()), anyString(), any(), anyString(), anyLong(), anyBoolean()))
                .thenReturn(Optional.of(first), Optional.of(retry));
        var attempt = new CompletableFuture<Thread>();
        doAnswer(call -> {
            attempt.complete(Thread.currentThread());
            throw new IllegalStateException("acknowledgement unavailable");
        }).when(jobs).complete(7, "first");
        when(jobs.retryOrFail(eq(7L), eq("first"), anyString())).thenThrow(new IllegalStateException("offline"));
        var worker = new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60);
        worker.poll();
        assertTrue(attempt.get(3, TimeUnit.SECONDS).join(Duration.ofSeconds(3)));
        worker.poll();
        worker.stop();
        verify(jobs).complete(7, "retry");
        verify(jobs, never()).defer(anyLong(), anyString(), any(), anyString());
    }

    @Test
    void failedResumeIsRetriedInsteadOfCompletingControlJob() {
        WorkerControlJobPort jobs = mock(WorkerControlJobPort.class);
        NativeSyncCoordinator coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-1");
        WorkerControlJob job = new WorkerControlJob(7L, "SYNC_RESUME", 1L, "lease", null);
        when(jobs.claimForRuntime(eq("SYNC_RESUME"), anyString(), anyString(), any(), eq(true)))
                .thenReturn(Optional.of(job));
        doThrow(new IllegalStateException("resume failed", new java.net.ConnectException("Connection refused")))
                .when(coordinator).resume(1L);
        new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60).poll();
        // The job row carries the whole cause chain, not the outer message alone (ADR-041 §2).
        verify(jobs).retryOrFail(7L, "lease",
                "IllegalStateException: resume failed <- ConnectException: Connection refused");
        verify(jobs, never()).complete(anyLong(), anyString());
    }

    @Test
    void usesANewControlLeaseWhenThePreviousAcknowledgementFailed() {
        WorkerControlJobPort jobs = mock(WorkerControlJobPort.class);
        NativeSyncCoordinator coordinator = mock(NativeSyncCoordinator.class);
        String runtimeOwner = "w".repeat(128);
        when(coordinator.instanceId()).thenReturn(runtimeOwner);
        when(jobs.claimForRuntime(eq("SYNC_RATE_LIMIT"), anyString(), eq(runtimeOwner), any(), eq(true)))
                .thenAnswer(
                        call -> Optional.of(new WorkerControlJob(7L, "SYNC_RATE_LIMIT", 1L, call.getArgument(1), null)))
                .thenAnswer(call -> Optional
                        .of(new WorkerControlJob(8L, "SYNC_RATE_LIMIT", 2L, call.getArgument(1), null)));
        doThrow(new IllegalStateException("acknowledgement unavailable")).when(jobs).complete(eq(7L), anyString());
        when(jobs.retryOrFail(eq(7L), anyString(), anyString())).thenThrow(new IllegalStateException("offline"));

        var worker = new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60);
        worker.poll();
        worker.poll();

        // The previous RUNNING row must not be a candidate for the second claim's owner lookup.
        var owners = ArgumentCaptor.forClass(String.class);
        verify(jobs, times(2)).claimForRuntime(eq("SYNC_RATE_LIMIT"), owners.capture(), eq(runtimeOwner), any(),
                eq(true));
        String first = owners.getAllValues().get(0);
        String second = owners.getAllValues().get(1);
        assertNotEquals(first, second);
        assertTrue(first.length() <= 160 && second.length() <= 160);
        verify(jobs).retryOrFail(eq(7L), eq(first), anyString());
        verify(jobs).complete(8L, second);
    }

    @Test
    void routesRunningControlsToRuntimeOwnerOrHandlesLeaseExpiry() {
        WorkerControlJobPort jobs = mock(WorkerControlJobPort.class);
        NativeSyncCoordinator coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-1");
        when(jobs.claim(anyString(), anyString(), any(), anyString(), anyLong(), anyBoolean()))
                .thenReturn(Optional.empty());
        when(jobs.claimForRuntime(anyString(), anyString(), anyString(), any(), anyBoolean()))
                .thenReturn(Optional.empty());

        new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60).poll();

        verify(jobs).claim(eq("SYNC_PRECHECK"), anyString(), eq(Duration.ofSeconds(30)), eq("worker-1"), eq(60L),
                eq(true));
        verify(jobs).claim(eq("SYNC_START"), anyString(), eq(Duration.ofSeconds(30)), eq("worker-1"), eq(60L),
                eq(true));
        verify(jobs).claimForRuntime(eq("SYNC_RESUME"), anyString(), eq("worker-1"),
                eq(Duration.ofSeconds(30)), eq(true));
        verify(jobs).claimForRuntime(eq("SYNC_RESTART_FULL"), anyString(), eq("worker-1"),
                eq(Duration.ofSeconds(30)), eq(true));
        verify(jobs).claimForRuntime(eq("SYNC_CANCEL"), anyString(), eq("worker-1"),
                eq(Duration.ofSeconds(30)), eq(true));
        verify(jobs).claimForRuntime(eq("SYNC_PAUSE"), anyString(), eq("worker-1"),
                eq(Duration.ofSeconds(30)), eq(true));
        verify(jobs).claimForRuntime(eq("SYNC_FINISH"), anyString(), eq("worker-1"),
                eq(Duration.ofSeconds(30)), eq(true));
        verify(jobs).claimForRuntime(eq("SYNC_RATE_LIMIT"), anyString(), eq("worker-1"),
                eq(Duration.ofSeconds(30)), eq(true));
    }

    @Test
    void pauseCanSettleAtCapacityAndOnlyItsOwnTransactionAcknowledgesTheJob() {
        var jobs = mock(WorkerControlJobPort.class);
        var coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-1");
        when(coordinator.isAtCapacity()).thenReturn(true);
        var pause = new WorkerControlJob(7L, "SYNC_PAUSE", 1L, "lease-pause", null);
        when(jobs.claimForRuntime(eq("SYNC_PAUSE"), anyString(), eq("worker-1"), any(), eq(true)))
                .thenReturn(Optional.of(pause));
        new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60).poll();
        verify(coordinator).pause(pause);
        verify(jobs, never()).complete(anyLong(), anyString());
        verify(jobs, never()).retryOrFail(anyLong(), anyString(), anyString());
    }

    @Test
    void restrictsStartAndResumeClaimsToOwnedTasksWhenAtCapacity() {
        WorkerControlJobPort jobs = mock(WorkerControlJobPort.class);
        NativeSyncCoordinator coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-1");
        when(coordinator.isAtCapacity()).thenReturn(true);
        when(jobs.claim(anyString(), anyString(), any(), anyString(), anyLong(), anyBoolean()))
                .thenReturn(Optional.empty());
        when(jobs.claimForRuntime(anyString(), anyString(), anyString(), any(), anyBoolean()))
                .thenReturn(Optional.empty());

        new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60).poll();

        // Precheck does not occupy a sync slot; START/RESUME/RESTART_FULL only claim jobs already
        // assigned to or leased by this worker so unowned jobs stay available for free workers.
        verify(jobs).claim(eq("SYNC_PRECHECK"), anyString(), eq(Duration.ofSeconds(30)), eq("worker-1"), eq(60L),
                eq(true));
        verify(jobs).claim(eq("SYNC_START"), anyString(), eq(Duration.ofSeconds(30)), eq("worker-1"), eq(60L),
                eq(false));
        verify(jobs).claimForRuntime(eq("SYNC_RESUME"), anyString(), eq("worker-1"),
                eq(Duration.ofSeconds(30)), eq(false));
        verify(jobs).claimForRuntime(eq("SYNC_RESTART_FULL"), anyString(), eq("worker-1"),
                eq(Duration.ofSeconds(30)), eq(false));
        // Stop/cancel/rate-limit remain claimable even without a free slot.
        verify(jobs).claimForRuntime(eq("SYNC_CANCEL"), anyString(), eq("worker-1"),
                eq(Duration.ofSeconds(30)), eq(true));
        verify(jobs).claimForRuntime(eq("SYNC_FINISH"), anyString(), eq("worker-1"),
                eq(Duration.ofSeconds(30)), eq(true));
        verify(jobs).claimForRuntime(eq("SYNC_RATE_LIMIT"), anyString(), eq("worker-1"),
                eq(Duration.ofSeconds(30)), eq(true));
    }

    @Test
    void defersJobWithoutBurningAttemptsOnCapacityOrLeaseBackpressure() {
        WorkerControlJobPort jobs = mock(WorkerControlJobPort.class);
        NativeSyncCoordinator coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-1");
        WorkerControlJob startJob = new WorkerControlJob(7L, "SYNC_START", 1L, "lease-start", "epoch");
        WorkerControlJob resumeJob = new WorkerControlJob(8L, "SYNC_RESUME", 2L, "lease-resume", null);
        WorkerControlJob restartJob = new WorkerControlJob(9L, "SYNC_RESTART_FULL", 3L, "lease-restart", "epoch");
        when(jobs.claim(eq("SYNC_START"), anyString(), any(), anyString(), anyLong(), anyBoolean()))
                .thenReturn(Optional.of(startJob));
        when(jobs.claimForRuntime(eq("SYNC_RESUME"), anyString(), anyString(), any(), anyBoolean()))
                .thenReturn(Optional.of(resumeJob));
        when(jobs.claimForRuntime(eq("SYNC_RESTART_FULL"), anyString(), anyString(), any(), anyBoolean()))
                .thenReturn(Optional.of(restartJob));
        doThrow(new SyncCapacityException()).when(coordinator).start(1L, "epoch");
        doThrow(SyncCapacityException.immediateHandover("handed over")).when(coordinator).resume(2L);
        doThrow(new SyncRuntimeLeasedException()).when(coordinator).restartFull(3L, "epoch");

        var worker = new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60, 5);
        worker.poll();
        worker.stop();

        verify(jobs).defer(eq(7L), eq("lease-start"), eq(Duration.ofSeconds(5)), contains("concurrency limit"));
        verify(coordinator).recordWaitEventThrottled(eq(1L), eq("WAITING_FOR_SLOT"), contains("concurrency limit"));
        // Immediate handover defers 1s and skips redundant WAITING_FOR_SLOT event.
        verify(jobs).defer(eq(8L), eq("lease-resume"), eq(Duration.ofSeconds(1)), contains("handed over"));
        verify(coordinator, never()).recordWaitEventThrottled(eq(2L), anyString(), anyString());
        verify(jobs).defer(eq(9L), eq("lease-restart"), eq(Duration.ofSeconds(5)), contains("already leased"));
        verify(coordinator).recordWaitEventThrottled(eq(3L), eq("WAITING_FOR_LEASE"), contains("already leased"));
        verify(jobs, never()).retryOrFail(anyLong(), anyString(), anyString());
        verify(jobs, never()).complete(anyLong(), anyString());
    }

    @Test
    void recordsExhaustedEventWhenBringUpJobReachesTerminalFailure() {
        WorkerControlJobPort jobs = mock(WorkerControlJobPort.class);
        NativeSyncCoordinator coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-1");
        WorkerControlJob startJob = new WorkerControlJob(7L, "SYNC_START", 1L, "lease-start", "epoch");
        WorkerControlJob pauseJob = new WorkerControlJob(8L, "SYNC_PAUSE", 2L, "lease-pause", null);
        when(jobs.claim(eq("SYNC_START"), anyString(), any(), anyString(), anyLong(), anyBoolean()))
                .thenReturn(Optional.of(startJob));
        when(jobs.claimForRuntime(eq("SYNC_PAUSE"), anyString(), anyString(), any(), anyBoolean()))
                .thenReturn(Optional.of(pauseJob));
        doThrow(new IllegalStateException("source unreachable")).when(coordinator).start(1L, "epoch");
        doThrow(new IllegalStateException("pause failed")).when(coordinator).pause(pauseJob);
        when(jobs.retryOrFail(eq(7L), eq("lease-start"), anyString())).thenReturn(true);
        when(jobs.retryOrFail(eq(8L), eq("lease-pause"), anyString())).thenReturn(true);

        var worker = new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60, 5);
        worker.poll();
        worker.stop();

        verify(coordinator).recordControlJobExhausted(eq(1L), eq("SYNC_START"), contains("source unreachable"));
        verify(coordinator, never()).recordControlJobExhausted(eq(2L), anyString(), anyString());
    }

    @Test
    void pollContinuesRemainingActionTypesWhenOneClaimThrows() {
        WorkerControlJobPort jobs = mock(WorkerControlJobPort.class);
        NativeSyncCoordinator coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-1");
        when(jobs.claim(eq("SYNC_PRECHECK"), anyString(), any(), anyString(), anyLong(), anyBoolean()))
                .thenThrow(new RuntimeException("transient db error"));
        WorkerControlJob cancelJob = new WorkerControlJob(11L, "SYNC_CANCEL", 4L, "lease-cancel", null);
        when(jobs.claimForRuntime(eq("SYNC_CANCEL"), anyString(), anyString(), any(), anyBoolean()))
                .thenReturn(Optional.of(cancelJob));

        new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60, 5).poll();

        verify(coordinator).cancel(4L);
        verify(jobs).complete(11L, "lease-cancel");
    }

    @Test
    void dispatchesRestartFullClaimedWithExpiredRuntimeTakeover() {
        WorkerControlJobPort jobs = mock(WorkerControlJobPort.class);
        NativeSyncCoordinator coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-1");
        WorkerControlJob job = new WorkerControlJob(7L, "SYNC_RESTART_FULL", 1L, "lease", "epoch");
        when(jobs.claimForRuntime(eq("SYNC_RESTART_FULL"), anyString(), anyString(), any(), eq(true)))
                .thenReturn(Optional.of(job));

        var worker = new SyncControlWorker(jobs, coordinator, identity("worker-1"), 60);
        worker.poll();
        worker.stop();

        verify(coordinator).restartFull(1L, "epoch");
        verify(jobs).complete(7L, "lease");
    }
}
