package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.sync.contract.SyncControlAction;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class NativeSyncRunnerManagerTest {

    private static final WorkerControlJob RESUME_JOB = new WorkerControlJob(8, "SYNC_RESUME", 1, "resume", null);

    private static WorkerControlJob startJob(long taskId) {
        return new WorkerControlJob(7, "SYNC_START", taskId, "start", "epoch");
    }

    @Test
    void startingTakeoverRequiresRecoveryDispatchButCreatesAFreshRunner() {
        var sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        var runner = new FakeRunner(null);
        var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> {
            assertFalse(recovery);
            return runner;
        }, 1);

        String runtime = manager.prepareStartingRecovery(task(1), "worker", 30);

        verify(sync).claimRuntime(1L, runtime, "worker", 30L, null);
        manager.cancel(1);
    }

    @Test
    void preparingRecoveryExtendsOnlyItsDispatchUntilClaimAndDoesNotInterruptLiveRunners() {
        var sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyString(), anyLong(), anyString(), anyLong()))
                .thenReturn(true);
        var first = new FakeRunner(null);
        var second = mock(SyncTaskRunner.class);
        when(second.phase()).thenReturn("PREPARED");
        var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> task.id() == 1 ? first : second, 2);
        manager.prepare(task(1), "worker", 30, startJob(1));
        doThrow(new IllegalStateException("database unavailable")).doNothing()
                .when(sync).renewRecoveryDispatch(2L, "worker", 45L);
        doAnswer(call -> {
            manager.renewLeases();
            manager.renewLeases();
            verify(sync, times(2)).renewRuntime(1L, first.runtimeId, "worker", 30L, "PREPARED", 12L);
            verify(sync, never()).claimRuntime(eq(2L), anyString(), anyString(), anyLong(), any());
            return null;
        }).when(second).prepare();

        String runtime = manager.prepareRecovery(task(2), "worker", 45);
        manager.renewLeases();
        verify(sync, times(2)).renewRecoveryDispatch(2L, "worker", 45L);
        verify(sync).claimRuntime(2L, runtime, "worker", 45L, null);
        verify(sync).renewRuntime(2L, runtime, "worker", 45L, "PREPARED", 0L);
        manager.cancel(1);
        manager.cancel(2);
    }

    @Test
    void rejectedStartingTakeoverStopsRenewingAndOrdinaryControlsNeverRenewRecoveryDispatches() {
        var sync = mock(WorkerSyncStatePort.class);
        var runner = mock(SyncTaskRunner.class);
        var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        doAnswer(call -> {
            manager.renewLeases();
            return null;
        }).when(runner).prepare();

        assertThrows(SyncRuntimeLeasedException.class, () -> manager.prepareStartingRecovery(task(1), "worker", 40));
        manager.renewLeases();
        assertThrows(SyncRuntimeLeasedException.class, () -> manager.prepare(task(2), "worker", 40, startJob(2)));
        verify(sync).renewRecoveryDispatch(1L, "worker", 40L);
        verify(sync, never()).renewRecoveryDispatch(eq(2L), anyString(), anyLong());
        verify(sync).claimRuntime(eq(1L), anyString(), eq("worker"), eq(40L), isNull());
        assertEquals(0, manager.occupiedSlots());
    }

    @Test
    void leaseExtensionExcludesTimeSpentWaitingForTheDatabase() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        var databaseDelay = new AtomicReference<Duration>();
        when(sync.renewRuntime(anyLong(), anyString(), anyString(), anyLong(), anyString(), anyLong()))
                .thenAnswer(call -> {
                    long start = System.nanoTime();
                    Thread.sleep(5);
                    databaseDelay.set(Duration.ofNanos(System.nanoTime() - start));
                    return true;
                });
        var runner = new FakeRunner(null);
        var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        manager.prepare(task(1), "worker-1", 30, startJob(1));
        manager.renewLeases();
        assertTrue(runner.extension.isPositive());
        assertTrue(runner.extension.plus(databaseDelay.get()).compareTo(Duration.ofSeconds(30)) <= 0);
        manager.cancel(1);
    }

    @Test
    void managesRunnerLifecycleAndRuntimeLease() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyString(), anyLong(), anyString(), anyLong()))
                .thenReturn(true);
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        WorkerSyncTask task = task(1);

        String runtimeId = manager.prepare(task, "worker-1", 30, startJob(1));
        manager.start(task.id(), runtimeId);
        assertThrows(SyncRuntimeLeasedException.class, () -> manager.pause(task.id(), "superseded"));
        manager.pause(task.id(), runtimeId);
        manager.resume(task, "worker-1", 30, RESUME_JOB);
        manager.updateLimits(task);
        manager.renewLeases();
        manager.finish(task.id(), runtimeId);

        assertEquals(1, runner.prepared.get());
        assertEquals(1, runner.started.get());
        assertEquals(1, runner.paused.get());
        assertEquals(1, runner.resumed.get());
        assertEquals(1, runner.limitUpdates.get());
        assertEquals(1, runner.finished.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync).claimRuntime(eq(1L), anyString(), eq("worker-1"), eq(30L), any(WorkerControlJob.class));
        verify(sync, atLeast(5)).renewRuntime(eq(1L), eq(runner.runtimeId), eq("worker-1"), eq(30L), anyString(),
                eq(12L));
        verify(sync).releaseRuntime(1L, runner.runtimeId, "worker-1", "FINISHED", null);
    }

    @Test
    void finishRetainsBlockedOutcomeEvenWhenTheDrainWrappedIt() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        SyncTaskRunner runner = mock(SyncTaskRunner.class);
        var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        String runtimeId = manager.prepareRecovery(task(1), "worker", 30);
        when(runner.phase()).thenReturn("BLOCKED");
        doThrow(new IllegalStateException("channel stopped")).when(runner).finish();

        assertThrows(SyncBlockedException.class, () -> manager.finish(1, runtimeId));
        verify(sync).releaseRuntime(eq(1L), eq(runtimeId), eq("worker"), eq("BLOCKED"), anyString());
        assertEquals(0, manager.activeCount());
    }

    @Test
    void finishRejectsStaleRuntimeAndRechecksTheLeaseAfterDraining() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        SyncTaskRunner runner = mock(SyncTaskRunner.class);
        var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        String runtimeId = manager.prepareRecovery(task(1), "worker", 30);
        assertThrows(SyncRuntimeLeasedException.class, () -> manager.finish(1, "previous"));
        verify(runner, never()).finish();
        doNothing().doThrow(new LeaseGuard.LeaseLostException("expired")).when(runner).assertLeaseValid();
        assertThrows(SyncRuntimeLeasedException.class, () -> manager.finish(1, runtimeId));
        verify(runner).finish();
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
        assertEquals(0, manager.activeCount());
    }

    @Test
    void freshTargetPreparationRunsUnderARenewableClaimAndRecoverySkipsIt() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyString(), anyLong(), anyString(), anyLong()))
                .thenReturn(true);
        FakeRunner first = new FakeRunner(null);
        FakeRunner recovered = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync,
                (task, recovery) -> recovery ? recovered : first, 1);
        first.onFreshTarget = () -> {
            assertNotNull(first.runtimeId);
            assertEquals(1, manager.activeCount());
            assertDoesNotThrow(() -> {
                CompletableFuture.runAsync(manager::renewLeases).get(5, TimeUnit.SECONDS);
            });
            verify(sync).renewRuntime(1L, first.runtimeId, "worker", 30L, "PREPARED", 12L);
        };

        manager.prepare(task(1), "worker", 30, startJob(1));
        assertEquals(1, first.freshTargets.get());
        manager.cancel(1);
        manager.prepareRecovery(task(1), "worker", 30);
        assertEquals(0, recovered.freshTargets.get());
        manager.cancel(1);
    }

    @Test
    void pendingFlushSkipsOnlyOwnKeyCleanupAndStillNeedsTheCoordinatorToStart() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner first = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> first, 1);
        String runtimeId = manager.prepare(task(1, "FLUSH"), "worker", 30, startJob(1));
        assertEquals(runtimeId, first.runtimeId);
        assertEquals(0, first.freshTargets.get());
        assertEquals(0, first.started.get());
        manager.assertPreparedLease(1L, runtimeId);
        manager.cancel(1);
    }

    @Test
    void lossDuringFreshTargetPreparationDefersWithoutFailingTheTaskOrHoldingASlot() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner runner = new FakeRunner(null);
        runner.onFreshTarget = () -> {
            throw new LeaseGuard.LeaseLostException("lease expired during target scan");
        };
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);

        assertThrows(SyncRuntimeLeasedException.class, () -> manager.prepare(task(1), "worker", 30, startJob(1)));

        assertTrue(runner.closed.get());
        assertEquals(0, manager.occupiedSlots());
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
    }

    @Test
    void failedFreshTargetPreparationReleasesTheClaimAndTheSlot() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner runner = new FakeRunner(null);
        runner.onFreshTarget = () -> {
            throw new IllegalStateException("target scan failed");
        };
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);

        var failure = assertThrows(IllegalStateException.class,
                () -> manager.prepare(task(1), "worker", 30, startJob(1)));

        assertEquals("target scan failed", failure.getMessage());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.occupiedSlots());
        verify(sync).releaseRuntime(eq(1L), eq(runner.runtimeId), eq("worker"), eq("FAILED"), anyString());
    }

    @Test
    void enforcesWorkerConcurrencyLimit() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner first = new FakeRunner(null);
        FakeRunner second = new FakeRunner(null);
        AtomicInteger created = new AtomicInteger();
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync,
                (task, recovery) -> created.getAndIncrement() == 0 ? first : second, 1);

        manager.prepare(task(1), "worker", 30, startJob(1));
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> manager.prepare(task(2), "worker", 30, startJob(2)));

        assertEquals("sync worker concurrency limit reached", error.getMessage());
        assertEquals(1, created.get());
        manager.cancel(1);
        manager.prepare(task(2), "worker", 30, startJob(2));
        assertEquals(2, created.get());
        manager.cancel(2);
    }

    @Test
    void stopsRunnerImmediatelyWhenLeaseRenewalFails() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyString(), anyLong(), anyString(), anyLong()))
                .thenReturn(false);
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);

        manager.prepare(task(1), "worker", 30, startJob(1));
        manager.renewLeases();

        assertEquals(1, runner.cancelled.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
    }

    @Test
    void rejectsAReplacementRuntimeFromTheSameOwnerBeforeGrantingTheLease() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        when(sync.claimRuntime(eq(1L), anyString(), eq("worker"), eq(30L), isNull())).thenReturn(true);
        Instant now = Instant.now();
        when(sync.runtime(1L)).thenReturn(Optional.of(new WorkerSyncRuntime(1L, "replacement", "worker",
                now.plusSeconds(30), 2, "CLAIMED", now, 0, null, null, 0, null, null, now, now)));
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);

        assertThrows(SyncRuntimeLeasedException.class, () -> manager.prepareRecovery(task(1), "worker", 30));

        assertNull(runner.runtimeId);
        assertTrue(runner.closed.get());
        assertEquals(0, manager.occupiedSlots());
        var attemptedId = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(sync).claimRuntime(eq(1L), attemptedId.capture(), eq("worker"), eq(30L), isNull());
        assertNotEquals("replacement", attemptedId.getValue());
        verify(sync).parkRuntime(1L, attemptedId.getValue(), "worker", "FAILED", "runner initialization failed");
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
    }

    @Test
    void lateResetCannotUseOrAbortTheReplacementClaimOfTheSameWorker() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner old = new FakeRunner(null);
        FakeRunner next = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync,
                (task, recovery) -> recovery ? next : old, 1);
        String first = manager.prepare(task(1), "worker", 30, startJob(1));
        manager.assertPreparedLease(1, first);
        manager.cancel(1);
        String second = manager.prepareRecovery(task(1), "worker", 30);

        assertThrows(SyncRuntimeLeasedException.class, () -> manager.assertPreparedLease(1, first));
        assertThrows(SyncRuntimeLeasedException.class, () -> manager.start(1, first));
        assertThrows(SyncRuntimeLeasedException.class, () -> manager.resumePrepared(1, first));
        manager.abortPrepared(1, first, new IllegalStateException("stale command"));
        manager.abortRecovery(1, first, new IllegalStateException("old recovery"));

        assertEquals(second, manager.managedRuntimeId(1));
        manager.assertPreparedLease(1, second);
        assertFalse(next.closed.get());
        assertEquals(0, next.started.get());
        assertEquals(0, next.resumed.get());
        verify(sync, never()).parkRuntime(anyLong(), anyString(), anyString(), anyString(), any());
        verify(sync, never()).releaseRuntime(eq(1L), eq(second), anyString(), anyString(), any());
        manager.cancel(1);
    }

    @Test
    void unconfirmedPauseStopsTheCapturedRunnerBeforeSettlingTheJob() {
        var sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        var runner = mock(SyncTaskRunner.class);
        var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        String runtimeId = manager.prepare(task(1), "worker", 30, startJob(1));
        doThrow(new IllegalStateException("checkpoint timeout")).when(runner).pause();

        var failure = assertThrows(SyncBlockedException.class, () -> manager.pause(1, runtimeId));
        assertEquals("BLOCKED_PAUSE_UNCONFIRMED", failure.reason());
        var order = inOrder(runner, sync);
        order.verify(runner).revokeLease();
        order.verify(sync).releaseRuntime(eq(1L), eq(runtimeId), eq("worker"), eq("BLOCKED"), anyString());
        order.verify(runner).close();
        assertFalse(manager.isManaged(1));
    }

    @Test
    void losingTheRuntimeDuringPauseDefersSettlementWithoutReleasingTheSuccessorsLease() {
        var sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        var runner = mock(SyncTaskRunner.class);
        var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        String runtimeId = manager.prepare(task(1), "worker", 30, startJob(1));
        when(sync.renewRuntime(anyLong(), anyString(), anyString(), anyLong(), any(), anyLong())).thenReturn(false);

        assertThrows(SyncRuntimeLeasedException.class, () -> manager.pause(1, runtimeId));

        verify(runner).pause();
        verify(runner).close();
        assertFalse(manager.isManaged(1));
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
    }

    @Test
    void expiredLocalRunnerCannotResumeInPlaceBeforeTheNextHeartbeat() {
        var sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        var runner = mock(SyncTaskRunner.class);
        when(runner.resumableInPlace()).thenReturn(true);
        var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        manager.prepare(task(1), "worker", 30, startJob(1));
        doThrow(new LeaseGuard.LeaseLostException("expired")).when(runner).assertLeaseValid();

        assertThrows(SyncRuntimeLeasedException.class, () -> manager.resume(task(1), "worker", 30, RESUME_JOB));

        verify(runner, never()).resume();
        verify(runner).close();
        assertFalse(manager.isManaged(1));
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
    }

    @Test
    void locallyExpiredLeaseCannotAuthorizeAResetEvenWhenTheRuntimeIdMatches() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        SyncTaskRunner runner = mock(SyncTaskRunner.class);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        String runtimeId = manager.prepare(task(1), "worker", 30, startJob(1));
        doThrow(new LeaseGuard.LeaseLostException("expired")).when(runner).assertLeaseValid();

        assertThrows(SyncRuntimeLeasedException.class, () -> manager.assertPreparedLease(1, runtimeId));

        assertFalse(manager.isManaged(1));
        verify(runner).close();
        verify(runner, never()).start();
    }

    @Test
    void lateLeaseLossOnlyReleasesTheOriginalClaimAfterSameWorkerReplacement() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner old = new FakeRunner(null);
        FakeRunner replacement = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync,
                (task, recovery) -> recovery ? replacement : old, 1);
        manager.prepare(task(1), "worker", 30, startJob(1));
        // Simulate the old renewal returning after the control loop has already rebuilt this task.
        when(sync.renewRuntime(eq(1L), eq(old.runtimeId), eq("worker"), eq(30L), anyString(), anyLong()))
                .thenAnswer(call -> {
                    manager.cancel(1);
                    manager.prepareRecovery(task(1), "worker", 30);
                    throw new LeaseGuard.LeaseLostException("revoked");
                });

        manager.renewLeases();

        assertNotEquals(old.runtimeId, replacement.runtimeId);
        assertTrue(manager.isManaged(1));
        assertFalse(replacement.closed.get());
        verify(sync).parkRuntime(eq(1L), eq(old.runtimeId), eq("worker"), eq("LEASE_LOST"), anyString());
        verify(sync, never()).releaseRuntime(eq(1L), eq(replacement.runtimeId), anyString(), anyString(), any());
        manager.shutdown();
        verify(sync).parkRuntime(1L, replacement.runtimeId, "worker", "SHUTDOWN", null);
    }

    @Test
    void keepsRenewingWhenRenewalOutcomeIsUnknown() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner failing = new FakeRunner(null);
        FakeRunner healthy = new FakeRunner(null);
        AtomicInteger created = new AtomicInteger();
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync,
                (task, recovery) -> created.getAndIncrement() == 0 ? failing : healthy, 2);
        manager.prepare(task(1), "worker", 30, startJob(1));
        manager.prepare(task(2), "worker", 30, startJob(2));
        when(sync.renewRuntime(eq(1L), anyString(), anyString(), anyLong(), anyString(), anyLong()))
                .thenThrow(new IllegalStateException("connection reset while renewing"));
        when(sync.renewRuntime(eq(2L), anyString(), anyString(), anyLong(), anyString(), anyLong())).thenReturn(true);

        manager.renewLeases();
        manager.renewLeases();

        // An unknown outcome is not a lost lease: the first runner keeps its own LeaseGuard
        // deadline and stays managed, the loop survives, and the healthy task renews every tick.
        assertEquals(2, manager.activeCount());
        assertEquals(0, failing.cancelled.get());
        assertFalse(failing.closed.get());
        verify(sync, times(2)).renewRuntime(eq(2L), anyString(), anyString(), anyLong(), anyString(), anyLong());
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
    }

    @Test
    void startFailsClosedWhenImmediateLeaseRenewalFails() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyString(), anyLong(), anyString(), anyLong()))
                .thenReturn(false);
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        manager.prepare(task(1), "worker", 30, startJob(1));

        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> manager.start(1, runner.runtimeId));

        assertEquals("sync runtime lease was lost", error.getMessage());
        assertEquals(1, runner.cancelled.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
    }

    @Test
    void concurrentPreparationsReserveDistinctSlotsBeforeOpeningTheSpool() throws Exception {
        var sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        var preparing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var first = new FakeRunner(null);
        var second = new FakeRunner(null);
        var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> {
            if (task.id() != 1)
                return second;
            preparing.countDown();
            awaitRelease(release);
            return first;
        }, 2);
        var slow = CompletableFuture.supplyAsync(() -> manager.prepare(task(1), "worker", 30, startJob(1)));
        try {
            assertTrue(preparing.await(3, TimeUnit.SECONDS));
            assertEquals(1, manager.occupiedSlots());
            assertThrows(SyncRuntimeLeasedException.class, () -> manager.prepareRecovery(task(1), "worker", 30));
            assertThrows(SyncRuntimeLeasedException.class,
                    () -> manager.prepareForResume(task(1), "worker", 30, RESUME_JOB));
            assertThrows(SyncRuntimeLeasedException.class, () -> manager.prepare(task(1), "worker", 30, startJob(1)));
            var other = CompletableFuture.supplyAsync(() -> manager.prepareRecovery(task(2), "worker", 30));
            assertNotNull(other.get(3, TimeUnit.SECONDS));
            assertTrue(manager.atCapacity());
            assertThrows(SyncCapacityException.class, () -> manager.prepare(task(3), "worker", 30, startJob(3)));
            verify(sync, never()).claimRuntime(eq(1L), anyString(), anyString(), anyLong(), any());
        } finally {
            release.countDown();
        }
        assertNotNull(slow.get(3, TimeUnit.SECONDS));
        assertEquals(2, manager.occupiedSlots());
        verify(sync).claimRuntime(eq(1L), anyString(), anyString(), anyLong(), any());
        manager.cancel(1);
        manager.cancel(2);
        assertEquals(0, manager.occupiedSlots());
    }

    @Test
    void slowReservedKeyCleanupLeavesAnotherSlotAvailableForAFreshStart() throws Exception {
        var sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        var scanning = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var first = new FakeRunner(null);
        first.onFreshTarget = () -> {
            scanning.countDown();
            awaitRelease(release);
        };
        var second = new FakeRunner(null);
        var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> task.id() == 1 ? first : second, 2);
        var slow = CompletableFuture.supplyAsync(() -> manager.prepare(task(1), "worker", 30, startJob(1)));
        try {
            assertTrue(scanning.await(3, TimeUnit.SECONDS));
            assertTrue(manager.isManaged(1));
            assertThrows(SyncRuntimeLeasedException.class, () -> manager.prepareRecovery(task(1), "worker", 30));
            var other = CompletableFuture.supplyAsync(() -> manager.prepare(task(2), "worker", 30, startJob(2)));
            assertNotNull(other.get(3, TimeUnit.SECONDS));
            assertEquals(1, second.freshTargets.get());
            assertTrue(manager.atCapacity());
        } finally {
            release.countDown();
        }
        assertNotNull(slow.get(3, TimeUnit.SECONDS));
        manager.cancel(1);
        manager.cancel(2);
    }

    private static void awaitRelease(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    @Test
    void releasesCapacityWhenRunnerPreparationFails() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner broken = new FakeRunner(null);
        broken.prepareError = new IllegalStateException("cannot connect source");
        FakeRunner healthy = new FakeRunner(null);
        AtomicInteger created = new AtomicInteger();
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync,
                (task, recovery) -> created.getAndIncrement() == 0 ? broken : healthy, 1);

        assertThrows(IllegalStateException.class, () -> manager.prepare(task(1), "worker", 30, startJob(1)));
        manager.prepare(task(2), "worker", 30, startJob(2));

        assertTrue(broken.closed.get());
        assertEquals(1, manager.activeCount());
        verify(sync, times(1)).claimRuntime(anyLong(), anyString(), anyString(), anyLong(), any());
        // The claim never happened, so there is no runtime to release.
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
        manager.cancel(2);
    }

    @Test
    void aTakeoverThatCrashedWhilePublishingItsFenceParksTheRuntimeAsFailed() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner crashed = new FakeRunner(null);
        crashed.leaseError = new IllegalStateException("cannot publish target Redis fence");
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> crashed, 1);

        // Nothing was recorded about how the runner ended: the runtime row says FAILED.
        assertThrows(IllegalStateException.class, () -> manager.prepareRecovery(task(1), "worker", 30));

        verify(sync).parkRuntime(1L, crashed.runtimeId, "worker", "FAILED", "runner initialization failed");
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
        assertTrue(crashed.closed.get());
        assertEquals(0, manager.occupiedSlots());
    }

    @Test
    void aTakeoverThatBlockedWhilePublishingItsFenceKeepsTheBlockedOutcome() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner blocked = new FakeRunner(null);
        blocked.phaseAfterLease = "BLOCKED";
        blocked.leaseError = new SyncBlockedException("BLOCKED_RESERVED_NAMESPACE",
                "target checkpoint cannot be decoded");
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> blocked, 1);

        // The runner recorded the outcome on the task (BLOCKED, reason kept); the runtime row must
        // not contradict it with FAILED, which reads as a crash to whoever inspects the takeover.
        assertThrows(SyncBlockedException.class, () -> manager.prepareRecovery(task(1), "worker", 30));

        verify(sync).parkRuntime(1L, blocked.runtimeId, "worker", "BLOCKED", "runner initialization failed");
        assertTrue(blocked.closed.get());
        assertEquals(0, manager.activeCount());
    }

    @Test
    void aTakeoverThatLostItsFenceParksTheRuntimeAsLeaseLost() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner lost = new FakeRunner(null);
        lost.phaseAfterLease = "LEASE_LOST";
        lost.leaseError = new TargetCommandSession.FencingException("target fence belongs to a newer generation");
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> lost, 1);

        assertThrows(TargetCommandSession.FencingException.class,
                () -> manager.prepareRecovery(task(1), "worker", 30));

        verify(sync).parkRuntime(1L, lost.runtimeId, "worker", "LEASE_LOST", "runner initialization failed");
        assertTrue(lost.closed.get());
    }

    @Test
    void abortingAnInstalledTakeoverParksOnlyThatClaimAndFreesTheSlotForAnotherScan() {
        var sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        var first = new FakeRunner(null);
        var second = new FakeRunner(null);
        var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> first.closed.get() ? second : first, 1);
        String claim = manager.prepareRecovery(task(1), "worker", 30);
        var error = new IllegalStateException("could not publish recovery");
        manager.abortRecovery(1, claim, error);
        manager.renewLeases();
        verify(sync).parkRuntime(eq(1L), eq(claim), eq("worker"), eq("FAILED"), contains("publish recovery"));
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
        verify(sync, never()).renewRuntime(anyLong(), anyString(), anyString(), anyLong(), anyString(), anyLong());
        assertTrue(first.closed.get());
        assertEquals(0, manager.occupiedSlots());

        // A later scan gets a new claim. Explicit cancellation of that runner still releases it.
        String replacement = manager.prepareRecovery(task(1), "successor", 30);
        manager.abortRecovery(1, claim, error);
        assertFalse(second.closed.get());
        manager.cancel(1);
        verify(sync).releaseRuntime(1L, replacement, "successor", "CANCELLED", null);
    }

    @Test
    void automaticResumeFailureParksTheRuntimeButAnExplicitResumeStillReleasesIt() {
        for (boolean automatic : List.of(true, false)) {
            var sync = mock(WorkerSyncStatePort.class);
            stubRuntimeClaim(sync);
            var runner = mock(SyncTaskRunner.class);
            when(runner.phase()).thenReturn("RECOVERING");
            doThrow(new IllegalStateException("resume failed")).when(runner).resume();
            var manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
            if (automatic) {
                String claim = manager.prepareRecovery(task(1), "worker", 30);
                assertThrows(IllegalStateException.class, () -> manager.resumePrepared(1, claim));
                verify(sync).parkRuntime(eq(1L), eq(claim), eq("worker"), eq("FAILED"), contains("resume failed"));
                verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
            } else {
                assertThrows(IllegalStateException.class, () -> manager.resume(task(1), "worker", 30, RESUME_JOB));
                verify(sync).releaseRuntime(eq(1L), anyString(), eq("worker"), eq("FAILED"), contains("resume failed"));
                verify(sync, never()).parkRuntime(anyLong(), anyString(), anyString(), anyString(), any());
            }
            verify(runner).revokeLease();
            verify(runner).close();
            assertEquals(0, manager.activeCount());
        }
    }

    @Test
    void reportsARuntimeLeasedElsewhereAsSuchAndFreesTheSlot() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        when(sync.claimRuntime(anyLong(), anyString(), anyString(), anyLong(), any())).thenReturn(false);
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);

        SyncRuntimeLeasedException error = assertThrows(SyncRuntimeLeasedException.class,
                () -> manager.prepare(task(1), "worker-1", 30, startJob(1)));

        assertEquals("sync runtime is already leased", error.getMessage());
        assertEquals(0, runner.freshTargets.get());
        // Nothing was claimed, so the lease of its real holder is left untouched.
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
        verify(sync, never()).parkRuntime(anyLong(), anyString(), anyString(), anyString(), any());
    }

    @Test
    void shutdownParksTheLeaseInsteadOfReleasingIt() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        manager.prepare(task(1), "worker-1", 30, startJob(1));

        manager.shutdown();

        assertEquals(1, runner.cancelled.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        // Parked, not released: the lease must survive shutdown so it can expire on its own
        // and let any worker's recovery scan re-adopt the task.
        verify(sync).parkRuntime(1L, runner.runtimeId, "worker-1", "SHUTDOWN", null);
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
    }

    @Test
    void recreatesRunnerInRecoveryModeAfterProcessRestart() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyString(), anyLong(), anyString(), anyLong()))
                .thenReturn(true);
        AtomicBoolean recovery = new AtomicBoolean();
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovering) -> {
            recovery.set(recovering);
            return runner;
        }, 1);

        manager.resume(task(1), "replacement-worker", 30, RESUME_JOB);

        assertTrue(recovery.get());
        assertEquals(1, runner.prepared.get());
        assertEquals(1, runner.resumed.get());
        manager.cancel(1);
    }

    @Test
    void resumeRebuildsTornDownRunnerThroughRecoveryPath() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyString(), anyLong(), anyString(), anyLong()))
                .thenReturn(true);
        FakeRunner poisoned = new FakeRunner(null);
        FakeRunner rebuilt = new FakeRunner(null);
        AtomicInteger created = new AtomicInteger();
        List<Boolean> recoveryFlags = new CopyOnWriteArrayList<>();
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> {
            recoveryFlags.add(recovery);
            return created.getAndIncrement() == 0 ? poisoned : rebuilt;
        }, 1);

        manager.prepare(task(1), "worker-1", 30, startJob(1));
        // channelFailed(): the runner reports BLOCKED but stays managed so the resume finds it.
        poisoned.phase = "BLOCKED";

        manager.resume(task(1), "worker-1", 30, RESUME_JOB);

        // The torn-down instance is closed without being resumed; the replacement is created in
        // recovery mode, re-claims the runtime lease, and is the only one resumed.
        assertTrue(poisoned.closed.get());
        assertEquals(0, poisoned.resumed.get());
        assertEquals(1, rebuilt.prepared.get());
        assertEquals(1, rebuilt.resumed.get());
        assertEquals(List.of(false, true), recoveryFlags);
        verify(sync, times(2)).claimRuntime(eq(1L), anyString(), eq("worker-1"), eq(30L), any(WorkerControlJob.class));
        verify(sync).releaseRuntime(1L, poisoned.runtimeId, "worker-1", "BLOCKED",
                "rebuilding torn-down runner for resume");
        assertEquals(1, manager.activeCount());
        manager.cancel(1);
    }

    @Test
    void discardTornDownReleasesOnlyRunnersThatCannotContinueInPlace() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyString(), anyLong(), anyString(), anyLong()))
                .thenReturn(true);
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);

        manager.prepare(task(1), "worker-1", 30, startJob(1));

        assertTrue(manager.resumableInPlace(1));
        assertFalse(manager.resumableInPlace(2));
        // A working runner is left alone: the task is still being synchronized.
        manager.discardTornDown(1, "superseded by a new start");
        assertEquals(1, manager.activeCount());
        assertFalse(runner.closed.get());

        // channelFailed(): the runner reports FAILED but stays managed so the resume finds it.
        runner.phase = "FAILED";
        assertFalse(manager.resumableInPlace(1));
        manager.discardTornDown(1, "superseded by a new start");

        // The stale entry is closed and its lease and slot go back to the pool...
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync).releaseRuntime(1L, runner.runtimeId, "worker-1", "FAILED", "superseded by a new start");
        // ...so the start that supersedes it can prepare a fresh runner on the same instance.
        manager.prepare(task(1), "worker-1", 30, startJob(1));
        assertEquals(1, manager.activeCount());
        verify(sync, times(2)).claimRuntime(eq(1L), anyString(), eq("worker-1"), eq(30L), any(WorkerControlJob.class));
        manager.cancel(1);
    }

    private static WorkerSyncTask task(long id) {
        return task(id, "PRESERVE");
    }

    private static WorkerSyncTask task(long id, String resetMode) {
        Instant now = Instant.now();
        return new WorkerSyncTask(id, "SYNC-" + id, null, 11, 22, "ADHOC", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{}", resetMode,
                50_000, 100 * 1024 * 1024L, 50L * 1024 * 1024 * 1024, 4, 100, 100, "SPOOL",
                SyncControlAction.START.name(), true,
                "test fence", null, "epoch-1", null, null, 0, now, now, null);
    }

    private static void stubRuntimeClaim(WorkerSyncStatePort sync) {
        AtomicReference<String> runtimeId = new AtomicReference<>();
        AtomicReference<String> owner = new AtomicReference<>();
        when(sync.claimRuntime(anyLong(), anyString(), anyString(), anyLong(), any())).thenAnswer(invocation -> {
            runtimeId.set(invocation.getArgument(1));
            owner.set(invocation.getArgument(2));
            return true;
        });
        when(sync.runtime(anyLong())).thenAnswer(invocation -> {
            long taskId = invocation.getArgument(0);
            Instant now = Instant.now();
            return Optional.of(new WorkerSyncRuntime(
                    taskId,
                    runtimeId.get(),
                    owner.get(),
                    now.plusSeconds(30),
                    1,
                    "PREPARING",
                    now,
                    0,
                    null,
                    null,
                    0,
                    null,
                    null,
                    now,
                    now));
        });
    }

    @Test
    void shutdownDrainsInFlightAppliesBeforeRevokingTheLease() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        List<String> trace = new CopyOnWriteArrayList<>();
        doAnswer(invocation -> {
            trace.add("park");
            return null;
        }).when(sync).parkRuntime(anyLong(), anyString(), anyString(), anyString(), any());
        FakeRunner runner = new FakeRunner(trace);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1, 10_000);
        manager.prepare(task(1), "worker-1", 30, startJob(1));

        manager.shutdown();

        assertEquals(1, runner.drained.get());
        assertTrue(runner.drainTimeouts.get(0).toMillis() <= 10_000);
        // Nothing is revoked, cancelled or closed until the drain had its chance: a batch cut
        // between its prepare and its confirm EXEC leaves a pending checkpoint on the target.
        assertEquals(List.of("drain", "revoke", "cancel", "revoke", "park", "close"), trace);
        assertEquals(1, runner.cancelled.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
    }

    @Test
    void shutdownDrainBudgetIsSharedAcrossRunners() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner first = new FakeRunner(null);
        first.drainMillis = 200;
        FakeRunner second = new FakeRunner(null);
        AtomicInteger created = new AtomicInteger();
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync,
                (task, recovery) -> created.getAndIncrement() == 0 ? first : second, 2, 300);
        manager.prepare(task(1), "worker-1", 30, startJob(1));
        manager.prepare(task(2), "worker-1", 30, startJob(2));

        manager.shutdown();

        // One budget for the whole shutdown: whichever runner drains second only gets what the
        // first left (300 ms budget - 200 ms slept = about 100 ms).
        long firstBudget = first.drainTimeouts.get(0).toNanos();
        long secondBudget = second.drainTimeouts.get(0).toNanos();
        long budget = TimeUnit.MILLISECONDS.toNanos(300);
        assertTrue(Math.min(firstBudget, secondBudget) < budget,
                "drain budgets " + firstBudget + "ns/" + secondBudget + "ns");
        assertTrue(Math.max(firstBudget, secondBudget) <= budget);
        assertTrue(Math.min(firstBudget, secondBudget) >= 0);
        assertEquals(0, manager.activeCount());
    }

    @Test
    void shutdownStillParksWhenTheDrainBudgetRunsOut() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner runner = new FakeRunner(null);
        runner.drainResult = false;
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1, 0);
        manager.prepare(task(1), "worker-1", 30, startJob(1));

        manager.shutdown();

        assertTrue(runner.drainTimeouts.get(0).isZero());
        assertEquals(1, runner.cancelled.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync).parkRuntime(1L, runner.runtimeId, "worker-1", "SHUTDOWN", null);
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
    }

    @Test
    void shutdownStillParksWhenTheDrainThrows() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner runner = new FakeRunner(null);
        runner.drainError = new IllegalStateException("target connection lost");
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1, 1_000);
        manager.prepare(task(1), "worker-1", 30, startJob(1));

        manager.shutdown();

        assertEquals(1, runner.drained.get());
        assertEquals(1, runner.cancelled.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync).parkRuntime(1L, runner.runtimeId, "worker-1", "SHUTDOWN", null);
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), anyString(), any());
    }

    @Test
    void tornDownZombieReleasesSlotOnlyAfterChannelsCloseWhileKeepingLease() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyString(), anyLong(), anyString(), anyLong()))
                .thenReturn(true);
        FakeRunner first = new FakeRunner(null);
        FakeRunner second = new FakeRunner(null);
        AtomicInteger created = new AtomicInteger();
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync,
                (task, recovery) -> created.getAndIncrement() == 0 ? first : second, 1);

        manager.prepare(task(1), "worker-1", 30, startJob(1));
        // S3: phase flipped to BLOCKED while channels are still closing — must keep occupying slot.
        first.phase = "BLOCKED";
        first.occupiesSlotOverride = Boolean.TRUE;
        assertFalse(manager.resumableInPlace(1));
        assertTrue(manager.occupiesSlot(1));
        assertTrue(manager.atCapacity());
        assertThrows(SyncCapacityException.class, () -> manager.prepare(task(2), "worker-1", 30, startJob(2)));

        // Channels finished closing: slot is freed, yet zombie stays managed and keeps renewing lease.
        first.occupiesSlotOverride = Boolean.FALSE;
        assertFalse(manager.occupiesSlot(1));
        assertEquals(0, manager.occupiedSlots());
        assertEquals(1, manager.activeCount());
        assertFalse(manager.atCapacity());

        manager.prepare(task(2), "worker-1", 30, startJob(2));
        assertEquals(2, manager.activeCount());
        assertEquals(1, manager.occupiedSlots());
        assertTrue(manager.atCapacity());

        manager.renewLeases();
        verify(sync).renewRuntime(eq(1L), eq(first.runtimeId), eq("worker-1"), eq(30L), eq("BLOCKED"), eq(12L));
        verify(sync).renewRuntime(eq(2L), eq(second.runtimeId), eq("worker-1"), eq(30L), eq("PREPARED"), eq(12L));
        manager.cancel(1);
        manager.cancel(2);
    }

    @Test
    void prepareForResumeReusesPausedRunnerAtCapacityAndKeepsZombieLeaseWhenFull() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyString(), anyLong(), anyString(), anyLong()))
                .thenReturn(true);
        FakeRunner first = new FakeRunner(null);
        FakeRunner second = new FakeRunner(null);
        FakeRunner rebuilt = new FakeRunner(null);
        AtomicInteger created = new AtomicInteger();
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> switch (created
                .getAndIncrement()) {
            case 0 -> first;
            case 1 -> second;
            default -> rebuilt;
        }, 1);

        // Live PAUSED runner already occupies the single slot -> prepareForResume succeeds at capacity.
        String runtimeId = manager.prepare(task(1), "worker-1", 30, startJob(1));
        manager.pause(1, runtimeId);
        assertTrue(manager.atCapacity());
        manager.prepareForResume(task(1), "worker-1", 30, RESUME_JOB);
        assertEquals(1, created.get());

        // Task 1 enters BLOCKED (frees slot) and task 2 takes the single slot.
        first.phase = "BLOCKED";
        manager.prepare(task(2), "worker-1", 30, startJob(2));
        assertTrue(manager.atCapacity());

        // S1: prepareForResume on task 1 while full must throw SyncCapacityException WITHOUT
        // discarding task 1's zombie entry or releasing its runtime lease (preserving spool affinity).
        assertThrows(SyncCapacityException.class, () -> manager.prepareForResume(task(1), "worker-1", 30, RESUME_JOB));
        assertTrue(manager.isManaged(1));
        assertFalse(first.closed.get());
        verify(sync, never()).releaseRuntime(eq(1L), anyString(), anyString(), anyString(), any());

        // Once task 2 finishes and frees the slot, task 1 rebuilds cleanly in recovery mode.
        manager.cancel(2);
        manager.prepareForResume(task(1), "worker-1", 30, RESUME_JOB);
        assertTrue(first.closed.get());
        assertEquals(1, rebuilt.prepared.get());
        verify(sync).releaseRuntime(1L, first.runtimeId, "worker-1", "BLOCKED",
                "rebuilding torn-down runner for resume");
        manager.cancel(1);
    }

    @Test
    void removeHoldsSlotUntilRunnerCloseCompletes() throws Exception {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        CountDownLatch enteredClose = new CountDownLatch(1);
        CountDownLatch allowCloseToFinish = new CountDownLatch(1);
        FakeRunner first = new FakeRunner(null);
        first.onClose = () -> {
            enteredClose.countDown();
            try {
                allowCloseToFinish.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        };
        FakeRunner second = new FakeRunner(null);
        AtomicInteger created = new AtomicInteger();
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync,
                (task, recovery) -> created.getAndIncrement() == 0 ? first : second, 1);

        manager.prepare(task(1), "worker-1", 30, startJob(1));
        Thread cancelling = new Thread(() -> manager.cancel(1), "cancel-1");
        cancelling.start();
        assertTrue(enteredClose.await(5, TimeUnit.SECONDS));

        // While close() is still running, the slot must not be handed out to task 2.
        assertEquals(0, manager.activeCount());
        assertEquals(1, manager.occupiedSlots());
        assertTrue(manager.atCapacity());
        assertThrows(SyncCapacityException.class, () -> manager.prepare(task(2), "worker-1", 30, startJob(2)));

        allowCloseToFinish.countDown();
        cancelling.join(5_000);
        assertEquals(0, manager.occupiedSlots());
        assertFalse(manager.atCapacity());
        manager.prepare(task(2), "worker-1", 30, startJob(2));
        assertEquals(1, manager.occupiedSlots());
        manager.cancel(2);
    }

    private static final class FakeRunner implements SyncTaskRunner {
        private final AtomicInteger prepared = new AtomicInteger();
        private final AtomicInteger freshTargets = new AtomicInteger();
        private final AtomicInteger started = new AtomicInteger();
        private final AtomicInteger paused = new AtomicInteger();
        private final AtomicInteger resumed = new AtomicInteger();
        private final AtomicInteger finished = new AtomicInteger();
        private final AtomicInteger cancelled = new AtomicInteger();
        private final AtomicInteger limitUpdates = new AtomicInteger();
        private final AtomicInteger drained = new AtomicInteger();
        private final List<Duration> drainTimeouts = new CopyOnWriteArrayList<>();
        private final AtomicBoolean closed = new AtomicBoolean();
        private final List<String> trace;
        private RuntimeException prepareError;
        private volatile boolean drainResult = true;
        private volatile RuntimeException drainError;
        private volatile long drainMillis;
        private String phase = "PREPARED";
        private volatile Boolean occupiesSlotOverride;
        private volatile Runnable onClose;
        private Runnable onFreshTarget;
        private Duration extension;
        private String runtimeId;
        private String phaseAfterLease;
        private RuntimeException leaseError;

        private FakeRunner(List<String> trace) {
            this.trace = trace;
        }

        @Override
        public void prepare() {
            prepared.incrementAndGet();
            if (prepareError != null)
                throw prepareError;
        }

        @Override
        public void leaseAcquired(WorkerSyncRuntime runtime) {
            runtimeId = runtime.runtimeId();
            if (phaseAfterLease != null)
                phase = phaseAfterLease;
            if (leaseError != null)
                throw leaseError;
        }

        @Override
        public void leaseRenewed(Duration remaining) {
            extension = remaining;
        }

        @Override
        public void prepareFreshTarget() {
            freshTargets.incrementAndGet();
            if (onFreshTarget != null)
                onFreshTarget.run();
        }

        @Override
        public void start() {
            started.incrementAndGet();
            phase = "FULL_RECEIVING";
        }

        @Override
        public void pause() {
            paused.incrementAndGet();
            phase = "PAUSED";
        }

        @Override
        public void resume() {
            resumed.incrementAndGet();
            phase = "INCREMENTAL";
        }

        @Override
        public void finish() {
            finished.incrementAndGet();
            phase = "FINISHED";
        }

        @Override
        public void cancel() {
            cancelled.incrementAndGet();
            phase = "CANCELLED";
            if (trace != null)
                trace.add("cancel");
        }

        @Override
        public boolean drain(Duration timeout) {
            drained.incrementAndGet();
            drainTimeouts.add(timeout);
            if (trace != null)
                trace.add("drain");
            if (drainError != null)
                throw drainError;
            if (drainMillis > 0) {
                try {
                    Thread.sleep(drainMillis);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            return drainResult;
        }

        @Override
        public void revokeLease() {
            if (trace != null)
                trace.add("revoke");
        }

        @Override
        public void updateLimits(WorkerSyncTask task) {
            limitUpdates.incrementAndGet();
        }

        @Override
        public String phase() {
            return phase;
        }

        @Override
        public boolean resumableInPlace() {
            return !"BLOCKED".equals(phase) && !"FAILED".equals(phase);
        }

        @Override
        public boolean occupiesSlot() {
            return occupiesSlotOverride != null ? occupiesSlotOverride : resumableInPlace();
        }

        @Override
        public long spoolBytes() {
            return 12;
        }

        @Override
        public void close() {
            if (onClose != null)
                onClose.run();
            closed.set(true);
            if (trace != null)
                trace.add("close");
        }
    }
}
