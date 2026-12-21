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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class NativeSyncRunnerManagerTest {

    @Test
    void managesRunnerLifecycleAndRuntimeLease() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyLong(), anyString(), anyLong())).thenReturn(true);
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        WorkerSyncTask task = task(1);

        manager.prepare(task, "worker-1", 30, false);
        manager.start(task.id());
        manager.pause(task.id());
        manager.resume(task, "worker-1", 30);
        manager.updateLimits(task);
        manager.renewLeases();
        manager.finish(task.id());

        assertEquals(1, runner.prepared.get());
        assertEquals(1, runner.started.get());
        assertEquals(1, runner.paused.get());
        assertEquals(1, runner.resumed.get());
        assertEquals(1, runner.limitUpdates.get());
        assertEquals(1, runner.finished.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync).claimRuntime(eq(1L), anyString(), eq("worker-1"), eq(30L));
        verify(sync, atLeast(5)).renewRuntime(eq(1L), eq("worker-1"), eq(30L), anyString(), eq(12L));
        verify(sync).releaseRuntime(1L, "worker-1", "FINISHED", null);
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

        manager.prepare(task(1), "worker", 30, false);
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> manager.prepare(task(2), "worker", 30, false));

        assertEquals("sync worker concurrency limit reached", error.getMessage());
        assertEquals(1, created.get());
        manager.cancel(1);
        manager.prepare(task(2), "worker", 30, false);
        assertEquals(2, created.get());
        manager.cancel(2);
    }

    @Test
    void stopsRunnerImmediatelyWhenLeaseRenewalFails() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyLong(), anyString(), anyLong())).thenReturn(false);
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);

        manager.prepare(task(1), "worker", 30, false);
        manager.renewLeases();

        assertEquals(1, runner.cancelled.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), any());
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
        manager.prepare(task(1), "worker", 30, false);
        manager.prepare(task(2), "worker", 30, false);
        when(sync.renewRuntime(eq(1L), anyString(), anyLong(), anyString(), anyLong()))
                .thenThrow(new IllegalStateException("connection reset while renewing"));
        when(sync.renewRuntime(eq(2L), anyString(), anyLong(), anyString(), anyLong())).thenReturn(true);

        manager.renewLeases();
        manager.renewLeases();

        // An unknown outcome is not a lost lease: the first runner keeps its own LeaseGuard
        // deadline and stays managed, the loop survives, and the healthy task renews every tick.
        assertEquals(2, manager.activeCount());
        assertEquals(0, failing.cancelled.get());
        assertFalse(failing.closed.get());
        verify(sync, times(2)).renewRuntime(eq(2L), anyString(), anyLong(), anyString(), anyLong());
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), any());
    }

    @Test
    void startFailsClosedWhenImmediateLeaseRenewalFails() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyLong(), anyString(), anyLong())).thenReturn(false);
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        manager.prepare(task(1), "worker", 30, false);

        IllegalStateException error = assertThrows(IllegalStateException.class, () -> manager.start(1));

        assertEquals("sync runtime lease was lost", error.getMessage());
        assertEquals(1, runner.cancelled.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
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

        assertThrows(IllegalStateException.class, () -> manager.prepare(task(1), "worker", 30, false));
        manager.prepare(task(2), "worker", 30, false);

        assertTrue(broken.closed.get());
        assertEquals(1, manager.activeCount());
        verify(sync, times(1)).claimRuntime(anyLong(), anyString(), anyString(), anyLong());
        // The claim never happened, so there is no runtime to release.
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), any());
        manager.cancel(2);
    }

    @Test
    void aTakeoverThatCrashedWhilePublishingItsFenceReleasesTheRuntimeAsFailed() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner crashed = new FakeRunner(null);
        crashed.leaseError = new IllegalStateException("cannot publish target Redis fence");
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> crashed, 1);

        // Nothing was recorded about how the runner ended: the runtime row says FAILED.
        assertThrows(IllegalStateException.class, () -> manager.prepareRecovery(task(1), "worker", 30));

        verify(sync).releaseRuntime(1L, "worker", "FAILED", "runner initialization failed");
        assertTrue(crashed.closed.get());
    }

    @Test
    void aTakeoverThatBlockedWhilePublishingItsFenceReleasesTheRuntimeAsBlocked() {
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

        verify(sync).releaseRuntime(1L, "worker", "BLOCKED", "runner initialization failed");
        assertTrue(blocked.closed.get());
        assertEquals(0, manager.activeCount());
    }

    @Test
    void aTakeoverThatLostItsFenceReleasesTheRuntimeAsLeaseLost() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner lost = new FakeRunner(null);
        lost.phaseAfterLease = "LEASE_LOST";
        lost.leaseError = new TargetCommandSession.FencingException("target fence belongs to a newer generation");
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> lost, 1);

        assertThrows(TargetCommandSession.FencingException.class,
                () -> manager.prepareRecovery(task(1), "worker", 30));

        verify(sync).releaseRuntime(1L, "worker", "LEASE_LOST", "runner initialization failed");
        assertTrue(lost.closed.get());
    }

    @Test
    void reportsARuntimeLeasedElsewhereAsSuchAndFreesTheSlot() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        when(sync.claimRuntime(anyLong(), anyString(), anyString(), anyLong())).thenReturn(false);
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);

        SyncRuntimeLeasedException error = assertThrows(SyncRuntimeLeasedException.class,
                () -> manager.prepare(task(1), "worker-1", 30, false));

        assertEquals("sync runtime is already leased", error.getMessage());
        // Nothing was claimed, so the lease of its real holder is left untouched.
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), any());
        verify(sync, never()).parkRuntime(anyLong(), anyString(), anyString(), any());
    }

    @Test
    void shutdownParksTheLeaseInsteadOfReleasingIt() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);
        manager.prepare(task(1), "worker-1", 30, false);

        manager.shutdown();

        assertEquals(1, runner.cancelled.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        // Parked, not released: the lease must survive shutdown so it can expire on its own
        // and let any worker's recovery scan re-adopt the task.
        verify(sync).parkRuntime(1L, "worker-1", "SHUTDOWN", null);
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), any());
    }

    @Test
    void recreatesRunnerInRecoveryModeAfterProcessRestart() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyLong(), anyString(), anyLong())).thenReturn(true);
        AtomicBoolean recovery = new AtomicBoolean();
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovering) -> {
            recovery.set(recovering);
            return runner;
        }, 1);

        manager.resume(task(1), "replacement-worker", 30);

        assertTrue(recovery.get());
        assertEquals(1, runner.prepared.get());
        assertEquals(1, runner.resumed.get());
        manager.cancel(1);
    }

    @Test
    void resumeRebuildsTornDownRunnerThroughRecoveryPath() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyLong(), anyString(), anyLong())).thenReturn(true);
        FakeRunner poisoned = new FakeRunner(null);
        FakeRunner rebuilt = new FakeRunner(null);
        AtomicInteger created = new AtomicInteger();
        List<Boolean> recoveryFlags = new CopyOnWriteArrayList<>();
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> {
            recoveryFlags.add(recovery);
            return created.getAndIncrement() == 0 ? poisoned : rebuilt;
        }, 1);

        manager.prepare(task(1), "worker-1", 30, false);
        // channelFailed(): the runner reports BLOCKED but stays managed so the resume finds it.
        poisoned.phase = "BLOCKED";

        manager.resume(task(1), "worker-1", 30);

        // The torn-down instance is closed without being resumed; the replacement is created in
        // recovery mode, re-claims the runtime lease, and is the only one resumed.
        assertTrue(poisoned.closed.get());
        assertEquals(0, poisoned.resumed.get());
        assertEquals(1, rebuilt.prepared.get());
        assertEquals(1, rebuilt.resumed.get());
        assertEquals(List.of(false, true), recoveryFlags);
        verify(sync, times(2)).claimRuntime(eq(1L), anyString(), eq("worker-1"), eq(30L));
        verify(sync).releaseRuntime(1L, "worker-1", "BLOCKED", "rebuilding torn-down runner for resume");
        assertEquals(1, manager.activeCount());
        manager.cancel(1);
    }

    @Test
    void discardTornDownReleasesOnlyRunnersThatCannotContinueInPlace() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        when(sync.renewRuntime(anyLong(), anyString(), anyLong(), anyString(), anyLong())).thenReturn(true);
        FakeRunner runner = new FakeRunner(null);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1);

        manager.prepare(task(1), "worker-1", 30, false);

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
        verify(sync).releaseRuntime(1L, "worker-1", "FAILED", "superseded by a new start");
        // ...so the start that supersedes it can prepare a fresh runner on the same instance.
        manager.prepare(task(1), "worker-1", 30, false);
        assertEquals(1, manager.activeCount());
        verify(sync, times(2)).claimRuntime(eq(1L), anyString(), eq("worker-1"), eq(30L));
        manager.cancel(1);
    }

    private static WorkerSyncTask task(long id) {
        Instant now = Instant.now();
        return new WorkerSyncTask(id, "SYNC-" + id, null, 11, 22, "ADHOC", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{}", "PRESERVE",
                50_000, 100 * 1024 * 1024L, 50L * 1024 * 1024 * 1024, 4, 100, 100,
                SyncControlAction.START.name(), true,
                "test fence", null, "epoch-1", null, null, 0, now, now, null);
    }

    private static void stubRuntimeClaim(WorkerSyncStatePort sync) {
        AtomicReference<String> runtimeId = new AtomicReference<>();
        AtomicReference<String> owner = new AtomicReference<>();
        when(sync.claimRuntime(anyLong(), anyString(), anyString(), anyLong())).thenAnswer(invocation -> {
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
        }).when(sync).parkRuntime(anyLong(), anyString(), anyString(), any());
        FakeRunner runner = new FakeRunner(trace);
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1, 10_000);
        manager.prepare(task(1), "worker-1", 30, false);

        manager.shutdown();

        assertEquals(1, runner.drained.get());
        assertTrue(runner.drainTimeouts.get(0).toMillis() <= 10_000);
        // Nothing is revoked, cancelled or closed until the drain had its chance: a batch cut
        // between its prepare and its confirm EXEC leaves a pending checkpoint on the target.
        assertEquals(List.of("drain", "revoke", "cancel", "revoke", "park", "close"), trace);
        assertEquals(1, runner.cancelled.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), any());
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
        manager.prepare(task(1), "worker-1", 30, false);
        manager.prepare(task(2), "worker-1", 30, false);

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
        manager.prepare(task(1), "worker-1", 30, false);

        manager.shutdown();

        assertTrue(runner.drainTimeouts.get(0).isZero());
        assertEquals(1, runner.cancelled.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync).parkRuntime(1L, "worker-1", "SHUTDOWN", null);
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), any());
    }

    @Test
    void shutdownStillParksWhenTheDrainThrows() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        stubRuntimeClaim(sync);
        FakeRunner runner = new FakeRunner(null);
        runner.drainError = new IllegalStateException("target connection lost");
        NativeSyncRunnerManager manager = new NativeSyncRunnerManager(sync, (task, recovery) -> runner, 1, 1_000);
        manager.prepare(task(1), "worker-1", 30, false);

        manager.shutdown();

        assertEquals(1, runner.drained.get());
        assertEquals(1, runner.cancelled.get());
        assertTrue(runner.closed.get());
        assertEquals(0, manager.activeCount());
        verify(sync).parkRuntime(1L, "worker-1", "SHUTDOWN", null);
        verify(sync, never()).releaseRuntime(anyLong(), anyString(), anyString(), any());
    }

    private static final class FakeRunner implements SyncTaskRunner {
        private final AtomicInteger prepared = new AtomicInteger();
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
            if (phaseAfterLease != null)
                phase = phaseAfterLease;
            if (leaseError != null)
                throw leaseError;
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
        public long spoolBytes() {
            return 12;
        }

        @Override
        public void close() {
            closed.set(true);
            if (trace != null)
                trace.add("close");
        }
    }
}
