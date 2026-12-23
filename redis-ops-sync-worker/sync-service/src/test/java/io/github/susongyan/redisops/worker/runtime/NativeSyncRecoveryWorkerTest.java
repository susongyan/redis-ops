package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.mockito.Mockito.*;

class NativeSyncRecoveryWorkerTest {
    @Test
    void usesConfiguredScanPageWithoutAnUnrelatedCap() {
        var sync = mock(WorkerSyncStatePort.class);
        var coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-a-process");
        new NativeSyncRecoveryWorker(sync, coordinator, 150).recoverExpiredRuntimes();
        verify(sync).findExpiredRecoverableTasks("worker-a-process", 150);
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new NativeSyncRecoveryWorker(sync, coordinator, 0));
    }

    @Test
    void submitsOnlyTheRecoveryPageAssignedToThisProcess() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        NativeSyncCoordinator coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-a-process");
        WorkerSyncTask first = task(1);
        WorkerSyncTask second = task(2);
        when(sync.findExpiredRecoverableTasks("worker-a-process", 10)).thenReturn(List.of(first, second));

        new NativeSyncRecoveryWorker(sync, coordinator).recoverExpiredRuntimes();

        verify(coordinator).recover(first);
        verify(coordinator).recover(second);
    }

    @Test
    void continuesWhenADispatchChangesAfterSelection() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        NativeSyncCoordinator coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-a-process");
        WorkerSyncTask first = task(1);
        WorkerSyncTask second = task(2);
        when(sync.findExpiredRecoverableTasks("worker-a-process", 10)).thenReturn(List.of(first, second));
        doThrow(new IllegalStateException("leased")).when(coordinator).recover(first);

        new NativeSyncRecoveryWorker(sync, coordinator).recoverExpiredRuntimes();

        verify(coordinator).recover(second);
    }

    @Test
    void skipsRecoveryScanWhenWorkerIsAtCapacity() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        NativeSyncCoordinator coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-a-process");
        when(coordinator.isAtCapacity()).thenReturn(true);

        new NativeSyncRecoveryWorker(sync, coordinator).recoverExpiredRuntimes();

        verify(sync, never()).findExpiredRecoverableTasks(any(), anyInt());
        verify(coordinator, never()).recover(any());
    }

    @Test
    void continuesScanningAfterUnexpectedRuntimeException() {
        WorkerSyncStatePort sync = mock(WorkerSyncStatePort.class);
        NativeSyncCoordinator coordinator = mock(NativeSyncCoordinator.class);
        when(coordinator.instanceId()).thenReturn("worker-a-process");
        WorkerSyncTask first = task(1);
        WorkerSyncTask second = task(2);
        when(sync.findExpiredRecoverableTasks("worker-a-process", 10)).thenReturn(List.of(first, second));
        doThrow(new RuntimeException("transient db hiccup")).when(coordinator).recover(first);

        new NativeSyncRecoveryWorker(sync, coordinator).recoverExpiredRuntimes();

        verify(coordinator).recover(second);
    }

    private static WorkerSyncTask task(long id) {
        Instant now = Instant.now();
        return new WorkerSyncTask(id, "SYNC-" + id, null, 1, 2, "ADHOC", "FULL_AND_INCREMENTAL",
                SyncContractStatus.INCR_SYNCING, "NATIVE_JAVA",
                0, 0, "[\"*\"]", "[]", "{}", "PRESERVE", 50_000, 100_000_000, 1024 * 1024,
                4, 100, 100, "SPOOL", null, true, "fenced", null, "epoch", 0L, null, 1, now, now, null);
    }
}
