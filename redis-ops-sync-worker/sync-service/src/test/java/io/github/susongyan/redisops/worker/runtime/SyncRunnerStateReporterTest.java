package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class SyncRunnerStateReporterTest {

    @Test
    void aFailureTransitionAloneKeepsTheKeys() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.INCR_SYNCING, 0));
        when(service.canTransitionTo(1, SyncContractStatus.FAILED)).thenReturn(true);
        SyncRunnerStateReporter reporter = new SyncRunnerStateReporter(service, janitor);

        reporter.transition(1, SyncContractStatus.FAILED, null, null, "SET heartbeat failed",
                "replication channel failed");

        verify(service).engineTransition(eq(1L), eq(0L), eq(SyncContractStatus.FAILED), isNull(), isNull(),
                eq("SET heartbeat failed"), eq("replication channel failed"), eq("sync:runner"));
        // The transition is not the purge: the runner asks for that once its channels are closed.
        verifyNoInteractions(janitor);
    }

    @Test
    void aBlockedTransitionNeverPurges() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.INCR_SYNCING, 0));
        when(service.canTransitionTo(1, SyncContractStatus.BLOCKED)).thenReturn(true);
        SyncRunnerStateReporter reporter = new SyncRunnerStateReporter(service, janitor);

        reporter.transition(1, SyncContractStatus.BLOCKED, null, "BLOCKED_TARGET_COMMAND_REJECTED", null,
                "target command rejected");
        reporter.purgeTargetIfTerminal(1);

        var order = inOrder(service, janitor);
        order.verify(service).engineTransition(eq(1L), eq(0L), eq(SyncContractStatus.BLOCKED), isNull(),
                eq("BLOCKED_TARGET_COMMAND_REJECTED"), isNull(), eq("target command rejected"), eq("sync:runner"));
        order.verify(janitor).purgeIfTerminal(1);
    }

    @Test
    void aRejectedFailureTransitionIsKeptAsAnEventAlone() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.FINISHED, 1));
        when(service.canTransitionTo(1, SyncContractStatus.FAILED)).thenReturn(false);
        SyncRunnerStateReporter reporter = new SyncRunnerStateReporter(service, janitor);

        reporter.transition(1, SyncContractStatus.FAILED, null, null, "boom", "late report");

        // The status is not the runner's to change; the reason still reaches the task's history
        // (ADR-041 §2). Nothing here is a purge either.
        verify(service).appendEngineEvent(1L, "late report", "sync:runner");
        verify(service, never()).engineTransition(anyLong(), anyLong(), any(), any(), any(), any(), any(), any());
        verifyNoInteractions(janitor);
    }

    @Test
    void aRejectedProgressTransitionRecordsNothing() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.CAUGHT_UP, 1));
        SyncRunnerStateReporter reporter = new SyncRunnerStateReporter(service, janitor);

        reporter.transition(1, SyncContractStatus.CAUGHT_UP, 0L, null, null, "all channels caught up");

        verify(service, never()).appendEngineEvent(anyLong(), any(), any());
        verify(service, never()).engineTransition(anyLong(), anyLong(), any(), any(), any(), any(), any(), any());
        verifyNoInteractions(janitor);
    }

    @Test
    void purgeTargetIfTerminalOnlyDelegates() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);

        new SyncRunnerStateReporter(service, janitor).purgeTargetIfTerminal(7);

        verify(janitor).purgeIfTerminal(7);
        verifyNoInteractions(service);
    }

    private static WorkerSyncTask task(SyncContractStatus status, long version) {
        Instant now = Instant.now();
        return new WorkerSyncTask(1L, "SYNC-T", null, 11, 22, "ADHOC", "FULL_AND_INCREMENTAL", status,
                "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{}", "FLUSH", 50_000, 100_000_000, 1024 * 1024, 4, 100, 100,
                "SPOOL",
                "START", true, "fence", null, "epoch", null, null, version, now, now, null);
    }
}
