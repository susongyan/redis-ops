package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncPrecheckReport;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.InOrder;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class NativeSyncCoordinatorTest {
    private static WorkerControlJob control(String type, String epoch) {
        return new WorkerControlJob(41, type, 1, "control-token", epoch);
    }

    @Test
    void springCoordinatorUsesTheRegisteredProcessOwner() {
        var identity = new WorkerIdentity("worker", "10.0.0.1", 8081, -1);
        var coordinator = new NativeSyncCoordinator(mock(WorkerSyncStatePort.class), mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), mock(NativeSyncRunnerManager.class), mock(SyncReservedKeyJanitor.class),
                identity, 30, 300);
        assertEquals(identity.runtimeOwner(), coordinator.instanceId());
    }

    @Test
    void lostDispatchBeforeResumeKeepsAnUnfulfilledCommandPending() {
        var service = mock(WorkerSyncStatePort.class);
        var runners = mock(NativeSyncRunnerManager.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.RESUMING, 0));
        doThrow(new SyncRuntimeLeasedException()).when(runners).prepareForResume(any(), anyString(), anyLong(),
                any(WorkerControlJob.class));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "worker", 30);
        assertThrows(SyncRuntimeLeasedException.class, () -> coordinator.resume(control("SYNC_RESUME", null)));
        verify(runners, never()).resumePrepared(anyLong());
    }

    @Test
    void precheckOnlyPublishesThroughItsClaimAndSkipsSupersededScans() {
        var service = mock(WorkerSyncStatePort.class);
        var scans = mock(SyncPrecheckExecutor.class);
        var coordinator = new NativeSyncCoordinator(service, scans, mock(TargetResetter.class),
                mock(NativeSyncRunnerManager.class), mock(SyncReservedKeyJanitor.class), "test", 30);
        var stale = new WorkerControlJob(1L, "SYNC_PRECHECK", 1L, "old", null);
        coordinator.precheck(stale);
        verify(service).finishPrecheck(eq(stale), isNull(), startsWith("sync:"));
        verifyNoInteractions(scans);
        var current = new WorkerControlJob(2L, "SYNC_PRECHECK", 1L, "new", null);
        var task = task(SyncContractStatus.CHECKING, 0);
        var report = new WorkerSyncPrecheckReport(1L, "PASSED", "{}", Instant.now(), Instant.now().plusSeconds(60));
        when(service.precheckCurrent(current)).thenReturn(true);
        when(service.get(1L)).thenReturn(task);
        when(scans.execute(eq(task), any())).thenReturn(report);
        coordinator.precheck(current);
        verify(service).finishPrecheck(eq(current), same(report), startsWith("sync:"));
    }

    @Test
    void orphanedOrObsoletePauseNeverStartsAReplacementOrTouchesRedis() {
        var service = mock(WorkerSyncStatePort.class);
        var runners = mock(NativeSyncRunnerManager.class);
        var resetter = mock(TargetResetter.class);
        var janitor = mock(SyncReservedKeyJanitor.class);
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                resetter, runners, janitor, "test", 30);
        var pause = new WorkerControlJob(1L, "SYNC_PAUSE", 1L, "claim", null);
        when(runners.managedRuntimeId(1)).thenReturn(null, "replacement");

        coordinator.pause(pause);
        coordinator.pause(pause);

        verify(runners, times(2)).managedRuntimeId(1);
        verify(service).pauseCurrent(pause, "replacement", coordinator.instanceId());
        verify(service, times(2)).finishPause(pause, null, coordinator.instanceId());
        verifyNoMoreInteractions(runners, service, resetter, janitor);
    }

    @Test
    void onlyTheCapturedLiveRunnerCanConfirmAPause() {
        var service = mock(WorkerSyncStatePort.class);
        var runners = mock(NativeSyncRunnerManager.class);
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);
        var pause = new WorkerControlJob(1L, "SYNC_PAUSE", 1L, "claim", null);
        when(runners.managedRuntimeId(1)).thenReturn("runtime");
        when(service.pauseCurrent(pause, "runtime", coordinator.instanceId())).thenReturn(true);
        doThrow(new SyncRuntimeLeasedException()).doNothing().when(runners).pause(1, "runtime");
        assertThrows(SyncRuntimeLeasedException.class, () -> coordinator.pause(pause));
        verify(service, never()).finishPause(any(), any(), any());
        coordinator.pause(pause);
        verify(service).finishPause(pause, "runtime", coordinator.instanceId());
    }

    @Test
    void resumeFailureAbortsAndFailsClosed() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.RESUMING, 0),
                task(SyncContractStatus.RESUMING, 0), task(SyncContractStatus.INCR_SYNCING, 1));
        when(service.canTransitionTo(1, SyncContractStatus.FAILED)).thenReturn(true);
        doThrow(new IllegalStateException("resume start failed")).when(runners).resumePrepared(1L);
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, janitor, "test", 30);
        assertThrows(IllegalStateException.class, () -> coordinator.resume(control("SYNC_RESUME", null)));
        verify(runners).abort(eq(1L), any());
        // The purge follows the FAILED transition, never the runner's own failure: the keys go
        // only once the control tables agree the task is over.
        InOrder order = inOrder(service, janitor);
        // Both records carry the phase the failure happened in, then the cause chain (ADR-041 §2).
        order.verify(service).engineTransition(eq(1L), eq(1L), eq(SyncContractStatus.FAILED), isNull(), isNull(),
                eq("INCR_SYNCING: IllegalStateException: resume start failed"),
                eq("sync runner failed (INCR_SYNCING): IllegalStateException: resume start failed"),
                anyString());
        order.verify(janitor).purgeIfTerminal(1);
    }

    @Test
    void finishDrainFailureFailsTheTaskClosed() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(runners.managedRuntimeId(1)).thenReturn("runtime");
        when(service.get(1)).thenReturn(task(SyncContractStatus.STOPPING, 6),
                task(SyncContractStatus.STOPPING, 6));
        when(service.canTransitionTo(1, SyncContractStatus.FAILED)).thenReturn(true);
        doThrow(new IllegalStateException("cannot finish Cluster channel master-1-6379"))
                .when(runners).finish(1, "runtime");
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);

        assertThrows(IllegalStateException.class, () -> coordinator.finish(1));

        verify(runners, never()).abort(anyLong(), any());
        verify(service).engineTransition(eq(1L), eq(6L), eq(SyncContractStatus.FAILED), isNull(), isNull(),
                contains("cannot finish Cluster channel"), contains("drain failed"), anyString());
    }

    @Test
    void finishAcksQuietlyWhenTaskAlreadyClosed() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        for (SyncContractStatus status : new SyncContractStatus[]{SyncContractStatus.FINISHED,
                SyncContractStatus.FAILED, SyncContractStatus.CANCELLED}) {
            when(service.get(1)).thenReturn(task(status, 6));
            var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                    mock(TargetResetter.class), runners, janitor, "test", 30);
            coordinator.finish(1);
        }
        verify(runners, never()).finish(anyLong(), any());
        verify(service, never()).engineTransition(anyLong(), anyLong(), any(), any(), any(), any(),
                anyString(), anyString());
        // Every already-ended task still gets its target keys removed: the previous attempt may
        // have died before it could clean up.
        verify(janitor, times(3)).purgeIfTerminal(1);
    }

    @Test
    void finishPurgesReservedKeysOnceTheTaskIsFinished() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        when(runners.managedRuntimeId(1)).thenReturn("runtime");
        when(service.get(1)).thenReturn(task(SyncContractStatus.STOPPING, 3), task(SyncContractStatus.STOPPING, 4));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, janitor, "test", 30);
        coordinator.finish(1);
        InOrder order = inOrder(runners, service, janitor);
        order.verify(runners).finish(1, "runtime");
        order.verify(service).engineTransition(eq(1L), eq(4L), eq(SyncContractStatus.FINISHED), isNull(), isNull(),
                isNull(), eq("target checkpoints confirmed through last received offsets"), anyString());
        order.verify(janitor).purgeIfTerminal(1);
    }

    @Test
    void cancelPurgesReservedKeysOnceTheRunnerIsGone() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.CANCELLED, 2));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, janitor, "test", 30);
        coordinator.cancel(1);
        InOrder order = inOrder(runners, janitor);
        order.verify(runners).cancel(1);
        order.verify(janitor).purgeIfTerminal(1);
        // The platform already marked the task CANCELLED; the worker only acknowledges.
        verify(service, never()).engineTransition(anyLong(), anyLong(), any(), any(), any(), any(),
                anyString(), anyString());
    }

    @Test
    void recoverFailureKeepsTheKeysTheTakeoverResumesFrom() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = preparedRunners();
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.INCR_SYNCING, 1));
        doThrow(new IllegalStateException("resume rejected")).when(runners).resumePrepared(1, "runtime");
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, janitor, "test", 30);
        assertThrows(IllegalStateException.class, () -> coordinator.recover(task(SyncContractStatus.INCR_SYNCING, 1)));
        verify(runners).abortRecovery(eq(1L), eq("runtime"), any());
        verify(runners, never()).abortPrepared(anyLong(), anyString(), any());
        verify(janitor, never()).purgeIfTerminal(anyLong());
        verify(service, never()).engineTransition(anyLong(), anyLong(), any(), any(), any(), any(),
                anyString(), anyString());
        // The failed takeover is still in the task's history, with the status it happened in
        // (ADR-041 §2).
        verify(service).appendEngineEvent(eq(1L),
                eq("sync recovery failed (INCR_SYNCING): IllegalStateException: resume rejected"),
                eq("sync:" + coordinator.instanceId()));
    }

    @Test
    void recoveryTransitionFailureRetainsTheClaimForTheNextExpiryScan() {
        var service = mock(WorkerSyncStatePort.class);
        var runners = preparedRunners();
        var task = task(SyncContractStatus.INCR_SYNCING, 1);
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);
        when(service.get(1)).thenReturn(task);
        when(service.canTransitionTo(1, SyncContractStatus.RESUMING)).thenReturn(true);
        var failure = new IllegalStateException("transition failed");
        doThrow(failure).when(service).startupTransition(eq(1L), eq(task.version()), eq(SyncContractStatus.RESUMING),
                eq("runtime"), eq(coordinator.instanceId()), isNull(), anyString());

        assertSame(failure, assertThrows(IllegalStateException.class, () -> coordinator.recover(task)));
        verify(runners).abortRecovery(1, "runtime", failure);
        verify(runners, never()).abortPrepared(anyLong(), anyString(), any());
        verify(runners, never()).resumePrepared(anyLong(), anyString());
    }

    @Test
    void delayedFinishDoesNotTouchAPausedBlockedOrResumedRunner() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        when(runners.managedRuntimeId(1)).thenReturn("replacement");
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, janitor, "test", 30);
        for (var status : List.of(SyncContractStatus.PAUSED, SyncContractStatus.BLOCKED,
                SyncContractStatus.RESUMING, SyncContractStatus.INCR_SYNCING)) {
            when(service.get(1)).thenReturn(task(status, 6));
            coordinator.finish(1);
        }
        verify(runners, never()).finish(anyLong(), any());
        verify(runners, never()).abort(anyLong(), any());
        verify(service, never()).engineTransition(anyLong(), anyLong(), any(), any(), any(), any(),
                anyString(), anyString());
        verifyNoInteractions(janitor);
    }

    @Test
    void finishDefersForAnotherOwnerOrLeaseLossAndBlocksOrphanedStopping() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.STOPPING, 6));
        when(service.runtime(1)).thenReturn(Optional.of(previousRuntime("INCR_SYNCING")), Optional.empty());
        when(runners.managedRuntimeId(1)).thenReturn("runtime", null, null);
        doThrow(new SyncRuntimeLeasedException()).when(runners).finish(1, "runtime");
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, janitor, "test", 30);
        assertThrows(SyncRuntimeLeasedException.class, () -> coordinator.finish(1));
        assertThrows(SyncRuntimeLeasedException.class, () -> coordinator.finish(1));
        verify(service, never()).engineTransition(anyLong(), anyLong(), any(), any(), any(), any(), any(), any());
        coordinator.finish(1);
        verify(service).engineTransition(eq(1L), eq(6L), eq(SyncContractStatus.BLOCKED), isNull(),
                eq("BLOCKED_FINAL_OFFSET_UNCONFIRMED"), anyString(), anyString(), anyString());
        verifyNoInteractions(janitor);
    }

    @Test
    void finishKeepsBlockedCursorAndAcknowledgesAnAlreadyReportedFailure() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        var task = task(SyncContractStatus.STOPPING, 6);
        when(service.get(1)).thenReturn(task, task, task, task(SyncContractStatus.BLOCKED, 7));
        when(runners.managedRuntimeId(1)).thenReturn("runtime");
        doThrow(new SyncBlockedException("BLOCKED_TARGET_UNREACHABLE", "offline"))
                .when(runners).finish(1, "runtime");
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, janitor, "test", 30);
        coordinator.finish(1);
        coordinator.finish(1);
        verify(service).engineTransition(eq(1L), eq(6L), eq(SyncContractStatus.BLOCKED), isNull(),
                eq("BLOCKED_TARGET_UNREACHABLE"), anyString(), anyString(), anyString());
        verifyNoInteractions(janitor);
    }

    @Test
    void resumeStateWriteFailureNeverResumesRunner() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.RESUMING, 0));
        doThrow(new IllegalStateException("version conflict")).when(service).engineTransition(anyLong(), anyLong(),
                eq(SyncContractStatus.INCR_SYNCING), any(), any(), any(), anyString(), anyString());
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);
        assertThrows(IllegalStateException.class, () -> coordinator.resume(control("SYNC_RESUME", null)));
        verify(runners).prepareForResume(any(), eq(coordinator.instanceId()), eq(30L),
                eq(control("SYNC_RESUME", null)));
        verify(runners, never()).resumePrepared(anyLong());
        verify(runners).abort(eq(1L), any());
    }

    @Test
    void preparesThenPublishesResumeStateBeforeChannelsCanReportCaughtUp() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncPrecheckExecutor prechecks = mock(SyncPrecheckExecutor.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        WorkerSyncTask task = task(SyncContractStatus.RESUMING, 0);
        when(service.get(1)).thenReturn(task);
        var coordinator = new NativeSyncCoordinator(service, prechecks, resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.resume(control("SYNC_RESUME", null));

        InOrder order = inOrder(runners, service);
        order.verify(runners).prepareForResume(eq(task), eq(coordinator.instanceId()), eq(30L),
                eq(control("SYNC_RESUME", null)));
        order.verify(service).engineTransition(eq(1L), eq(0L), eq(SyncContractStatus.INCR_SYNCING), isNull(),
                isNull(), isNull(), anyString(), anyString());
        order.verify(runners).resumePrepared(1L);
    }

    @Test
    void resumeReportsFullSyncingWhileAChannelHasNotFinishedItsFullSync() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        WorkerSyncTask task = task(SyncContractStatus.RESUMING, 0);
        when(service.get(1)).thenReturn(task);
        when(service.hasUnfinishedFullProgress(1L, "epoch")).thenReturn(true);
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.resume(control("SYNC_RESUME", null));

        // INCR_SYNCING never goes back to FULL_SYNCING (ADR-052): the resume says what it is.
        verify(service).engineTransition(eq(1L), eq(0L), eq(SyncContractStatus.FULL_SYNCING), isNull(), isNull(),
                isNull(), anyString(), anyString());
        verify(runners).resumePrepared(1L);
    }

    @Test
    void staleEpochAndOrdinaryResumeCannotAuthorizeAFreshStart() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);
        when(service.get(1)).thenReturn(task());
        for (String epoch : new String[]{null, " ", "previous"})
            coordinator.start(control("SYNC_START", epoch));
        when(service.get(1)).thenReturn(task(SyncContractStatus.RESUMING, 0, "FLUSH", "RESTART_FULL"));
        for (String epoch : new String[]{null, " ", "previous"})
            coordinator.restartFull(control("SYNC_RESTART_FULL", epoch));
        for (String action : new String[]{"RESUME", "RATE_LIMIT", null}) {
            when(service.get(1)).thenReturn(task(SyncContractStatus.RESUMING, 0, "FLUSH", action));
            coordinator.restartFull(control("SYNC_RESTART_FULL", "epoch"));
        }

        verifyNoInteractions(runners, resetter);
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
    }

    @Test
    void changedIntentWhilePreparingOnlyDiscardsThisClaim() {
        for (WorkerSyncTask changed : List.of(
                task(SyncContractStatus.CANCELLED, 1, "FLUSH", "CANCEL"),
                task(SyncContractStatus.STARTING, 1, "PRESERVE", "START"),
                task(SyncContractStatus.STARTING, 1, "FLUSH", "START", "next", 22, 0),
                task(SyncContractStatus.STARTING, 1, "FLUSH", "START", "epoch", 33, 0),
                task(SyncContractStatus.STARTING, 1, "FLUSH", "START", "epoch", 22, 1),
                task(SyncContractStatus.RESUMING, 1, "FLUSH", "RESUME"))) {
            WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
            TargetResetter resetter = mock(TargetResetter.class);
            NativeSyncRunnerManager runners = preparedRunners();
            boolean restart = changed.status() == SyncContractStatus.RESUMING;
            var initial = restart ? task(SyncContractStatus.RESUMING, 0, "FLUSH", "RESTART_FULL") : task();
            when(service.get(1)).thenReturn(initial, changed);
            var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                    mock(SyncReservedKeyJanitor.class), "test", 30);

            if (restart)
                coordinator.restartFull(control("SYNC_RESTART_FULL", "epoch"));
            else
                coordinator.start(control("SYNC_START", "epoch"));

            verifyNoInteractions(resetter);
            verify(runners).abortPrepared(eq(1L), eq("runtime"), any());
            verify(runners, never()).abort(anyLong(), any());
            verify(runners, never()).start(anyLong(), any());
            verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
        }
    }

    @Test
    void oldPlatformLimitEditWhileStartingKeepsTheSameStartAndUsesTheLatestVersion() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = preparedRunners();
        when(service.get(1)).thenReturn(task(), task(SyncContractStatus.STARTING, 1, "FLUSH", "RATE_LIMIT"));
        stubFlush(service, resetter, flushedOk());
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.start(control("SYNC_START", "epoch"));

        verify(service).startupTransition(eq(1L), eq(1L), eq(SyncContractStatus.FULL_SYNCING), eq("runtime"),
                anyString(), any(), anyString());
        verify(runners).start(1, "runtime");
    }

    @Test
    void expiredPrecheckAfterPreparationStopsBeforeTheFirstFlush() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = preparedRunners();
        TargetResetter resetter = mock(TargetResetter.class);
        when(service.get(1)).thenReturn(task());
        when(service.isPrecheckExpired(1)).thenReturn(false, true);
        when(service.canTransitionTo(1, SyncContractStatus.FAILED)).thenReturn(true);
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.start(control("SYNC_START", "epoch"));

        verifyNoInteractions(resetter);
        verify(runners).abortPrepared(eq(1L), eq("runtime"), any());
        verify(service).startupTransition(eq(1L), eq(0L), eq(SyncContractStatus.FAILED), eq("runtime"), anyString(),
                contains("precheck report expired"), anyString());
    }

    @Test
    void cancellationDuringTheNextMasterProbeStopsBeforeItsFlushAndKeepsThePreviousResult() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = preparedRunners();
        TargetResetter resetter = mock(TargetResetter.class);
        WorkerSyncTask starting = task();
        when(service.get(1)).thenReturn(starting, starting, starting, task(SyncContractStatus.CANCELLED, 1));
        stubFlush(service, resetter, List.of(flushedOk().getFirst(),
                new TargetResetter.ResetResult("next:6379", 0, true, null, Instant.now())));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.start(control("SYNC_START", "epoch"));

        verify(service).appendEngineEvent(eq(1L), contains("TARGET_FLUSH endpoint=target:6379"), anyString());
        verify(service, never()).appendEngineEvent(eq(1L), contains("next:6379"), anyString());
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
        verify(runners).abortPrepared(eq(1L), eq("runtime"), any());
        verify(runners, never()).start(anyLong(), any());
    }

    @Test
    void delayedFlushFailureChecksTheClaimBeforeCleanupAndCannotFallBackToAnUnconditionalFailure() {
        var service = mock(WorkerSyncStatePort.class);
        var runners = preparedRunners();
        var janitor = mock(SyncReservedKeyJanitor.class);
        var resetter = mock(TargetResetter.class);
        when(service.get(1)).thenReturn(task());
        stubFlush(service, resetter, List.of(
                new TargetResetter.ResetResult("target:6379", 0, false, "timeout", Instant.now())));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter,
                runners, janitor, "test", 30);
        doThrow(new SyncRuntimeLeasedException()).when(service).startupTransition(eq(1L), eq(0L),
                eq(SyncContractStatus.FAILED), eq("runtime"), eq(coordinator.instanceId()), anyString(), anyString());

        assertThrows(SyncRuntimeLeasedException.class, () -> coordinator.start(control("SYNC_START", "epoch")));
        var order = inOrder(service, runners);
        order.verify(service).startupTransition(eq(1L), eq(0L), eq(SyncContractStatus.FAILED), eq("runtime"),
                eq(coordinator.instanceId()), contains("timeout"), anyString());
        order.verify(runners).abortPrepared(eq(1L), eq("runtime"), any());
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), isNull(), any(), any(), any());
        verify(service, never()).engineTransition(anyLong(), anyLong(), any(), any(), any(), any(), any(), any());
        verifyNoInteractions(janitor);
    }

    @Test
    void delayedStartFailureCannotFailANewRuntimeInTheSameEpoch() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = preparedRunners();
        TargetResetter resetter = mock(TargetResetter.class);
        var current = new AtomicReference<>(task());
        when(service.get(1)).thenAnswer(call -> current.get());
        doThrow(new SyncRuntimeLeasedException()).when(service).startupTransition(eq(1L), eq(1L),
                eq(SyncContractStatus.FAILED), eq("runtime"), anyString(), anyString(), anyString());
        when(service.canTransitionTo(1, SyncContractStatus.FAILED)).thenReturn(true);
        stubFlush(service, resetter, flushedOk());
        doAnswer(call -> {
            current.set(task(SyncContractStatus.FULL_SYNCING, 1));
            throw new IllegalStateException("late start failure");
        }).when(runners).start(1, "runtime");
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        assertThrows(SyncRuntimeLeasedException.class, () -> coordinator.start(control("SYNC_START", "epoch")));

        verify(service, never()).engineTransition(anyLong(), anyLong(), eq(SyncContractStatus.FAILED),
                any(), any(), any(), any(), any());
        verify(runners).abortPrepared(eq(1L), eq("runtime"), any());
        verify(runners, never()).abort(anyLong(), any());
    }

    @Test
    void lostLeaseBetweenFlushesKeepsTheFirstAuditAndDoesNotFailTheTask() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = preparedRunners();
        TargetResetter resetter = mock(TargetResetter.class);
        when(service.get(1)).thenReturn(task());
        stubFlush(service, resetter, List.of(flushedOk().getFirst(), flushedOk().getFirst()));
        doNothing().doNothing().doNothing().doThrow(new SyncRuntimeLeasedException()).when(runners)
                .assertPreparedLease(1, "runtime");
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        assertThrows(SyncRuntimeLeasedException.class, () -> coordinator.start(control("SYNC_START", "epoch")));

        verify(service).appendEngineEvent(eq(1L), contains("TARGET_FLUSH"), anyString());
        verify(runners).abortPrepared(eq(1L), eq("runtime"), any());
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
        verify(runners, never()).start(anyLong(), any());
        verify(runners, never()).abort(anyLong(), any());
    }

    @Test
    void cancellationAfterRegistrationPreventsTheFirstSend() {
        var service = mock(WorkerSyncStatePort.class);
        var runners = preparedRunners();
        var resetter = mock(TargetResetter.class);
        var task = task();
        when(service.get(1)).thenReturn(task, task, task(SyncContractStatus.CANCELLED, 1));
        stubFlush(service, resetter, flushedOk());
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter,
                runners, mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.start(control("SYNC_START", "epoch"));

        verify(service).beginTargetFlush(task, "runtime", coordinator.instanceId());
        verify(service, never()).appendEngineEvent(anyLong(), any(), any());
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
        verify(runners).abortPrepared(eq(1L), eq("runtime"), any());
        verify(runners, never()).start(anyLong(), any());
    }

    @Test
    void failedRegistrationOrLostLeaseAfterCommitDropsOnlyThisPreparedRunner() {
        for (boolean committed : List.of(false, true)) {
            var service = mock(WorkerSyncStatePort.class);
            var runners = preparedRunners();
            var resetter = mock(TargetResetter.class);
            var task = task();
            when(service.get(1)).thenReturn(task);
            stubFlush(service, resetter, flushedOk());
            var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter,
                    runners, mock(SyncReservedKeyJanitor.class), "test", 30);
            if (!committed)
                doThrow(new IllegalStateException("release unavailable")).when(runners)
                        .abortPrepared(eq(1L), eq("runtime"), any());
            when(service.beginTargetFlush(task, "runtime", coordinator.instanceId())).thenAnswer(call -> {
                if (!committed)
                    throw new SyncRuntimeLeasedException();
                doThrow(new SyncRuntimeLeasedException()).when(runners).assertPreparedLease(1, "runtime");
                return true;
            });

            assertThrows(SyncRuntimeLeasedException.class, () -> coordinator.start(control("SYNC_START", "epoch")));
            verify(runners).abortPrepared(eq(1L), eq("runtime"), any());
            verify(runners, never()).start(anyLong(), any());
            verify(service, never()).appendEngineEvent(anyLong(), any(), any());
            verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
        }
    }

    @ParameterizedTest
    @CsvSource({"START,REGISTERED,0", "START,SENT,1", "RESTART_FULL,PARTIAL,1", "RECOVER,ALL_REPLIED,2"})
    void takeoverNeverRepeatsAnInterruptedFlushButANewConfirmedEpochCanStart(
            String entry, String interruption, int sent) {
        var task = "RESTART_FULL".equals(entry)
                ? task(SyncContractStatus.RESUMING, 0, "FLUSH", "RESTART_FULL")
                : task();
        var service = mock(WorkerSyncStatePort.class);
        when(service.get(1)).thenReturn(task);
        var resetter = mock(TargetResetter.class);
        var first = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter,
                preparedRunners(), mock(SyncReservedKeyJanitor.class), "first", 30);
        // Only the database marker survives the process. An Error bypasses ordinary failure handling.
        var crash = new Error("worker stopped");
        var marker = new AtomicReference<String>();
        when(service.beginTargetFlush(any(), anyString(), anyString())).thenAnswer(call -> {
            String epoch = call.<WorkerSyncTask>getArgument(0).fullSyncEpoch();
            boolean granted = !epoch.equals(marker.getAndSet(epoch));
            if (granted && "epoch".equals(epoch) && "REGISTERED".equals(interruption))
                throw crash;
            return granted;
        });
        var commands = new AtomicInteger();
        doAnswer(call -> {
            Runnable beforeSend = call.getArgument(2);
            Consumer<TargetResetter.ResetResult> record = call.getArgument(3);
            for (int i = 0; i < 2; i++) {
                beforeSend.run();
                commands.incrementAndGet();
                if ("epoch".equals(marker.get()) && "SENT".equals(interruption))
                    throw crash;
                record.accept(new TargetResetter.ResetResult("node-" + i, 0, true, null, Instant.EPOCH));
                if ("epoch".equals(marker.get()) && "PARTIAL".equals(interruption))
                    throw crash;
            }
            return null;
        }).when(resetter).flush(eq(22L), eq(0), any(), any());
        if ("ALL_REPLIED".equals(interruption))
            doThrow(crash).when(service).startupTransition(eq(1L), eq(0L), eq(SyncContractStatus.FULL_SYNCING),
                    eq("runtime"), anyString(), any(), any());
        assertSame(crash, assertThrows(Error.class, () -> {
            if ("RESTART_FULL".equals(entry))
                first.restartFull(control("SYNC_RESTART_FULL", "epoch"));
            else
                first.start(control("SYNC_START", "epoch"));
        }));
        assertEquals(sent, commands.get());
        verify(service).beginTargetFlush(task, "runtime", first.instanceId());
        clearInvocations(service);

        var runners = preparedRunners();
        when(runners.prepareStartingRecovery(any(), anyString(), anyLong())).thenReturn("takeover");
        when(runners.prepare(any(), anyString(), anyLong(), any(WorkerControlJob.class)))
                .thenReturn("RECOVER".equals(entry) ? "fresh" : "takeover", "fresh");
        var janitor = mock(SyncReservedKeyJanitor.class);
        var replacement = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter,
                runners, janitor, "replacement", 30);
        switch (entry) {
            case "RESTART_FULL" -> replacement.restartFull(control("SYNC_RESTART_FULL", "epoch"));
            case "RECOVER" -> replacement.recover(task);
            default -> replacement.start(control("SYNC_START", "epoch"));
        }
        assertEquals(sent, commands.get());
        verify(service).beginTargetFlush(task, "takeover", replacement.instanceId());
        // The registration transaction already failed the task. Never transition twice or purge.
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
        verifyNoInteractions(janitor);
        verify(runners).abortPrepared(eq(1L), eq("takeover"),
                argThat(error -> WorkerSyncStatePort.FLUSH_OUTCOME_UNKNOWN.equals(error.getMessage())));
        verify(runners, never()).start(anyLong(), any());

        var next = task(SyncContractStatus.STARTING, 3, "FLUSH", "START", "new", 22, 0);
        when(service.get(1)).thenReturn(next);
        replacement.start(control("SYNC_START", "new"));
        verify(service).beginTargetFlush(next, "fresh", replacement.instanceId());
        assertEquals(sent + 2, commands.get());
        verify(runners).start(1, "fresh");
    }

    @Test
    void recoverySkipsSupersededScanResultsAndRechecksAfterClaiming() {
        WorkerSyncTask original = task(SyncContractStatus.INCR_SYNCING, 0);
        for (WorkerSyncTask changed : List.of(
                task(SyncContractStatus.CANCELLED, 1, "FLUSH", "CANCEL"),
                task(SyncContractStatus.RESUMING, 1, "FLUSH", "RESTART_FULL"),
                task(SyncContractStatus.INCR_SYNCING, 1, "FLUSH", "START", "next", 22, 0))) {
            WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
            NativeSyncRunnerManager runners = preparedRunners();
            var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                    mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);
            when(service.get(1)).thenReturn(changed, original, changed);

            coordinator.recover(original);
            verify(runners, never()).prepareRecovery(any(), anyString(), anyLong());
            coordinator.recover(original);

            verify(runners).abortPrepared(eq(1L), eq("runtime"), any());
            verify(runners, never()).abort(anyLong(), any());
            verify(runners, never()).resumePrepared(anyLong(), any());
            verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
        }
    }

    @Test
    void publishesFullSyncStateAfterResetBeforeRunnerCanReportItsPhase() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncPrecheckExecutor prechecks = mock(SyncPrecheckExecutor.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = preparedRunners();
        WorkerSyncTask task = task();
        when(service.get(1)).thenReturn(task);
        stubFlush(service, resetter, flushedOk());
        var coordinator = new NativeSyncCoordinator(service, prechecks, resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.start(control("SYNC_START", "epoch"));

        InOrder order = inOrder(runners, resetter, service);
        order.verify(runners).prepare(eq(task), anyString(), eq(30L), any(WorkerControlJob.class));
        order.verify(resetter).flush(eq(22L), eq(0), any(), any());
        order.verify(service).startupTransition(eq(1L), eq(0L), eq(SyncContractStatus.FULL_SYNCING), eq("runtime"),
                anyString(), isNull(), anyString());
        order.verify(runners).start(1, "runtime");
    }

    @Test
    void prepareFailureNeverResetsTarget() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncPrecheckExecutor prechecks = mock(SyncPrecheckExecutor.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        WorkerSyncTask task = task();
        when(service.get(1)).thenReturn(task);
        when(service.canTransitionTo(1, SyncContractStatus.FAILED)).thenReturn(true);
        doThrow(new IllegalStateException("not ready")).when(runners)
                .prepare(eq(task), anyString(), eq(30L), any(WorkerControlJob.class));
        var coordinator = new NativeSyncCoordinator(service, prechecks, resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        assertThrows(IllegalStateException.class, () -> coordinator.start(control("SYNC_START", "epoch")));

        verifyNoInteractions(resetter);
        verify(runners, never()).abort(anyLong(), any());
        verify(service).failPendingStartup(eq(1L), eq(0L), anyString(), eq(control("SYNC_START", "epoch")),
                eq("STARTING: IllegalStateException: not ready"),
                eq("sync runner failed (STARTING): IllegalStateException: not ready"));
    }

    @Test
    void recordsEveryTargetResetFailureAndNeverStartsRunner() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncPrecheckExecutor prechecks = mock(SyncPrecheckExecutor.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = preparedRunners();
        WorkerSyncTask task = task();
        when(service.get(1)).thenReturn(task);
        stubFlush(service, resetter, List.of(
                new TargetResetter.ResetResult("target-a:6379", 0, true, null, Instant.now()),
                new TargetResetter.ResetResult("target-b:6379", 0, false, "timeout", Instant.now())));
        var coordinator = new NativeSyncCoordinator(service, prechecks, resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        assertThrows(IllegalStateException.class, () -> coordinator.start(control("SYNC_START", "epoch")));

        verify(service, times(2)).appendEngineEvent(eq(1L), contains("TARGET_FLUSH"), anyString());
        verify(runners, never()).start(anyLong(), any());
    }

    @Test
    void emptyTargetFlushResultFailsClosedAndNeverStartsRunner() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncPrecheckExecutor prechecks = mock(SyncPrecheckExecutor.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = preparedRunners();
        WorkerSyncTask task = task();
        when(service.get(1)).thenReturn(task);
        when(service.canTransitionTo(1, SyncContractStatus.FAILED)).thenReturn(true);
        stubFlush(service, resetter, List.of());
        var coordinator = new NativeSyncCoordinator(service, prechecks, resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> coordinator.start(control("SYNC_START", "epoch")));
        assertTrue(error.getMessage().contains("produced no node results"), error.getMessage());
        verify(service, never()).beginTargetFlush(any(), anyString(), anyString());
        verify(runners, never()).start(anyLong(), any());
        verify(runners).abortPrepared(eq(1L), eq("runtime"), any());
        verify(service).startupTransition(eq(1L), eq(0L), eq(SyncContractStatus.FAILED), eq("runtime"), anyString(),
                contains("produced no node results"), contains("produced no node results"));
    }

    @Test
    void startDropsATornDownZombieBeforeTheFreshFullSync() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncPrecheckExecutor prechecks = mock(SyncPrecheckExecutor.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = preparedRunners();
        WorkerSyncTask task = task();
        when(service.get(1)).thenReturn(task);
        // The task ended BLOCKED/FAILED and was restarted through precheck + start on the instance
        // that still manages its torn-down runner (it keeps renewing the runtime lease).
        when(service.runtime(1)).thenReturn(Optional.of(previousRuntime("BLOCKED")));
        stubFlush(service, resetter, flushedOk());
        var coordinator = new NativeSyncCoordinator(service, prechecks, resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.start(control("SYNC_START", "epoch"));

        // Recovery would be rejected by the target fence of the old attempt: every start carries a
        // new full sync epoch. The zombie goes first, then the fresh full sync restartFull() does.
        InOrder order = inOrder(runners, resetter, service);
        order.verify(runners).discardTornDown(eq(1L), anyString());
        order.verify(runners).prepare(eq(task), anyString(), eq(30L), any(WorkerControlJob.class));
        order.verify(resetter).flush(eq(22L), eq(0), any(), any());
        order.verify(service).startupTransition(eq(1L), eq(0L), eq(SyncContractStatus.FULL_SYNCING), eq("runtime"),
                anyString(), isNull(), anyString());
        order.verify(runners).start(1, "runtime");
        verify(runners, never()).prepareRecovery(any(), anyString(), anyLong());
        verify(service, never()).engineTransition(eq(1L), anyLong(), eq(SyncContractStatus.RESUMING), any(),
                any(), any(), anyString(), anyString());
    }

    @Test
    void startLeavesTheRunnerOfThisAttemptAlone() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(service.get(1)).thenReturn(task());
        // Redelivered while the first delivery is still bringing the runner up (e.g. flushing).
        when(runners.resumableInPlace(1)).thenReturn(true);
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.start(control("SYNC_START", "epoch"));

        verify(runners, never()).discardTornDown(anyLong(), anyString());
        verify(runners, never()).prepare(any(), anyString(), anyLong(), any());
        verify(runners, never()).start(anyLong(), any());
        verifyNoInteractions(resetter);
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
    }

    @Test
    void retriesAStartThatCrashedBeforeFlushRegistrationAsAFreshFullSync() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncPrecheckExecutor prechecks = mock(SyncPrecheckExecutor.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = preparedRunners();
        WorkerSyncTask task = task();
        when(service.get(1)).thenReturn(task);
        // The earlier delivery claimed the runtime but never registered a reset.
        when(service.runtime(1)).thenReturn(Optional.of(previousRuntime("CLAIMED")));
        stubFlush(service, resetter, flushedOk());
        var coordinator = new NativeSyncCoordinator(service, prechecks, resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.start(control("SYNC_START", "epoch"));

        verify(runners, never()).prepareRecovery(any(), anyString(), anyLong());
        InOrder order = inOrder(runners, resetter, service);
        order.verify(runners).prepare(eq(task), anyString(), eq(30L), any(WorkerControlJob.class));
        order.verify(resetter).flush(eq(22L), eq(0), any(), any());
        order.verify(service).startupTransition(eq(1L), eq(0L), eq(SyncContractStatus.FULL_SYNCING), eq("runtime"),
                anyString(), isNull(), anyString());
        order.verify(runners).start(1, "runtime");
    }

    @Test
    void startKeepsTheTaskWhileAnotherInstanceHoldsTheRuntimeLease() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        WorkerSyncTask task = task();
        when(service.get(1)).thenReturn(task);
        // The previous holder parked its lease on shutdown a moment ago (or is still dropping a
        // torn-down runner): the claim fails now and succeeds on a later delivery of the job.
        doThrow(new SyncRuntimeLeasedException()).when(runners).prepare(eq(task), anyString(), eq(30L),
                any(WorkerControlJob.class));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        assertThrows(SyncRuntimeLeasedException.class, () -> coordinator.start(control("SYNC_START", "epoch")));

        // Failing the task here turned a wait of a few seconds into a manual restart.
        verify(service, never()).canTransitionTo(anyLong(), any());
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
        verify(runners, never()).start(anyLong(), any());
        verifyNoInteractions(resetter);
    }

    @Test
    void recoverStartsFreshWhenTheStartJobIsGoneAndTheResetWasNeverRegistered() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncPrecheckExecutor prechecks = mock(SyncPrecheckExecutor.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = preparedRunners();
        WorkerSyncTask task = task();
        when(service.get(1)).thenReturn(task);
        stubFlush(service, resetter, flushedOk());
        // The START job died before registering the reset, with no cursor to resume.
        var coordinator = new NativeSyncCoordinator(service, prechecks, resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.recover(task);

        verify(runners, never()).prepareRecovery(any(), anyString(), anyLong());
        InOrder order = inOrder(runners, resetter, service);
        order.verify(runners).prepareStartingRecovery(eq(task), anyString(), eq(30L));
        order.verify(resetter).flush(eq(22L), eq(0), any(), any());
        order.verify(service).startupTransition(eq(1L), eq(0L), eq(SyncContractStatus.FULL_SYNCING), eq("runtime"),
                anyString(), isNull(), anyString());
        order.verify(runners).start(1, "runtime");
        verify(service, never()).engineTransition(eq(1L), anyLong(), eq(SyncContractStatus.RESUMING), any(),
                any(), any(), anyString(), anyString());
        verify(service, never()).appendEngineEvent(eq(1L), contains("LEASE_EXPIRED"), anyString());
    }

    @Test
    void recoverKeepsAStartingTaskWhileAnotherInstanceHoldsTheRuntimeLease() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(service.get(1)).thenReturn(task());
        // Lost race: the START job's own retry re-claimed the lease before this scan did.
        doThrow(new SyncRuntimeLeasedException()).when(runners).prepareStartingRecovery(any(), anyString(), anyLong());
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);

        // S13: recovery skips leased/full candidates quietly without mutating status or adding noise events.
        coordinator.recover(task());

        verify(service, never()).canTransitionTo(anyLong(), any());
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
        verify(service, never()).appendEngineEvent(anyLong(), anyString(), anyString());
    }

    @Test
    void restartFullKeepsTheTaskWhileAnotherInstanceHoldsTheRuntimeLease() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.RESUMING, 0, "FLUSH", "RESTART_FULL"));
        doThrow(new SyncRuntimeLeasedException()).when(runners).prepare(any(), anyString(), anyLong(),
                any(WorkerControlJob.class));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);

        assertThrows(SyncRuntimeLeasedException.class,
                () -> coordinator.restartFull(control("SYNC_RESTART_FULL", "epoch")));

        verify(service, never()).canTransitionTo(anyLong(), any());
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
    }

    @Test
    void preserveModeSkipsTargetFlushAndStillStartsRunner() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncPrecheckExecutor prechecks = mock(SyncPrecheckExecutor.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = preparedRunners();
        WorkerSyncTask task = task(SyncContractStatus.STARTING, 0, "PRESERVE");
        when(service.get(1)).thenReturn(task);
        var coordinator = new NativeSyncCoordinator(service, prechecks, resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.start(control("SYNC_START", "epoch"));

        verifyNoInteractions(resetter);
        verify(service, never()).beginTargetFlush(any(), anyString(), anyString());
        verify(service).appendEngineEvent(eq(1L), contains("TARGET_RESET_SKIPPED"), anyString());
        InOrder order = inOrder(runners, service);
        order.verify(runners).prepare(eq(task), anyString(), eq(30L), any(WorkerControlJob.class));
        order.verify(service).startupTransition(eq(1L), eq(0L), eq(SyncContractStatus.FULL_SYNCING), eq("runtime"),
                anyString(), isNull(), anyString());
        order.verify(runners).start(1, "runtime");
    }

    @Test
    void restartFullAbortsZombieRunnerThenPreparesFlushesAndStarts() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncPrecheckExecutor prechecks = mock(SyncPrecheckExecutor.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = preparedRunners();
        WorkerSyncTask task = task(SyncContractStatus.RESUMING, 0, "FLUSH", "RESTART_FULL");
        when(service.get(1)).thenReturn(task);
        when(runners.managedRuntimeId(1)).thenReturn("previous");
        stubFlush(service, resetter, flushedOk());
        var coordinator = new NativeSyncCoordinator(service, prechecks, resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.restartFull(control("SYNC_RESTART_FULL", "epoch"));

        InOrder order = inOrder(runners, resetter, service);
        order.verify(runners).abortPrepared(eq(1L), eq("previous"), any());
        order.verify(runners).prepare(eq(task), anyString(), eq(30L), any(WorkerControlJob.class));
        order.verify(resetter).flush(eq(22L), eq(0), any(), any());
        order.verify(service).startupTransition(eq(1L), eq(0L), eq(SyncContractStatus.FULL_SYNCING), eq("runtime"),
                anyString(), isNull(), anyString());
        order.verify(runners).start(1, "runtime");
    }

    @Test
    void restartFullInPreserveModeSkipsFlushWithoutAbortingUnmanagedRunner() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        SyncPrecheckExecutor prechecks = mock(SyncPrecheckExecutor.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = preparedRunners();
        WorkerSyncTask task = task(SyncContractStatus.RESUMING, 0, "PRESERVE", "RESTART_FULL");
        when(service.get(1)).thenReturn(task);
        var coordinator = new NativeSyncCoordinator(service, prechecks, resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.restartFull(control("SYNC_RESTART_FULL", "epoch"));

        verify(runners, never()).abort(anyLong(), any());
        verifyNoInteractions(resetter);
        verify(service).appendEngineEvent(eq(1L), contains("TARGET_RESET_SKIPPED"), anyString());
        verify(runners).prepare(eq(task), anyString(), eq(30L), any(WorkerControlJob.class));
        verify(runners).start(1, "runtime");
    }

    @Test
    void restartFullRejectsTasksThatAreNotResuming() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.BLOCKED, 0));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);

        assertThrows(IllegalStateException.class, () -> coordinator.restartFull(control("SYNC_RESTART_FULL", "epoch")));

        verify(runners, never()).prepare(any(), anyString(), anyLong(), any());
        verify(runners, never()).start(anyLong(), any());
    }

    @Test
    void restartFullFlushFailureFailsClosedAndNeverStartsRunner() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = preparedRunners();
        WorkerSyncTask task = task(SyncContractStatus.RESUMING, 0, "FLUSH", "RESTART_FULL");
        when(service.get(1)).thenReturn(task);
        when(service.canTransitionTo(1, SyncContractStatus.FAILED)).thenReturn(true);
        stubFlush(service, resetter, List.of(
                new TargetResetter.ResetResult("target-a:6379", 0, false, "timeout", Instant.now())));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        assertThrows(IllegalStateException.class, () -> coordinator.restartFull(control("SYNC_RESTART_FULL", "epoch")));

        verify(service).appendEngineEvent(eq(1L), contains("TARGET_FLUSH"), anyString());
        verify(runners, never()).start(anyLong(), any());
        verify(runners).abortPrepared(eq(1L), eq("runtime"), any());
        // last_error names the endpoint that failed to flush and why (ADR-041 §2).
        verify(service).startupTransition(eq(1L), eq(0L), eq(SyncContractStatus.FAILED), eq("runtime"), anyString(),
                eq("RESUMING: IllegalStateException: one or more target Redis nodes failed to flush: target-a:6379 "
                        + "db=0: timeout"),
                eq("sync runner failed (RESUMING): IllegalStateException: one or more target Redis nodes failed to "
                        + "flush: target-a:6379 db=0: timeout"));
    }

    @Test
    void restartFullPrepareFailureNeverResetsTarget() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        WorkerSyncTask task = task(SyncContractStatus.RESUMING, 0, "FLUSH", "RESTART_FULL");
        when(service.get(1)).thenReturn(task);
        when(service.canTransitionTo(1, SyncContractStatus.FAILED)).thenReturn(true);
        doThrow(new IllegalStateException("not ready")).when(runners)
                .prepare(eq(task), anyString(), eq(30L), any(WorkerControlJob.class));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        assertThrows(IllegalStateException.class, () -> coordinator.restartFull(control("SYNC_RESTART_FULL", "epoch")));

        verifyNoInteractions(resetter);
        verify(runners, never()).start(anyLong(), any());
        verify(service).failPendingStartup(eq(1L), eq(0L), anyString(), eq(control("SYNC_RESTART_FULL", "epoch")),
                eq("RESUMING: IllegalStateException: not ready"),
                eq("sync runner failed (RESUMING): IllegalStateException: not ready"));
    }

    @Test
    void resumeAtCapacityKeepsZombieUntilHandoverThresholdThenReleasesLease() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.RESUMING, 0));
        when(runners.isManaged(1)).thenReturn(true);
        when(runners.resumableInPlace(1)).thenReturn(false);
        doThrow(new SyncCapacityException()).when(runners).prepareForResume(any(), anyString(), anyLong(),
                any(WorkerControlJob.class));
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-14T10:00:00Z"));
        Clock clock = mutableClock(now);
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30, 300, clock);

        // t=0s and t=299s: keep zombie lease for local spool affinity, defer without failing task.
        SyncCapacityException first = assertThrows(SyncCapacityException.class,
                () -> coordinator.resume(control("SYNC_RESUME", null)));
        assertTrue(first.suggestedDelaySeconds() <= 0);
        now.set(now.get().plusSeconds(299));
        SyncCapacityException second = assertThrows(SyncCapacityException.class,
                () -> coordinator.resume(control("SYNC_RESUME", null)));
        assertTrue(second.suggestedDelaySeconds() <= 0);
        verify(runners, never()).discardTornDown(anyLong(), anyString());

        // t=300s: threshold elapsed -> release zombie lease, emit event, suggest 1s handover delay.
        now.set(now.get().plusSeconds(1));
        SyncCapacityException handedOver = assertThrows(SyncCapacityException.class,
                () -> coordinator.resume(control("SYNC_RESUME", null)));
        assertEquals(1L, handedOver.suggestedDelaySeconds());
        verify(runners).discardTornDown(eq(1L), contains("handover"));
        verify(service).appendEngineEvent(eq(1L), contains("SLOT_HANDOVER_RELEASED"), anyString());
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
    }

    @Test
    void resumeSkipsQuietlyWhenRuntimeIsAlreadyLeasedElsewhere() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.RESUMING, 0), task(SyncContractStatus.INCR_SYNCING, 1));
        doThrow(new SyncRuntimeLeasedException()).when(runners).prepareForResume(any(), anyString(), anyLong(),
                any(WorkerControlJob.class));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);

        // S2: recovery scan on another worker already resumed this task; ack without failing it.
        coordinator.resume(control("SYNC_RESUME", null));

        verify(runners, never()).abort(anyLong(), any());
        verify(runners, never()).resumePrepared(anyLong());
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
    }

    @Test
    void resumeStepsAsideWhenDesiredActionIsRestartFull() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.RESUMING, 0, "FLUSH", "RESTART_FULL"));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);

        // S6: stale SYNC_RESUME queued ahead of SYNC_RESTART_FULL must ack quietly.
        coordinator.resume(control("SYNC_RESUME", null));

        verify(runners, never()).prepareForResume(any(), anyString(), anyLong(), any(WorkerControlJob.class));
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
    }

    @Test
    void restartFullHandsOverLocalZombieImmediatelyWhenWorkerAtCapacity() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(service.get(1)).thenReturn(task(SyncContractStatus.RESUMING, 0, "FLUSH", "RESTART_FULL"));
        when(runners.managedRuntimeId(1)).thenReturn("previous");
        when(runners.resumableInPlace(1)).thenReturn(false);
        when(runners.atCapacity()).thenReturn(true);
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);

        SyncCapacityException handedOver = assertThrows(SyncCapacityException.class,
                () -> coordinator.restartFull(control("SYNC_RESTART_FULL", "epoch")));

        assertEquals(1L, handedOver.suggestedDelaySeconds());
        verify(runners).discardTornDown(eq(1L), contains("restart-full"));
        verify(service).appendEngineEvent(eq(1L), contains("SLOT_HANDOVER_RELEASED"), anyString());
        verify(runners, never()).abort(anyLong(), any());
        verify(runners, never()).prepare(any(), anyString(), anyLong(), any());
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
    }

    @Test
    void restartFullReusesSlotForPausedLiveRunnerEvenAtCapacity() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = preparedRunners();
        WorkerSyncTask task = task(SyncContractStatus.RESUMING, 0, "FLUSH", "RESTART_FULL");
        when(service.get(1)).thenReturn(task);
        when(runners.managedRuntimeId(1)).thenReturn("previous");
        when(runners.resumableInPlace(1)).thenReturn(true);
        when(runners.atCapacity()).thenReturn(true);
        stubFlush(service, resetter, flushedOk());
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.restartFull(control("SYNC_RESTART_FULL", "epoch"));

        InOrder order = inOrder(runners, resetter, service);
        order.verify(runners).abortPrepared(eq(1L), eq("previous"), any());
        order.verify(runners).prepare(eq(task), anyString(), eq(30L), any(WorkerControlJob.class));
        order.verify(resetter).flush(eq(22L), eq(0), any(), any());
        order.verify(service).startupTransition(eq(1L), eq(0L), eq(SyncContractStatus.FULL_SYNCING), eq("runtime"),
                anyString(), isNull(), anyString());
        order.verify(runners).start(1, "runtime");
    }

    @Test
    void startFailsClosedWithoutFlushingWhenPrecheckExpired() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        SyncReservedKeyJanitor janitor = mock(SyncReservedKeyJanitor.class);
        when(service.get(1)).thenReturn(task());
        when(service.isPrecheckExpired(1)).thenReturn(true);
        when(service.canTransitionTo(1, SyncContractStatus.FAILED)).thenReturn(true);
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                janitor, "test", 30);

        // S12: ack cleanly after transitioning to FAILED; never prepare or FLUSH target.
        coordinator.start(control("SYNC_START", "epoch"));

        verify(runners, never()).prepare(any(), anyString(), anyLong(), any());
        verifyNoInteractions(resetter);
        verify(service).failPendingStartup(eq(1L), eq(0L), anyString(), eq(control("SYNC_START", "epoch")),
                contains("precheck report expired"), contains("precheck expired"));
        verify(janitor).purgeIfTerminal(1);
    }

    @Test
    void startAtCapacityLeavesTaskStartingWithoutFailing() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        TargetResetter resetter = mock(TargetResetter.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(service.get(1)).thenReturn(task());
        doThrow(new SyncCapacityException()).when(runners).prepare(any(), anyString(), anyLong(),
                any(WorkerControlJob.class));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class), resetter, runners,
                mock(SyncReservedKeyJanitor.class), "test", 30);

        assertThrows(SyncCapacityException.class, () -> coordinator.start(control("SYNC_START", "epoch")));

        verify(runners, never()).abort(anyLong(), any());
        verifyNoInteractions(resetter);
        verify(service, never()).startupTransition(anyLong(), anyLong(), any(), any(), any(), any(), any());
    }

    @Test
    void limitsIsANoOpWhenTaskHasNoResumableRunnerHere() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(runners.resumableInPlace(1)).thenReturn(false);
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.limits(1);

        verify(runners, never()).updateLimits(any());
        verify(service, never()).get(anyLong());
    }

    @Test
    void recoverSkipsQuietlyOnCapacityOrLeasedWithoutEvents() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        WorkerSyncTask incr = task(SyncContractStatus.INCR_SYNCING, 1);
        when(service.get(1)).thenReturn(incr);
        doThrow(new SyncCapacityException()).doThrow(new SyncRuntimeLeasedException())
                .when(runners).prepareRecovery(eq(incr), anyString(), eq(30L));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), runners, mock(SyncReservedKeyJanitor.class), "test", 30);

        coordinator.recover(incr);
        coordinator.recover(incr);

        verify(runners, never()).abort(anyLong(), any());
        verify(service, never()).appendEngineEvent(anyLong(), anyString(), anyString());
    }

    @Test
    void waitEventsAreThrottledPerTaskAndKind() {
        WorkerSyncStatePort service = mock(WorkerSyncStatePort.class);
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-14T10:00:00Z"));
        var coordinator = new NativeSyncCoordinator(service, mock(SyncPrecheckExecutor.class),
                mock(TargetResetter.class), mock(NativeSyncRunnerManager.class),
                mock(SyncReservedKeyJanitor.class), "test", 30, 300, mutableClock(now));

        coordinator.recordWaitEventThrottled(1L, "WAITING_FOR_SLOT", "full");
        now.set(now.get().plusSeconds(30));
        coordinator.recordWaitEventThrottled(1L, "WAITING_FOR_SLOT", "full");
        now.set(now.get().plusSeconds(30));
        coordinator.recordWaitEventThrottled(1L, "WAITING_FOR_SLOT", "full");

        verify(service, times(2)).appendEngineEvent(eq(1L), contains("WAITING_FOR_SLOT"), anyString());
    }

    private static Clock mutableClock(AtomicReference<Instant> ref) {
        return new Clock() {
            @Override
            public java.time.ZoneId getZone() {
                return ZoneOffset.UTC;
            }

            @Override
            public Clock withZone(java.time.ZoneId zone) {
                return this;
            }

            @Override
            public Instant instant() {
                return ref.get();
            }
        };
    }

    private static NativeSyncRunnerManager preparedRunners() {
        NativeSyncRunnerManager runners = mock(NativeSyncRunnerManager.class);
        when(runners.prepare(any(), anyString(), anyLong(), any(WorkerControlJob.class))).thenReturn("runtime");
        when(runners.prepareStartingRecovery(any(), anyString(), anyLong())).thenReturn("runtime");
        when(runners.prepareRecovery(any(), anyString(), anyLong())).thenReturn("runtime");
        return runners;
    }

    private static void stubFlush(WorkerSyncStatePort service, TargetResetter resetter,
            List<TargetResetter.ResetResult> results) {
        when(service.beginTargetFlush(any(), anyString(), anyString())).thenReturn(true);
        doAnswer(call -> {
            Runnable checkLease = call.getArgument(2);
            Consumer<TargetResetter.ResetResult> recordResult = call.getArgument(3);
            for (var result : results) {
                checkLease.run();
                recordResult.accept(result);
            }
            return null;
        }).when(resetter).flush(eq(22L), eq(0), any(), any());
    }

    private static List<TargetResetter.ResetResult> flushedOk() {
        return List.of(new TargetResetter.ResetResult("target:6379", 0, true, null, Instant.now()));
    }

    private static WorkerSyncRuntime previousRuntime(String phase) {
        Instant now = Instant.now();
        return new WorkerSyncRuntime(1, "old-runtime", "old-worker", now.plusSeconds(20), 3, phase,
                now.minusSeconds(1), 0, 1L, now.minusSeconds(10), 0, null, null, now.minusSeconds(20), now);
    }

    private static WorkerSyncTask task() {
        return task(SyncContractStatus.STARTING, 0);
    }

    private static WorkerSyncTask task(SyncContractStatus status, long version) {
        return task(status, version, "FLUSH", "START");
    }

    private static WorkerSyncTask task(SyncContractStatus status, long version, String resetMode) {
        return task(status, version, resetMode, "START");
    }

    private static WorkerSyncTask task(SyncContractStatus status, long version, String resetMode,
            String desiredAction) {
        return task(status, version, resetMode, desiredAction, "epoch", 22, 0);
    }

    private static WorkerSyncTask task(SyncContractStatus status, long version, String resetMode,
            String desiredAction, String epoch, long targetId, int targetDb) {
        Instant now = Instant.now();
        return new WorkerSyncTask(1L, "SYNC-T", null, 11, targetId, "MIGRATION", "FULL_AND_INCREMENTAL",
                status, "NATIVE_JAVA", 0, targetDb, "[\"*\"]", "[]", "{}", resetMode, 50_000,
                100_000_000, 1024 * 1024, 4, 100, 100, "SPOOL", desiredAction, true, "ticket", null, epoch, null,
                null,
                version, now, now, null);
    }
}
