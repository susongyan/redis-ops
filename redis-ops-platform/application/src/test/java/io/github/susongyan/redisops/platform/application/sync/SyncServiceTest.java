package io.github.susongyan.redisops.platform.application.sync;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.platform.application.relation.ClusterRelationService;
import io.github.susongyan.redisops.platform.common.BusinessException;
import io.github.susongyan.redisops.platform.domain.asset.*;
import io.github.susongyan.redisops.platform.domain.audit.AuditRepository;
import io.github.susongyan.redisops.platform.domain.job.JobRepository;
import io.github.susongyan.redisops.platform.domain.relation.*;
import io.github.susongyan.redisops.platform.domain.sync.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SyncServiceTest {

    @Test
    void rejectsNullBlankAndOversizeUtf8RulesBeforePersistence() {
        for (String rule : new String[]{null, " ", "a".repeat(1025), "中".repeat(342)}) {
            Fixture fixture = new Fixture();
            when(fixture.clusters.findById(11)).thenReturn(Optional.of(cluster(11, ClusterMode.STANDALONE)));
            when(fixture.clusters.findById(22)).thenReturn(Optional.of(cluster(22, ClusterMode.STANDALONE)));
            BusinessException error = assertThrows(BusinessException.class,
                    () -> fixture.service.create(null, 11L, 22L, SyncPurpose.ADHOC,
                            SyncMode.FULL_AND_INCREMENTAL, 0, 0, java.util.Collections.singletonList(rule), List.of(),
                            null, null, null, null, null, "operator"));
            assertEquals("INVALID_ARGUMENT", error.code());
            verify(fixture.sync, never()).saveTask(any(), anyString(), anyString());
        }
    }

    @Test
    void workerAssignmentsUseOneBoundedBatchAndRejectInvalidIds() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findWorkerAssignments(List.of(1L, 2L))).thenReturn(List.of());
        assertEquals(List.of(), fixture.service.workerAssignments(List.of(1L, 2L, 1L)));
        verify(fixture.sync).findWorkerAssignments(List.of(1L, 2L));
        assertThrows(BusinessException.class, () -> fixture.service.workerAssignments(List.of()));
        assertThrows(BusinessException.class, () -> fixture.service.workerAssignments(List.of(-1L)));
        assertThrows(BusinessException.class,
                () -> fixture.service.workerAssignments(java.util.Collections.nCopies(101, 1L)));
    }

    @Test
    void spoolCleanupIsFlaggedOnlyForTerminalTasks() {
        Fixture fixture = new Fixture();
        for (SyncTaskStatus status : new SyncTaskStatus[]{SyncTaskStatus.FINISHED, SyncTaskStatus.CANCELLED,
                SyncTaskStatus.FAILED}) {
            when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(status)));
            fixture.service.requestSpoolCleanup(8, "operator");
        }
        verify(fixture.sync, times(3)).requestSpoolCleanup(8, "operator");

        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.INCR_SYNCING)));
        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.requestSpoolCleanup(8, "operator"));
        assertEquals("INVALID_ARGUMENT", error.code());
        verify(fixture.sync, times(3)).requestSpoolCleanup(8, "operator");
    }

    @Test
    void finishDrainsReceivedDataWithoutRequiringSourceFence() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.INCR_SYNCING)));
        when(fixture.sync.updateTask(any(), anyLong(), anyString(), anyString())).thenReturn(true);
        fixture.service.requestFinish(8, 2, false, null, "operator", "key");
        verify(fixture.sync).updateTask(argThat(t -> t.status() == SyncTaskStatus.STOPPING), eq(2L),
                eq("operator"), eq("received data drain requested"));
        verify(fixture.jobs).enqueue(eq("SYNC_FINISH"), eq(8L), contains("\"sourceWriteFenced\":false"),
                eq("sync:8:FINISH:key"));

        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.CAUGHT_UP)));
        fixture.service.requestFinish(8, 2, true, null, "operator", "legacy");
        verify(fixture.jobs).enqueue(eq("SYNC_FINISH"), eq(8L), contains("\"sourceWriteFenced\":true"),
                eq("sync:8:FINISH:legacy"));

        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.FULL_SYNCING)));
        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.requestFinish(8, 2, false, null, "operator", "key2"));
        assertEquals("INVALID_ARGUMENT", error.code());
    }

    @Test
    void startsControlledSwitchoverOnlyAfterStableRpo() {
        Fixture fixture = new Fixture();
        Instant now = Instant.now();
        ClusterRelation relation = fixture.relation(now);
        SyncTask task = fixture.caughtUpTask(now);
        when(fixture.relationService.get(3)).thenReturn(relation);
        when(fixture.sync.findLatestTask(3)).thenReturn(Optional.of(task));
        when(fixture.sync.findMetrics(8, 100)).thenReturn(List.of(
                metric(now.minusMillis(100), 2),
                metric(now.minusMillis(200), 3),
                metric(now.minusMillis(300), 4)));
        when(fixture.relations.update(any(), eq(4L))).thenReturn(true);
        when(fixture.sync.saveSwitchover(any())).thenAnswer(invocation -> {
            Switchover value = invocation.getArgument(0);
            return new Switchover(9L, value.relationId(), value.oldPrimaryClusterId(),
                    value.oldStandbyClusterId(), value.stoppedTaskId(), value.reverseTaskId(), value.status(),
                    value.operator(), value.sourceWriteFenced(), value.sourceFenceNote(), value.lastError(),
                    value.version(), value.createdAt(), value.updatedAt(), value.confirmedAt());
        });

        Switchover result = fixture.service.startSwitchover(3, "operator");

        assertEquals(SwitchoverStatus.WAITING_SOURCE_FENCE, result.status());
        assertFalse(result.sourceWriteFenced());
        ArgumentCaptor<ClusterRelation> switching = ArgumentCaptor.forClass(ClusterRelation.class);
        verify(fixture.relations).update(switching.capture(), eq(4L));
        assertEquals(RelationStatus.SWITCHING, switching.getValue().status());
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
    }

    @Test
    void rejectsSwitchoverWhenAnyRpoSampleIsStale() {
        Fixture fixture = new Fixture();
        Instant now = Instant.now();
        when(fixture.relationService.get(3)).thenReturn(fixture.relation(now));
        when(fixture.sync.findLatestTask(3)).thenReturn(Optional.of(fixture.caughtUpTask(now)));
        when(fixture.sync.findMetrics(8, 100)).thenReturn(List.of(
                metric(now.minusSeconds(6), 2),
                metric(now.minusMillis(200), 3),
                metric(now.minusMillis(300), 4)));

        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.startSwitchover(3, "operator"));

        assertEquals("INVALID_ARGUMENT", error.code());
        verify(fixture.relations, never()).update(any(), anyLong());
    }

    @Test
    void rejectsSwitchoverWhenSourceClockIsMoreThanTwoSecondsAhead() {
        Fixture fixture = new Fixture();
        Instant now = Instant.now();
        when(fixture.relationService.get(3)).thenReturn(fixture.relation(now));
        when(fixture.sync.findLatestTask(3)).thenReturn(Optional.of(fixture.caughtUpTask(now)));
        when(fixture.sync.findMetrics(8, 100)).thenReturn(List.of(
                metric(now.minusMillis(100), -3),
                metric(now.minusMillis(1100), 0),
                metric(now.minusMillis(2100), 0)));

        assertThrows(BusinessException.class,
                () -> fixture.service.startSwitchover(3, "operator"));
    }

    @Test
    void rejectsSwitchoverWhenThreeSamplesAreNotContinuous() {
        Fixture fixture = new Fixture();
        Instant now = Instant.now();
        when(fixture.relationService.get(3)).thenReturn(fixture.relation(now));
        when(fixture.sync.findLatestTask(3)).thenReturn(Optional.of(fixture.caughtUpTask(now)));
        when(fixture.sync.findMetrics(8, 100)).thenReturn(List.of(
                metric(now.minusMillis(100), 0),
                metric(now.minusMillis(1100), 0),
                metric(now.minusMillis(4100), 0)));

        assertThrows(BusinessException.class,
                () -> fixture.service.startSwitchover(3, "operator"));
    }

    @Test
    void updatesFullApplyTuningBeforeTaskStartsWithoutEnqueueingWorkerCommand() {
        Fixture fixture = new Fixture();
        SyncTask task = fixture.task(SyncTaskStatus.CREATED);
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(task));
        when(fixture.sync.updateTask(any(), eq(2L), eq("operator"), anyString())).thenReturn(true);

        fixture.service.updateLimits(8, 2, 60_000, 200 * 1024 * 1024L,
                60L * 1024 * 1024 * 1024, 8, 250, 400, null, "operator", "request-1");

        ArgumentCaptor<SyncTask> changed = ArgumentCaptor.forClass(SyncTask.class);
        verify(fixture.sync).updateTask(changed.capture(), eq(2L), eq("operator"), anyString());
        assertEquals(8, changed.getValue().fullApplyConcurrency());
        assertEquals(250, changed.getValue().fullApplyPipelineSize());
        assertEquals(400, changed.getValue().incrementalApplyPipelineSize());
        verify(fixture.jobs, never()).enqueue(anyString(), anyLong(), anyString(), anyString());
    }

    @Test
    void startsWithPreserveModeWithoutFlushConfirmation() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(unstarted(SyncTaskStatus.READY, "SPOOL")));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8, "PASSED",
                "{}", Instant.now(), Instant.now().plusSeconds(600))));
        when(fixture.sync.updateTask(any(), eq(2L), anyString(), anyString())).thenReturn(true);

        fixture.service.requestStart(8, 2, true, "fence-note", "PRESERVE", false, null, "operator", "request-1");

        ArgumentCaptor<SyncTask> saved = ArgumentCaptor.forClass(SyncTask.class);
        verify(fixture.sync).updateTask(saved.capture(), eq(2L), anyString(), anyString());
        assertEquals(SyncTaskStatus.STARTING, saved.getValue().status());
        assertEquals(SyncTask.RESET_MODE_PRESERVE, saved.getValue().resetMode());
        assertEquals("START", saved.getValue().desiredAction());
        verify(fixture.sync, never()).findWorkers(anyLong());
    }

    @Test
    void startKeepsWorkerAssignmentChosenAtPrecheck() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(
                Optional.of(unstarted(SyncTaskStatus.READY, "SPOOL").withAssignedWorker("worker-1")));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8, "PASSED",
                "{}", Instant.now(), Instant.now().plusSeconds(600))));
        when(fixture.sync.findWorker(eq("worker-1"), anyLong())).thenReturn(Optional.of(online("worker-1")));
        when(fixture.sync.updateTask(any(), eq(2L), anyString(), anyString())).thenReturn(true);

        fixture.service.requestStart(8, 2, true, "fence-note", "PRESERVE", false, null, "operator", "request-1");

        ArgumentCaptor<SyncTask> saved = ArgumentCaptor.forClass(SyncTask.class);
        verify(fixture.sync).updateTask(saved.capture(), eq(2L), anyString(), anyString());
        assertEquals("worker-1", saved.getValue().assignedWorker());
        verify(fixture.sync).findWorker(eq("worker-1"), anyLong());
        verify(fixture.sync, never()).findWorkers(anyLong());
    }

    @Test
    void startRejectsOfflinePrecheckAssignedWorker() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(
                Optional.of(unstarted(SyncTaskStatus.READY, "SPOOL").withAssignedWorker("worker-1")));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8, "PASSED",
                "{}", Instant.now(), Instant.now().plusSeconds(600))));
        when(fixture.sync.findWorker(eq("worker-1"), anyLong())).thenReturn(Optional.of(
                new SyncWorkerInstance("worker-1", "10.0.0.1", 15295, "0.1.0", Instant.now(),
                        Instant.now().minusSeconds(600), false, null, null, null, null)));

        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.requestStart(8, 2, true, "fence-note", "PRESERVE", false, null, false,
                        "operator", "request-1"));

        assertEquals("WORKER_UNAVAILABLE", error.code());
        assertTrue(error.getMessage().contains("clearWorkerAssignment=true"));
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
    }

    @Test
    void startRejectsUnregisteredPrecheckAssignedWorker() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(
                Optional.of(unstarted(SyncTaskStatus.READY, "SPOOL").withAssignedWorker("worker-gone")));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8, "PASSED",
                "{}", Instant.now(), Instant.now().plusSeconds(600))));
        when(fixture.sync.findWorker(eq("worker-gone"), anyLong())).thenReturn(Optional.empty());

        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.requestStart(8, 2, true, "fence-note", "PRESERVE", false, null, false,
                        "operator", "request-1"));

        assertEquals("WORKER_UNAVAILABLE", error.code());
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
    }

    @Test
    void startClearsPrecheckAssignmentWhenExplicitlyRequested() throws Exception {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(
                Optional.of(unstarted(SyncTaskStatus.READY, "SPOOL").withAssignedWorker("worker-1")));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8, "PASSED",
                "{}", Instant.now(), Instant.now().plusSeconds(600))));
        when(fixture.sync.updateTask(any(), eq(2L), anyString(), anyString())).thenReturn(true);

        fixture.service.requestStart(8, 2, true, "fence-note", "PRESERVE", false, null, true, "operator",
                "request-1");

        ArgumentCaptor<SyncTask> saved = ArgumentCaptor.forClass(SyncTask.class);
        ArgumentCaptor<String> message = ArgumentCaptor.forClass(String.class);
        verify(fixture.sync).updateTask(saved.capture(), eq(2L), anyString(), message.capture());
        assertNull(saved.getValue().assignedWorker());
        assertTrue(message.getValue().contains("cleared previous assigned worker worker-1"));
        var payload = new ObjectMapper().readTree(fixture.enqueuedPayload("SYNC_START", 8));
        assertEquals(4, payload.size());
        assertEquals(8, payload.path("taskId").longValue());
        verify(fixture.sync, never()).findWorkers(anyLong());
        assertEquals(saved.getValue().fullSyncEpoch(), payload.path("fullSyncEpoch").asText());
        assertEquals("PRESERVE", payload.path("resetMode").asText());
        assertTrue(payload.path("allowTargetFlush").isBoolean());
        assertFalse(payload.path("allowTargetFlush").booleanValue());
        verify(fixture.sync, never()).findWorker(anyString(), anyLong());
    }

    @Test
    void startRejectsBothWorkerInstanceAndClearFlag() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(
                Optional.of(unstarted(SyncTaskStatus.READY, "SPOOL").withAssignedWorker("worker-1")));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8, "PASSED",
                "{}", Instant.now(), Instant.now().plusSeconds(600))));

        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.requestStart(8, 2, true, "fence-note", "PRESERVE", false, "worker-2", true,
                        "operator", "request-1"));

        assertEquals("INVALID_ARGUMENT", error.code());
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
    }

    @Test
    void startReassignsToExplicitOnlineWorker() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(
                Optional.of(unstarted(SyncTaskStatus.READY, "SPOOL").withAssignedWorker("worker-1")));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8, "PASSED",
                "{}", Instant.now(), Instant.now().plusSeconds(600))));
        when(fixture.sync.updateTask(any(), eq(2L), anyString(), anyString())).thenReturn(true);
        when(fixture.sync.findWorker(eq("worker-2"), anyLong())).thenReturn(Optional.of(online("worker-2")));

        fixture.service.requestStart(8, 2, true, "fence-note", "PRESERVE", false, "worker-2", "operator",
                "request-1");

        ArgumentCaptor<SyncTask> saved = ArgumentCaptor.forClass(SyncTask.class);
        ArgumentCaptor<String> message = ArgumentCaptor.forClass(String.class);
        verify(fixture.sync).updateTask(saved.capture(), eq(2L), anyString(), message.capture());
        assertEquals("worker-2", saved.getValue().assignedWorker());
        assertTrue(message.getValue().contains("reassigned worker from worker-1 to worker-2"));
    }

    @ParameterizedTest
    @CsvSource({"cn-east,sh-idc-01", "cn-west,cd-idc-02", ","})
    void precheckHonorsManualAssignmentRegardlessOfReportedLocation(String region, String idc) {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.CREATED)));
        when(fixture.sync.updateTask(any(), eq(2L), anyString(), anyString())).thenReturn(true);
        when(fixture.sync.findWorker(eq("worker-1"), anyLong())).thenReturn(Optional.of(
                new SyncWorkerInstance("worker-1", "10.0.0.1", 19090, "0.1.0", Instant.now(), Instant.now(),
                        true, region, idc, null, null)));

        fixture.service.requestPrecheck(8, 2, "worker-1", "operator", "request-1");

        ArgumentCaptor<SyncTask> saved = ArgumentCaptor.forClass(SyncTask.class);
        verify(fixture.sync).updateTask(saved.capture(), eq(2L), anyString(), anyString());
        assertEquals("worker-1", saved.getValue().assignedWorker());
        verify(fixture.sync, never()).findWorkers(anyLong());
        assertEquals("{\"taskId\":8}", fixture.enqueuedPayload("SYNC_PRECHECK", 8));
    }

    @Test
    void precheckWithoutWorkerClearsAssignment() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(
                Optional.of(unstarted(SyncTaskStatus.READY, "SPOOL").withAssignedWorker("worker-1")));
        when(fixture.sync.updateTask(any(), eq(2L), anyString(), anyString())).thenReturn(true);

        fixture.service.requestPrecheck(8, 2, null, "operator", "request-1");

        ArgumentCaptor<SyncTask> saved = ArgumentCaptor.forClass(SyncTask.class);
        verify(fixture.sync).updateTask(saved.capture(), eq(2L), anyString(), anyString());
        assertNull(saved.getValue().assignedWorker());
        verify(fixture.sync, never()).findWorkers(anyLong());
        verify(fixture.sync, never()).findWorker(anyString(), anyLong());
        verifyNoInteractions(fixture.loads);
        assertEquals("{\"taskId\":8}", fixture.enqueuedPayload("SYNC_PRECHECK", 8));
    }

    @Test
    void precheckRejectsUnregisteredWorker() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.CREATED)));
        when(fixture.sync.findWorker(eq("ghost"), anyLong())).thenReturn(Optional.empty());

        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.requestPrecheck(8, 2, "ghost", "operator", "request-1"));

        assertEquals("WORKER_UNAVAILABLE", error.code());
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
    }

    @Test
    void precheckRejectsStaleWorkerHeartbeat() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.CREATED)));
        when(fixture.sync.findWorker(eq("worker-1"), anyLong())).thenReturn(Optional.of(
                new SyncWorkerInstance("worker-1", "10.0.0.1", 19090, "0.1.0", Instant.now(),
                        Instant.now().minusSeconds(600), false, "cn-east", "sh-idc-01", null, null)));

        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.requestPrecheck(8, 2, "worker-1", "operator", "request-1"));

        assertEquals("WORKER_UNAVAILABLE", error.code());
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
    }

    @Test
    void workerRegistryPreservesReportedLocationWithoutFilteringLegacyWorkers() {
        Fixture fixture = new Fixture();
        var located = new SyncWorkerInstance("worker-1", "10.0.0.1", 19090, "0.1.0", Instant.now(),
                Instant.now(), true, "cn-east", "sh-idc-01", null, null);
        var legacy = online("worker-2");
        when(fixture.sync.findWorkers(60)).thenReturn(List.of(located, legacy));

        assertEquals(List.of(located, legacy), fixture.service.workers());
        verifyNoInteractions(fixture.loads);
    }

    @Test
    void purgesRegistryRowsBeyondRetentionWindow() {
        Fixture fixture = new Fixture();
        when(fixture.sync.purgeOfflineWorkers(21600)).thenReturn(3);

        assertEquals(3, fixture.service.purgeOfflineWorkers());

        verify(fixture.sync).purgeOfflineWorkers(21600);
    }

    @Test
    void workerLoadPullsLiveSnapshotFromTheReportedAddress() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findWorker("worker-1", 60)).thenReturn(Optional.of(online("worker-1")));
        WorkerLoad snapshot = new WorkerLoad("worker-1", 12.5, 3.2, 1L << 20, 1L << 21, 8L << 30, 4L << 30,
                "/data/sync", 512L << 20, 9L << 30, 10L << 30);
        when(fixture.loads.fetch("10.0.0.1", 19090)).thenReturn(snapshot);

        assertEquals(snapshot, fixture.service.workerLoad("worker-1"));
    }

    @Test
    void workerLoadRejectedWhenAddressUnreported() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findWorker("worker-1", 60)).thenReturn(Optional.of(
                new SyncWorkerInstance("worker-1", null, null, "0.1.0", Instant.now(), Instant.now(), true, null,
                        null, null, null)));

        assertEquals("WORKER_ADDRESS_UNREPORTED",
                assertThrows(BusinessException.class, () -> fixture.service.workerLoad("worker-1")).code());
        verify(fixture.loads, never()).fetch(any(), anyInt());
    }

    @Test
    void workerLoadUnavailableWhenFetcherFails() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findWorker("worker-1", 60)).thenReturn(Optional.of(online("worker-1")));
        when(fixture.loads.fetch("10.0.0.1", 19090))
                .thenThrow(new IllegalStateException("worker unreachable: timeout"));

        assertEquals("WORKER_LOAD_UNAVAILABLE",
                assertThrows(BusinessException.class, () -> fixture.service.workerLoad("worker-1")).code());
    }

    @Test
    void runtimeRowStripsTheProcessUuidToTheStableInstanceName() {
        String owner = "local-sync-1b2c3d4e-0000-4000-8000-4d4f5e6a7b8c";
        assertEquals("local-sync", new SyncWorkerRuntimeRow(1, "T1", "FULL_SYNCING", owner, "FULL_SYNC", null,
                null, null, null).stableInstance());
        // A name without a trailing UUID (legacy or manual row) passes through untouched.
        assertEquals("legacy-worker", new SyncWorkerRuntimeRow(1, "T1", "FULL_SYNCING", "legacy-worker", null, null,
                null, null, null).stableInstance());
    }

    private static SyncWorkerInstance online(String name) {
        return new SyncWorkerInstance(name, "10.0.0.1", 19090, "0.1.0", Instant.now(), Instant.now(), true, null, null,
                null, null);
    }

    @Test
    void rejectsFlushModeWithoutFlushConfirmation() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(
                Optional.of(unstarted(SyncTaskStatus.READY, "SPOOL").withResetMode("FLUSH")));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8, "PASSED",
                "{}", Instant.now(), Instant.now().plusSeconds(600))));

        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.requestStart(8, 2, true, "fence-note", "FLUSH", false,
                        null, "operator", "request-1"));

        assertEquals("INVALID_ARGUMENT", error.code());
        assertTrue(error.getMessage().contains("allowTargetFlush"));
        verify(fixture.sync, never()).lockTargetAndFindFlushConflict(anyLong(), anyLong(), anyInt(), anyBoolean());
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
    }

    @ParameterizedTest
    @CsvSource({"FLUSH,,PRESERVE", "FLUSH,PRESERVE,PRESERVE", "PRESERVE,FLUSH,FLUSH"})
    void newRoundChecksTheRequestedPolicyAndCannotChangeItAtStart(String previous, String requested,
            String planned) {
        Fixture fixture = new Fixture();
        var failed = fixture.task(SyncTaskStatus.FAILED).withResetMode(previous);
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(failed));
        when(fixture.sync.updateTask(any(), anyLong(), anyString(), anyString())).thenReturn(true);
        fixture.service.requestPrecheck(8, 2, null, requested, "operator", "check");
        var captured = ArgumentCaptor.forClass(SyncTask.class);
        verify(fixture.sync).updateTask(captured.capture(), eq(2L), eq("operator"), anyString());
        var checking = captured.getValue();
        assertEquals(SyncTaskStatus.CHECKING, checking.status());
        assertEquals(planned, checking.resetMode());
        assertFalse(checking.writeFenced());
        assertEquals("{\"taskId\":8}", fixture.enqueuedPayload("SYNC_PRECHECK", 8));

        when(fixture.sync.findTask(8)).thenReturn(
                Optional.of(checking.withStatus(SyncTaskStatus.READY, null, null, null, null)));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8,
                "PASSED", "{}", Instant.now(), Instant.now().plusSeconds(600))));
        var mismatch = assertThrows(BusinessException.class, () -> fixture.service.requestStart(8, 4, true, null,
                previous, "FLUSH".equals(previous), null, false, "SYNC-X", "operator", "change"));
        assertTrue(mismatch.getMessage().contains("重新预检"));
        verify(fixture.jobs, never()).enqueue(eq("SYNC_START"), anyLong(), anyString(), anyString());

        boolean flush = "FLUSH".equals(planned);
        fixture.service.requestStart(8, 4, true, null, planned, flush, null, false, "SYNC-X", "operator", "start");
        verify(fixture.sync).updateTask(argThat(task -> task.status() == SyncTaskStatus.STARTING
                && planned.equals(task.resetMode())), eq(4L), eq("operator"), anyString());
        assertTrue(fixture.enqueuedPayload("SYNC_START", 8).contains("\"allowTargetFlush\":" + flush));
    }

    @ParameterizedTest
    @CsvSource({"START,READY,true", "START,READY,false", "RESUME,PAUSED,false", "RESUME,BLOCKED,false"})
    void rejectsTargetFlushConflictBeforeChangingTaskOrQueue(SyncAction action, SyncTaskStatus status, boolean flush) {
        Fixture fixture = new Fixture();
        SyncTask task = action == SyncAction.START ? unstarted(status, "SPOOL") : fixture.task(status);
        String mode = flush ? "FLUSH" : "PRESERVE";
        when(fixture.sync.findTask(8)).thenReturn(
                Optional.of(task.withResetMode(action == SyncAction.START ? mode : "FLUSH")));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8, "PASSED",
                "{}", Instant.now(), Instant.now().plusSeconds(600))));
        when(fixture.sync.lockTargetAndFindFlushConflict(8, 22, 0, flush)).thenReturn(Optional.of(99L));
        BusinessException error = assertThrows(BusinessException.class, () -> {
            switch (action) {
                case START -> fixture.service.requestStart(8, 2, true, "fenced", mode, flush, null, "op", "req");
                case RESUME -> fixture.service.requestResume(8, 2, "op", "req");
                default -> fail("unexpected action");
            }
        });

        assertEquals("RESOURCE_IN_USE", error.code());
        assertTrue(error.getMessage().contains("target cluster 22 DB 0"));
        assertTrue(error.getMessage().contains("sync task 99"));
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
        verifyNoInteractions(fixture.jobs);
    }

    @ParameterizedTest
    @CsvSource({"SPOOL,BLOCKED_REQUIRES_FULL_RESYNC", "MEMORY,BLOCKED_REQUIRES_FULL_RESYNC",
            "HYBRID,BLOCKED_REQUIRES_FULL_RESYNC", "SPOOL,BLOCKED_CLUSTER_TOPOLOGY_CHANGED"})
    void resumeAndLegacyRestartCannotBypassManualStart(String mode, String reason) {
        var fixture = new Fixture();
        var task = fixture.task(SyncTaskStatus.BLOCKED, mode)
                .withStatus(SyncTaskStatus.BLOCKED, null, reason, null, null);
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(task));
        assertThrows(BusinessException.class, () -> fixture.service.requestResume(8, 2, "operator", "key"));
        assertThrows(BusinessException.class, () -> fixture.service.requestRestartFull(8, 2, "FLUSH",
                true, true, null, "operator", "restart"));
        assertThrows(BusinessException.class, () -> fixture.service.requestStart(8, 2, true, null, "PRESERVE",
                false, null, false, "SYNC-X", "operator", "start"));
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(unstarted(SyncTaskStatus.BLOCKED, mode)));
        assertThrows(BusinessException.class, () -> fixture.service.requestResume(8, 2, "operator", "key"));
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
        verifyNoInteractions(fixture.jobs);
    }

    @ParameterizedTest
    @CsvSource({"SPOOL,PAUSED", "MEMORY,BLOCKED", "HYBRID,PAUSED", "HYBRID,BLOCKED"})
    void incrementalResumeKeepsEpochAndModeEvenDuringHybridRollBack(String mode, SyncTaskStatus status) {
        var fixture = new Fixture();
        var task = fixture.task(status, mode).withStatus(status, null,
                status == SyncTaskStatus.BLOCKED ? "BLOCKED_TARGET_UNREACHABLE" : null, null, null);
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(task));
        when(fixture.sync.updateTask(any(), eq(2L), anyString(), anyString())).thenReturn(true);
        fixture.service.requestResume(8, 2, "operator", "resume");
        verify(fixture.sync).updateTask(argThat(t -> t.status() == SyncTaskStatus.RESUMING
                && "RESUME".equals(t.desiredAction()) && mode.equals(t.bufferMode())
                && task.fullSyncEpoch().equals(t.fullSyncEpoch())), eq(2L), eq("operator"), anyString());
        assertEquals("{\"taskId\":8}", fixture.enqueuedPayload("SYNC_RESUME", 8));
    }

    @ParameterizedTest
    @CsvSource({"BLOCKED,SPOOL", "FAILED,MEMORY", "BLOCKED,HYBRID"})
    void onlyFreshPrecheckAndExplicitStartMayCreateNewEpoch(SyncTaskStatus status, String mode) {
        var fixture = new Fixture();
        var old = fixture.task(status, mode);
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(old));
        when(fixture.sync.updateTask(any(), anyLong(), anyString(), anyString())).thenReturn(true);
        fixture.service.requestPrecheck(8, 2, null, "operator", "check");
        verify(fixture.sync).updateTask(argThat(t -> t.status() == SyncTaskStatus.CHECKING
                && !t.writeFenced() && old.fullSyncEpoch().equals(t.fullSyncEpoch())),
                eq(2L), eq("operator"), anyString());
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.READY, mode)));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8,
                "PASSED", "{}", Instant.now().minusSeconds(601), Instant.now().plusSeconds(1))));
        assertThrows(BusinessException.class, () -> fixture.service.requestStart(8, 2, true, null,
                "PRESERVE", false, null, false, "SYNC-X", "operator", "stale"));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(2L, 8,
                "PASSED", "{}", Instant.now(), Instant.now().plusSeconds(600))));
        for (String taskNo : new String[]{null, "", "SYNC-Y"})
            assertThrows(BusinessException.class, () -> fixture.service.requestStart(8, 2, true, null,
                    "PRESERVE", false, null, false, taskNo, "operator", "missing"));
        assertThrows(BusinessException.class, () -> fixture.service.requestStart(8, 2, false, null,
                "PRESERVE", false, null, false, "SYNC-X", "operator", "unfenced"));
        assertThrows(BusinessException.class, () -> fixture.service.requestStart(8, 2, true, null,
                null, false, null, false, "SYNC-X", "operator", "unspecified"));
        assertThrows(BusinessException.class, () -> fixture.service.requestStart(8, 2, true, null,
                "FLUSH", false, null, false, "SYNC-X", "operator", "unconfirmed"));
        verify(fixture.jobs, never()).enqueue(eq("SYNC_START"), anyLong(), anyString(), anyString());
        fixture.service.requestStart(8, 2, true, null, "PRESERVE", false, null, false, "SYNC-X",
                "operator", "manual");
        verify(fixture.sync).updateTask(argThat(t -> t.status() == SyncTaskStatus.STARTING && t.writeFenced()
                && mode.equals(t.bufferMode()) && t.fullSyncEpoch() != null
                && !old.fullSyncEpoch().equals(t.fullSyncEpoch())), eq(2L), eq("operator"), anyString());
        assertFalse(fixture.enqueuedPayload("SYNC_START", 8).contains("SYNC-X"));
    }

    @Test
    void firstStartWithoutATaskNumberOrResetChoiceStillPreservesData() {
        var fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(unstarted(SyncTaskStatus.READY, "SPOOL")));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8, "PASSED",
                "{}", Instant.now(), Instant.now().plusSeconds(600))));
        when(fixture.sync.updateTask(any(), anyLong(), anyString(), anyString())).thenReturn(true);
        fixture.service.requestStart(8, 2, true, null, null, false, null, "operator", "first");
        verify(fixture.sync).updateTask(argThat(t -> t.status() == SyncTaskStatus.STARTING
                && "PRESERVE".equals(t.resetMode()) && t.fullSyncEpoch() != null),
                eq(2L), eq("operator"), anyString());
        assertTrue(fixture.enqueuedPayload("SYNC_START", 8).contains("\"allowTargetFlush\":false"));
    }

    @Test
    void manuallyConfirmedNewRoundStillGuardsTheReverseDirection() {
        var fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.READY)));
        when(fixture.sync.findLatestPrecheck(8)).thenReturn(Optional.of(new SyncPrecheckReport(1L, 8, "PASSED",
                "{}", Instant.now(), Instant.now().plusSeconds(600))));
        when(fixture.sync.findReverseActiveTaskId(11, 22)).thenReturn(Optional.of(99L));
        var error = assertThrows(BusinessException.class,
                () -> fixture.service.requestStart(8, 2, true, null, "PRESERVE", false, null, false,
                        "SYNC-X", "operator", "restart"));
        assertEquals("RESOURCE_IN_USE", error.code());
        verify(fixture.relations).lock(3L);
        verifyNoInteractions(fixture.jobs);
    }

    @Test
    void restartFullRejectsTasksThatAreNotBlocked() {
        Fixture fixture = new Fixture();
        for (SyncTaskStatus status : new SyncTaskStatus[]{SyncTaskStatus.READY, SyncTaskStatus.PAUSED,
                SyncTaskStatus.FULL_SYNCING, SyncTaskStatus.CAUGHT_UP, SyncTaskStatus.CANCELLED}) {
            when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(status)));
            BusinessException error = assertThrows(BusinessException.class,
                    () -> fixture.service.requestRestartFull(8, 2, "PRESERVE", false, null, null, "operator",
                            "request-1"));
            assertEquals("INVALID_ARGUMENT", error.code());
        }
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
        verify(fixture.jobs, never()).enqueue(anyString(), anyLong(), anyString(), anyString());
    }

    @Test
    void restartFullRejectsFlushWithoutTargetFlushAuthorization() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.BLOCKED)
                .withStatus(SyncTaskStatus.BLOCKED, null, "BLOCKED_REQUIRES_FULL_RESYNC", null, null)));

        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.requestRestartFull(8, 2, "FLUSH", false, null, null, "operator",
                        "request-1"));

        assertEquals("INVALID_ARGUMENT", error.code());
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
        verify(fixture.jobs, never()).enqueue(anyString(), anyLong(), anyString(), anyString());
    }

    @Test
    void rejectsFullApplyTuningAfterTaskStarts() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.FULL_SYNCING)));

        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.updateLimits(8, 2, 50_000, 100 * 1024 * 1024L,
                        50L * 1024 * 1024 * 1024, 8, 100, null, null, "operator", "request-1"));

        assertEquals("INVALID_ARGUMENT", error.code());
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
    }

    @ParameterizedTest
    @CsvSource({"0,0", "0,1048576", "50000,0"})
    void explicitZeroDisablesOnlyTheRequestedRate(long ops, long bytes) {
        var fixture = new Fixture();
        when(fixture.clusters.findById(11)).thenReturn(Optional.of(cluster(11, ClusterMode.STANDALONE)));
        when(fixture.clusters.findById(22)).thenReturn(Optional.of(cluster(22, ClusterMode.STANDALONE)));
        var task = fixture.task(SyncTaskStatus.CAUGHT_UP);
        when(fixture.sync.saveTask(any(), anyString(), anyString())).thenReturn(task);
        fixture.service.create(null, 11L, 22L, SyncPurpose.ADHOC, SyncMode.FULL_AND_INCREMENTAL, 0, 0,
                List.of("biz:*"), List.of(), ops, bytes, null, null, null, null, false, true, java.util.Set.of(), "v3",
                "operator");
        var saved = ArgumentCaptor.forClass(SyncTask.class);
        verify(fixture.sync).saveTask(saved.capture(), eq("operator"), anyString());
        assertEquals(ops, saved.getValue().rateLimitOps());
        assertEquals(bytes, saved.getValue().bandwidthLimitBytesPerSecond());
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(task));
        when(fixture.sync.updateTask(any(), eq(2L), eq("operator"), anyString())).thenReturn(true);
        fixture.service.updateLimits(8, 2, ops, bytes, task.spoolLimitBytes(), null, null, null, null, "operator",
                "update");
        verify(fixture.sync).updateTask(saved.capture(), eq(2L), eq("operator"), anyString());
        assertEquals(ops, saved.getValue().rateLimitOps());
        assertEquals(bytes, saved.getValue().bandwidthLimitBytesPerSecond());
        assertThrows(BusinessException.class, () -> fixture.service.updateLimits(8, 2, -1, bytes,
                task.spoolLimitBytes(), null, null, null, null, "operator", "negative"));
        assertThrows(BusinessException.class, () -> fixture.service.updateLimits(8, 2, ops, -1, task.spoolLimitBytes(),
                null, null, null, null, "operator", "negative"));
    }

    @Test
    void applyPipelineSizesDefaultTo1000AndRejectValuesOutOfRange() {
        Fixture fixture = new Fixture();
        when(fixture.clusters.findById(11)).thenReturn(Optional.of(cluster(11, ClusterMode.STANDALONE)));
        when(fixture.clusters.findById(22)).thenReturn(Optional.of(cluster(22, ClusterMode.STANDALONE)));
        when(fixture.sync.saveTask(any(), anyString(), anyString()))
                .thenReturn(fixture.task(SyncTaskStatus.CREATED));

        for (Integer requested : new Integer[]{null, 1, 500, 10_000}) {
            fixture.service.create(null, 11L, 22L, SyncPurpose.ADHOC, SyncMode.FULL_AND_INCREMENTAL, 0, 0,
                    List.of("biz:*"), List.of(), null, null, null, null, null, requested, false, true,
                    java.util.Set.of(), "v3", "operator");
            ArgumentCaptor<SyncTask> saved = ArgumentCaptor.forClass(SyncTask.class);
            verify(fixture.sync, atLeastOnce()).saveTask(saved.capture(), eq("operator"), anyString());
            // Neither size is named: both apply pipelines take the default of 1000 (V49 column defaults).
            assertEquals(requested == null ? 1000 : requested,
                    saved.getValue().incrementalApplyPipelineSize());
            assertEquals(1000, saved.getValue().fullApplyPipelineSize());
        }

        for (int requested : new int[]{0, 10_001}) {
            BusinessException error = assertThrows(BusinessException.class,
                    () -> fixture.service.create(null, 11L, 22L, SyncPurpose.ADHOC,
                            SyncMode.FULL_AND_INCREMENTAL, 0, 0, List.of("biz:*"), List.of(),
                            null, null, null, null, null, requested, false, true, java.util.Set.of(), "v3",
                            "operator"));
            assertEquals("INVALID_ARGUMENT", error.code());
        }
    }

    @ParameterizedTest
    @CsvSource({"CHECKING,PRECHECK", "STARTING,START", "RESUMING,RESUME", "RESUMING,RESTART_FULL",
            "PAUSING,PAUSE", "STOPPING,FINISH"})
    void changingLimitsKeepsThePendingAction(SyncTaskStatus status, SyncAction action) {
        Fixture fixture = new Fixture();
        var task = fixture.task(status).withStatus(status, action.name(), null, null, null);
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(task));
        when(fixture.sync.updateTask(any(), eq(2L), eq("operator"), anyString())).thenReturn(true);

        fixture.service.updateLimits(8, 2, 60_000, task.bandwidthLimitBytesPerSecond(), task.spoolLimitBytes(),
                null, null, null, null, "operator", "request-1");

        var changed = ArgumentCaptor.forClass(SyncTask.class);
        verify(fixture.sync).updateTask(changed.capture(), eq(2L), eq("operator"), anyString());
        assertEquals(status, changed.getValue().status());
        assertEquals(action.name(), changed.getValue().desiredAction());
        assertEquals(task.fullSyncEpoch(), changed.getValue().fullSyncEpoch());
        assertEquals(60_000, changed.getValue().rateLimitOps());
        if (status == SyncTaskStatus.CHECKING)
            verifyNoInteractions(fixture.jobs);
        else
            verify(fixture.jobs).enqueue(eq("SYNC_RATE_LIMIT"), eq(8L), anyString(), eq("sync:8:RATE_LIMIT:request-1"));
    }

    @Test
    void incrementalPipelineSizeChangesWhileTheTaskRunsAndReachesTheWorker() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.INCR_SYNCING)));
        when(fixture.sync.updateTask(any(), eq(2L), eq("operator"), anyString())).thenReturn(true);

        fixture.service.updateLimits(8, 2, 50_000, 100 * 1024 * 1024L, 50L * 1024 * 1024 * 1024,
                null, null, 400, null, "operator", "request-1");

        // Unlike the full-apply tuning, the incremental size is read from the row on every batch,
        // so a running task takes the new value and the worker is told to reload the row.
        ArgumentCaptor<SyncTask> changed = ArgumentCaptor.forClass(SyncTask.class);
        verify(fixture.sync).updateTask(changed.capture(), eq(2L), eq("operator"), anyString());
        assertEquals(400, changed.getValue().incrementalApplyPipelineSize());
        assertEquals(4, changed.getValue().fullApplyConcurrency());
        assertEquals(100, changed.getValue().fullApplyPipelineSize());
        assertEquals("RATE_LIMIT", changed.getValue().desiredAction());
        verify(fixture.jobs).enqueue(eq("SYNC_RATE_LIMIT"), eq(8L), contains("\"incrementalApplyPipelineSize\":400"),
                eq("sync:8:RATE_LIMIT:request-1"));
    }

    @Test
    void bufferModeDefaultsToSpoolAndTakesAllEnabledModesOnCreate() {
        for (String requested : new String[]{null, "SPOOL", " memory ", "hybrid"}) {
            Fixture fixture = new Fixture(true);
            assertEquals(List.of("SPOOL", "MEMORY", "HYBRID"), fixture.service.selectableBufferModes());
            when(fixture.clusters.findById(11)).thenReturn(Optional.of(cluster(11, ClusterMode.STANDALONE)));
            when(fixture.clusters.findById(22)).thenReturn(Optional.of(cluster(22, ClusterMode.STANDALONE)));
            when(fixture.sync.saveTask(any(), anyString(), anyString()))
                    .thenReturn(fixture.task(SyncTaskStatus.CREATED));
            fixture.service.create(null, 11L, 22L, SyncPurpose.ADHOC, SyncMode.FULL_AND_INCREMENTAL, 0, 0,
                    List.of("biz:*"), List.of(), null, null, null, null, null, null, requested, false, true,
                    java.util.Set.of(), "v3", "operator");
            ArgumentCaptor<SyncTask> saved = ArgumentCaptor.forClass(SyncTask.class);
            verify(fixture.sync).saveTask(saved.capture(), eq("operator"), anyString());
            assertEquals(requested == null ? "SPOOL" : requested.trim().toUpperCase(java.util.Locale.ROOT),
                    saved.getValue().bufferMode());
        }
        Fixture fixture = new Fixture();
        when(fixture.clusters.findById(11)).thenReturn(Optional.of(cluster(11, ClusterMode.STANDALONE)));
        when(fixture.clusters.findById(22)).thenReturn(Optional.of(cluster(22, ClusterMode.STANDALONE)));
        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.create(null, 11L, 22L, SyncPurpose.ADHOC, SyncMode.FULL_AND_INCREMENTAL, 0, 0,
                        List.of("biz:*"), List.of(), null, null, null, null, null, null, "DISK", false, true,
                        java.util.Set.of(), "v3", "operator"));
        assertEquals("INVALID_ARGUMENT", error.code());
        verify(fixture.sync, never()).saveTask(any(), anyString(), anyString());
    }

    @Test
    void rolloutGateRejectsNewHybridButKeepsExistingModesReadableAndTunable() {
        var fixture = new Fixture();
        assertEquals(List.of("SPOOL", "MEMORY"), fixture.service.selectableBufferModes());
        when(fixture.clusters.findById(11)).thenReturn(Optional.of(cluster(11, ClusterMode.STANDALONE)));
        when(fixture.clusters.findById(22)).thenReturn(Optional.of(cluster(22, ClusterMode.STANDALONE)));
        assertThrows(BusinessException.class, () -> fixture.service.create(null, 11L, 22L, SyncPurpose.ADHOC,
                SyncMode.FULL_AND_INCREMENTAL, 0, 0, List.of("biz:*"), List.of(), null, null, null, null, null,
                null, "hybrid", false, true, java.util.Set.of(), "v3", "operator"));
        verify(fixture.sync, never()).saveTask(any(), anyString(), anyString());
        var hybrid = unstarted(SyncTaskStatus.CREATED, "HYBRID");
        var spool = unstarted(SyncTaskStatus.CREATED, "SPOOL");
        var memory = unstarted(SyncTaskStatus.CREATED, "MEMORY");
        when(fixture.sync.findTasks(null)).thenReturn(List.of(hybrid, spool, memory));
        assertEquals(List.of(hybrid, spool, memory), fixture.service.list(null));
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(spool));
        assertThrows(BusinessException.class, () -> fixture.service.updateLimits(8, 2, 10, 20, 30,
                null, null, null, "HYBRID", "operator", "change"));
        verify(fixture.sync, never()).updateTask(any(), anyLong(), anyString(), anyString());
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(hybrid));
        when(fixture.sync.updateTask(any(), eq(2L), anyString(), anyString())).thenReturn(true);
        for (String mode : new String[]{null, "HYBRID"})
            fixture.service.updateLimits(8, 2, 10, 20, 30, null, null, null, mode, "operator", "limits");
        verify(fixture.sync, times(2)).updateTask(argThat(t -> t.bufferMode().equals("HYBRID")),
                eq(2L), eq("operator"), anyString());
    }

    @Test
    void hybridSelectionIsAuditedAndLockedByPrecheckOrExistingEpoch() {
        var fixture = new Fixture(true);
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(unstarted(SyncTaskStatus.CREATED, "SPOOL")));
        when(fixture.sync.updateTask(any(), eq(2L), anyString(), anyString())).thenReturn(true);
        fixture.service.updateLimits(8, 2, 10, 20, 30, null, null, null, "HYBRID", "operator", "change");
        verify(fixture.audits).append(eq("operator"), eq("SYNC_TASK_CREATED"), eq("SYNC_TASK"), eq("8"),
                eq("SUCCESS"), argThat(s -> s.contains("同步缓冲模式") && s.contains("HYBRID")));
        for (var locked : List.of(unstarted(SyncTaskStatus.CHECKING, "SPOOL"),
                unstarted(SyncTaskStatus.READY, "SPOOL"), fixture.task(SyncTaskStatus.FAILED))) {
            when(fixture.sync.findTask(8)).thenReturn(Optional.of(locked));
            assertThrows(BusinessException.class, () -> fixture.service.updateLimits(8, 2, 10, 20, 30,
                    null, null, null, "HYBRID", "operator", "change"));
        }
        verify(fixture.sync).updateTask(any(), eq(2L), anyString(), anyString());
    }

    @Test
    void bufferModeChangesOnlyBeforeThePrecheck() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(unstarted(SyncTaskStatus.CREATED, "SPOOL")));
        when(fixture.sync.updateTask(any(), eq(2L), eq("operator"), anyString())).thenReturn(true);
        fixture.service.updateLimits(8, 2, 50_000, 100 * 1024 * 1024L, 50L * 1024 * 1024 * 1024,
                null, null, null, "MEMORY", "operator", "request-1");
        ArgumentCaptor<SyncTask> changed = ArgumentCaptor.forClass(SyncTask.class);
        verify(fixture.sync).updateTask(changed.capture(), eq(2L), eq("operator"), anyString());
        assertEquals("MEMORY", changed.getValue().bufferMode());
        verify(fixture.jobs, never()).enqueue(anyString(), anyLong(), anyString(), anyString());

        // Back again, still before the precheck; the same value is no change at all.
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(unstarted(SyncTaskStatus.CREATED, "MEMORY")));
        fixture.service.updateLimits(8, 2, 50_000, 100 * 1024 * 1024L, 50L * 1024 * 1024 * 1024,
                null, null, null, "SPOOL", "operator", "request-2");
        verify(fixture.sync, times(2)).updateTask(changed.capture(), eq(2L), eq("operator"), anyString());
        assertEquals("SPOOL", changed.getValue().bufferMode());

        // After the precheck, in either state it leaves, and after a start: refused, nothing written.
        for (SyncTask old : new SyncTask[]{
                unstarted(SyncTaskStatus.CHECKING, "SPOOL"), unstarted(SyncTaskStatus.READY, "SPOOL"),
                fixture.task(SyncTaskStatus.CREATED), fixture.task(SyncTaskStatus.PAUSED),
                fixture.task(SyncTaskStatus.INCR_SYNCING)}) {
            when(fixture.sync.findTask(8)).thenReturn(Optional.of(old));
            BusinessException error = assertThrows(BusinessException.class,
                    () -> fixture.service.updateLimits(8, 2, 50_000, 100 * 1024 * 1024L,
                            50L * 1024 * 1024 * 1024, null, null, null, "MEMORY", "operator", "request-3"));
            assertEquals("INVALID_ARGUMENT", error.code());
        }
        BusinessException unknown = assertThrows(BusinessException.class,
                () -> fixture.service.updateLimits(8, 2, 50_000, 100 * 1024 * 1024L,
                        50L * 1024 * 1024 * 1024, null, null, null, "DISK", "operator", "request-4"));
        assertEquals("INVALID_ARGUMENT", unknown.code());
        verify(fixture.sync, times(2)).updateTask(any(), anyLong(), anyString(), anyString());
    }

    /** ADR-055: a limit change or a state change of a running MEMORY task leaves the mode alone. */
    @Test
    void aRunningTaskKeepsItsBufferModeAcrossLimitAndStateChanges() {
        Fixture fixture = new Fixture();
        when(fixture.sync.findTask(8)).thenReturn(Optional.of(fixture.task(SyncTaskStatus.CAUGHT_UP, "MEMORY")));
        when(fixture.sync.updateTask(any(), eq(2L), eq("operator"), anyString())).thenReturn(true);
        when(fixture.sync.updateTask(any(), eq(2L), eq("worker"), anyString())).thenReturn(true);
        fixture.service.updateLimits(8, 2, 60_000, 100 * 1024 * 1024L, 50L * 1024 * 1024 * 1024,
                null, null, null, null, "operator", "request-1");
        ArgumentCaptor<SyncTask> changed = ArgumentCaptor.forClass(SyncTask.class);
        verify(fixture.sync).updateTask(changed.capture(), eq(2L), eq("operator"), anyString());
        assertEquals("MEMORY", changed.getValue().bufferMode());
        assertEquals(60_000, changed.getValue().rateLimitOps());

        fixture.service.engineTransition(8, 2, SyncTaskStatus.INCR_SYNCING, 7L, null, null, "rpo 7", "worker");
        verify(fixture.sync).updateTask(changed.capture(), eq(2L), eq("worker"), anyString());
        assertEquals("MEMORY", changed.getValue().bufferMode());
        assertEquals(7L, changed.getValue().lastRpoSeconds());
    }

    /** A task that never started: no epoch, whatever its status - the fixture's own always has one. */
    private static SyncTask unstarted(SyncTaskStatus status, String bufferMode) {
        Instant now = Instant.now();
        return new SyncTask(8L, "SYNC-X", 3L, 11, 22, SyncPurpose.DISASTER_RECOVERY,
                SyncMode.FULL_AND_INCREMENTAL, status, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]",
                "{\"allowDestructiveCommands\":false,\"allowSafeSplit\":true,\"additionalBlockedCommands\":[],"
                        + "\"policyVersion\":\"v3\"}",
                "PRESERVE", 50_000, 100 * 1024 * 1024L, 50L * 1024 * 1024 * 1024, 4, 100, 100, bufferMode, null,
                true, "initial fence", null, null, null, null, null, 2, now, now, null);
    }

    @Test
    void savesExplicitPolicyVersionWithoutUpgradingLegacyRequests() throws Exception {
        for (String version : new String[]{null, "v1", "v2", "v3"}) {
            Fixture fixture = new Fixture();
            when(fixture.clusters.findById(11)).thenReturn(Optional.of(cluster(11, ClusterMode.STANDALONE)));
            when(fixture.clusters.findById(22)).thenReturn(Optional.of(cluster(22, ClusterMode.STANDALONE)));
            when(fixture.sync.saveTask(any(), anyString(), anyString()))
                    .thenReturn(fixture.task(SyncTaskStatus.CREATED));
            fixture.service.create(null, 11L, 22L, SyncPurpose.ADHOC,
                    SyncMode.FULL_AND_INCREMENTAL, 0, 0, List.of("biz:*"), List.of(),
                    null, null, null, null, null, false, true, java.util.Set.of(), version, "operator");
            ArgumentCaptor<SyncTask> saved = ArgumentCaptor.forClass(SyncTask.class);
            verify(fixture.sync).saveTask(saved.capture(), eq("operator"), anyString());
            assertEquals(version == null ? "v3" : version,
                    new ObjectMapper().readTree(saved.getValue().commandPolicyJson()).get("policyVersion").asText());
        }
    }

    @Test
    void rejectsDbSelectionForCluster() {
        Fixture fixture = new Fixture();
        when(fixture.clusters.findById(11)).thenReturn(Optional.of(cluster(11, ClusterMode.CLUSTER)));
        when(fixture.clusters.findById(22)).thenReturn(Optional.of(cluster(22, ClusterMode.SENTINEL)));

        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.create(null, 11L, 22L, SyncPurpose.ADHOC,
                        SyncMode.FULL_AND_INCREMENTAL, 1, 0, null, null,
                        null, null, null, null, null, "operator"));

        assertEquals("INVALID_ARGUMENT", error.code());
        verify(fixture.sync, never()).saveTask(any(), anyString(), anyString());
    }

    @Test
    void requiresDbSelectionForStandalone() {
        Fixture fixture = new Fixture();
        when(fixture.clusters.findById(11)).thenReturn(Optional.of(cluster(11, ClusterMode.STANDALONE)));
        when(fixture.clusters.findById(22)).thenReturn(Optional.of(cluster(22, ClusterMode.CLUSTER)));

        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.create(null, 11L, 22L, SyncPurpose.ADHOC,
                        SyncMode.FULL_AND_INCREMENTAL, null, 0, null, null,
                        null, null, null, null, null, "operator"));

        assertEquals("INVALID_ARGUMENT", error.code());
        verify(fixture.sync, never()).saveTask(any(), anyString(), anyString());
    }

    @Test
    void requiresDbSelectionForSentinel() {
        Fixture fixture = new Fixture();
        when(fixture.clusters.findById(11)).thenReturn(Optional.of(cluster(11, ClusterMode.SENTINEL)));
        when(fixture.clusters.findById(22)).thenReturn(Optional.of(cluster(22, ClusterMode.CLUSTER)));

        BusinessException error = assertThrows(BusinessException.class,
                () -> fixture.service.create(null, 11L, 22L, SyncPurpose.ADHOC,
                        SyncMode.FULL_AND_INCREMENTAL, null, 0, null, null,
                        null, null, null, null, null, "operator"));

        assertEquals("INVALID_ARGUMENT", error.code());
        verify(fixture.sync, never()).saveTask(any(), anyString(), anyString());
    }

    private static SyncMetricSnapshot metric(Instant collectedAt, long lag) {
        return new SyncMetricSnapshot(null, 8, "source-master-1", lag, lag, 0, 0, 100, 100, 0L,
                "TIMESTAMP_HEARTBEAT", "HIGH", collectedAt);
    }

    private static RedisCluster cluster(long id, ClusterMode mode) {
        Instant now = Instant.now();
        return new RedisCluster(id, "cluster-" + id, "prod", null, "owner", null, null,
                mode, "7.4", "127.0.0.1:6379", 1L, ClusterStatus.ACTIVE, 0, now, now);
    }

    @Test
    void rejectsCreateWhenReverseDirectionTaskIsActive() {
        Fixture fixture = new Fixture();
        when(fixture.relationService.get(3L)).thenReturn(fixture.relation(Instant.now()));
        when(fixture.sync.findReverseActiveTaskId(11L, 22L)).thenReturn(Optional.of(99L));
        BusinessException e = assertThrows(BusinessException.class,
                () -> fixture.service.create(3L, null, null, SyncPurpose.DISASTER_RECOVERY, null,
                        null, null, null, null, null, null, null, null, null, null, null, null, "tester"));
        assertEquals("RESOURCE_IN_USE", e.code());
        assertTrue(e.getMessage().contains("99"));
        verify(fixture.sync, never()).saveTask(any(), anyString(), anyString());
    }

    private static final class Fixture {
        private final SyncRepository sync = mock(SyncRepository.class);
        private final ClusterRelationRepository relations = mock(ClusterRelationRepository.class);
        private final ClusterRelationService relationService = mock(ClusterRelationService.class);
        private final ClusterRepository clusters = mock(ClusterRepository.class);
        private final JobRepository jobs = mock(JobRepository.class);
        private final AuditRepository audits = mock(AuditRepository.class);
        private final WorkerLoadPort loads = mock(WorkerLoadPort.class);
        private final SyncService service;
        private Fixture() {
            this(false);
        }
        private Fixture(boolean hybridEnabled) {
            service = new SyncService(sync, relations, relationService, clusters, jobs, audits,
                    new ObjectMapper(), 60, 21600, loads, hybridEnabled);
            // 单向守卫:无反向活态任务;关系行锁返回任一关系(守卫只做存在性与反向检查)
            lenient().when(sync.findReverseActiveTaskId(anyLong(), anyLong())).thenReturn(Optional.empty());
            lenient().when(relations.lock(3L)).thenReturn(Optional.of(relation(Instant.now())));
        }

        private String enqueuedPayload(String jobType, long taskId) {
            var payload = ArgumentCaptor.forClass(String.class);
            verify(jobs).enqueue(eq(jobType), eq(taskId), payload.capture(), anyString());
            return payload.getValue();
        }

        private ClusterRelation relation(Instant now) {
            return new ClusterRelation(3L, "dr", RelationType.DISASTER_RECOVERY, 11, 22,
                    RelationStatus.ACTIVE, 30, null, 4, now, now, ActiveSide.PRIMARY, null);
        }

        private SyncTask caughtUpTask(Instant now) {
            return task(SyncTaskStatus.CAUGHT_UP);
        }

        /** The started task as the fixture sees it, with the buffer {@code bufferMode} (ADR-055). */
        private SyncTask task(SyncTaskStatus status, String bufferMode) {
            Instant now = Instant.now();
            return new SyncTask(8L, "SYNC-X", 3L, 11, 22, SyncPurpose.DISASTER_RECOVERY,
                    SyncMode.FULL_AND_INCREMENTAL, status, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]",
                    "{\"allowDestructiveCommands\":false,\"allowSafeSplit\":true,\"additionalBlockedCommands\":[],"
                            + "\"policyVersion\":\"v3\"}",
                    "PRESERVE", 50_000, 100 * 1024 * 1024L, 50L * 1024 * 1024 * 1024, 4, 100, 100, bufferMode,
                    null, true, "initial fence", null, null, "epoch", 2L, null, 2, now, now, null);
        }

        private SyncTask task(SyncTaskStatus status) {
            Instant now = Instant.now();
            return new SyncTask(8L, "SYNC-X", 3L, 11, 22, SyncPurpose.DISASTER_RECOVERY,
                    SyncMode.FULL_AND_INCREMENTAL, status, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]",
                    50_000, 100 * 1024 * 1024L, 50L * 1024 * 1024 * 1024, 4, 100, 100, null, true,
                    "initial fence", null,
                    "epoch", 2L, null, 2, now, now, null);
        }
    }
}
