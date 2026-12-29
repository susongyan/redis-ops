package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerRuntimeObservation;
import io.github.susongyan.redisops.worker.domain.WorkerSyncChannelCheckpoint;
import io.github.susongyan.redisops.worker.domain.WorkerSyncPrecheckReport;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.runtime.SyncRuntimeLeasedException;
import io.github.susongyan.redisops.worker.runtime.WorkerControlJob;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

class WorkerMyBatisSyncRepositoryTest {
    @Test
    void onlyTheCurrentResumeDispatchCanReportPreparationBlocked() {
        var job = new WorkerControlJob(41, "SYNC_RESUME", 7, "token", "epoch");
        when(mapper.lockRuntimeClaim(7, "owner", job)).thenReturn(7L);
        when(mapper.pendingStartupVersion(7, 3, "owner", job)).thenReturn(null, 3L);
        when(mapper.findTask(7)).thenReturn(task(SyncContractStatus.RESUMING, 3));
        when(mapper.transitionTask(7, 3, "BLOCKED", null, "BLOCKED_RESUME_PRECHECK", "unavailable"))
                .thenReturn(1);
        assertThatThrownBy(() -> repository.blockPendingResume(7, 3, "owner", job, "BLOCKED_RESUME_PRECHECK",
                "unavailable")).isInstanceOf(SyncRuntimeLeasedException.class);
        verify(mapper, never()).transitionTask(anyLong(), anyLong(), anyString(), any(), any(), any());
        repository.blockPendingResume(7, 3, "owner", job, "BLOCKED_RESUME_PRECHECK", "unavailable");
        verify(mapper).transitionTask(7, 3, "BLOCKED", null, "BLOCKED_RESUME_PRECHECK", "unavailable");
    }

    @Test
    void clusterObservationsAreReadFromTheLatestStartAndUpdatedOnlyByItsLiveGeneration() {
        var observation = new WorkerSyncChannelCheckpoint(7, "master-a", "a:6379", "[\"0-9\"]", "id",
                123, 120, "RUNNING", null, Instant.now());
        repository.upsertChannel(observation, "epoch", 3);
        verify(mapper).upsertOwnedChannel(observation, "epoch", 3);
        verify(mapper, never()).upsertChannel(any());
        when(mapper.sourceChannels(7)).thenReturn(java.util.List.of(observation));
        assertThat(repository.sourceChannels(7)).containsExactly(observation);
        var configuration = new org.apache.ibatis.session.Configuration();
        configuration.addMapper(WorkerSyncMapper.class);
        var read = configuration.getMappedStatement(WorkerSyncMapper.class.getName() + ".sourceChannels")
                .getBoundSql(java.util.Map.of("taskId", 7L));
        assertThat(read.getSql()).contains("c.task_id=?", "c.updated_at>=(SELECT MAX(e.created_at)",
                "e.to_status='STARTING'", "e.from_status<>e.to_status");
        var write = configuration.getMappedStatement(WorkerSyncMapper.class.getName() + ".upsertOwnedChannel")
                .getBoundSql(java.util.Map.of("c", observation, "epoch", "epoch", "generation", 3L));
        assertThat(write.getSql()).contains("t.full_sync_epoch=CAST(? AS BINARY)", "r.fencing_generation=?",
                "r.lease_until>CURRENT_TIMESTAMP(3)", "updated_at=CURRENT_TIMESTAMP(3)",
                "slot_ranges=VALUES(slot_ranges)", "source_node_id=VALUES(source_node_id)");
        assertThat(write.getParameterMappings()).extracting("property").endsWith("c.taskId", "epoch", "generation");
    }

    @Test
    void beforeImportReadBackAllOriginalAnchorsInOneTransaction() throws Exception {
        var method = WorkerMyBatisSyncRepository.class.getMethod("registerSourceChannels", java.util.List.class,
                String.class, long.class);
        assertThat(method.isAnnotationPresent(Transactional.class)).isTrue();
        var a = new WorkerSyncChannelCheckpoint(7, "master-a", "a:6379", "[\"0-9\"]", null,
                -1, -1, "FULL_SYNCING", null, Instant.now());
        var b = new WorkerSyncChannelCheckpoint(7, "master-b", "b:6379", "[\"10-16383\"]", null,
                -1, -1, "FULL_SYNCING", null, Instant.now());
        var stale = new WorkerSyncChannelCheckpoint(7, "master-b", "b:6379", b.slotRangesJson(), "id",
                100, 100, "RUNNING", null, Instant.now());
        var rows = java.util.List.of(a, b);
        when(mapper.sourceChannels(7)).thenReturn(java.util.List.of(b, a))
                .thenReturn(java.util.List.of(a)).thenReturn(java.util.List.of(a, stale));
        repository.registerSourceChannels(rows, "epoch", 3);
        InOrder order = inOrder(mapper);
        order.verify(mapper).upsertOwnedChannel(a, "epoch", 3);
        order.verify(mapper).upsertOwnedChannel(b, "epoch", 3);
        order.verify(mapper).sourceChannels(7);
        assertThatThrownBy(() -> repository.registerSourceChannels(rows, "epoch", 3))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("incomplete");
        assertThatThrownBy(() -> repository.registerSourceChannels(rows, "epoch", 3))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("changed");
    }

    @Test
    void validatesExplicitMachineIpWithoutAcceptingNamesOrLoopback() {
        assertThat(WorkerMyBatisSyncRepository.resolveIp(" 10.0.0.12 ")).isEqualTo("10.0.0.12");
        assertThat(WorkerMyBatisSyncRepository.resolveIp("2001:db8::1")).contains(":");
        for (String invalid : java.util.List.of("example.com", "127.0.0.1", "0.0.0.0", "999.1.1.1", "::1"))
            assertThatThrownBy(() -> WorkerMyBatisSyncRepository.resolveIp(invalid))
                    .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void claimSqlPublishesIpInSameFencedClaim() {
        org.apache.ibatis.session.Configuration configuration = new org.apache.ibatis.session.Configuration();
        configuration.addMapper(WorkerSyncMapper.class);
        String sql = configuration.getMappedStatement(WorkerSyncMapper.class.getName() + ".claimRuntime")
                .getBoundSql(java.util.Map.of("taskId", 7L, "runtimeId", "r", "owner", "w", "leaseSeconds", 30L,
                        "workerIp", "10.0.0.12"))
                .getSql();
        assertThat(sql).contains("worker_ip=?", "worker_ip_runtime_id=?", "fencing_generation=fencing_generation+1",
                "lease_until<CURRENT_TIMESTAMP(3)", "phase IN ('BLOCKED','FAILED','SHUTDOWN')",
                "dispatch_owner=CAST(? AS BINARY)", "dispatch_until>CURRENT_TIMESTAMP(3)",
                "dispatch_kind=CAST('RECOVER' AS BINARY)", "dispatch_kind=CAST('CONTROL' AS BINARY)",
                WorkerSyncMapper.RECOVERABLE.strip());
    }
    @Test
    void runtimeWritesRequireTheCurrentClaimEvenWhenTheOwnerIsUnchanged() {
        var configuration = new org.apache.ibatis.session.Configuration();
        configuration.addMapper(WorkerSyncMapper.class);
        for (String method : java.util.List.of("renewRuntime", "releaseRuntime", "parkRuntime")) {
            var bound = configuration.getMappedStatement(WorkerSyncMapper.class.getName() + "." + method)
                    .getBoundSql(java.util.Map.of());
            assertThat(bound.getSql()).contains("WHERE task_id=? AND runtime_id=? AND lease_owner=?");
            assertThat(bound.getParameterMappings()).extracting("property")
                    .endsWith("taskId", "runtimeId", "owner");
            if (method.equals("renewRuntime"))
                assertThat(bound.getSql()).contains("lease_until>=CURRENT_TIMESTAMP(3)");
        }
        var observation = configuration
                .getMappedStatement(WorkerSyncMapper.class.getName() + ".updateRuntimeObservation")
                .getBoundSql(java.util.Map.of());
        assertThat(observation.getSql()).contains("WHERE task_id=? AND lease_owner=? AND fencing_generation=?");
        assertThat(observation.getParameterMappings()).extracting("property")
                .endsWith("taskId", "owner", "targetFenceGeneration");
    }

    @Test
    void recoveryQueryKeepsSqlTokenBoundariesAndUnambiguousTaskColumns() {
        org.apache.ibatis.session.Configuration configuration = new org.apache.ibatis.session.Configuration();
        configuration.addMapper(WorkerSyncMapper.class);
        String sql = configuration.getMappedStatement(WorkerSyncMapper.class.getName() + ".findExpiredRecoverableTasks")
                .getBoundSql(java.util.Map.of("limit", 10)).getSql();
        assertThat(sql).startsWith("SELECT id,").contains("finished_at FROM sync_task capability_task WHERE id IN (")
                .contains(WorkerPolicySql.SUPPORTED)
                .contains("lease_until<CURRENT_TIMESTAMP(3)", "dispatch_owner=CAST(? AS BINARY)",
                        "dispatch_kind=CAST('RECOVER' AS BINARY)", "dispatch_until>CURRENT_TIMESTAMP(3)")
                .doesNotContain("sync_worker_registry", "affinityMs").contains("LIMIT ?")
                // A STARTING task belongs to its START job; only a task whose job is gone is adoptable.
                .contains("(capability_task.status<>'STARTING' OR NOT EXISTS (SELECT 1 FROM async_job start_job ")
                .contains("start_job.job_type='SYNC_START' AND start_job.biz_id=capability_task.id ")
                .contains("start_job.status IN ('PENDING','RETRY','RUNNING')))");
    }
    @Test
    void rpoObservationIsWrittenAsIsAndLeavesStatusAndVersionAlone() {
        org.apache.ibatis.session.Configuration configuration = new org.apache.ibatis.session.Configuration();
        configuration.addMapper(WorkerSyncMapper.class);
        String sql = configuration.getMappedStatement(WorkerSyncMapper.class.getName() + ".updateTaskRpo")
                .getBoundSql(java.util.Map.of("taskId", 7L)).getSql();
        // The sampler only writes RPO and a late sample cannot undo a block (ADR-088).
        assertThat(sql).contains("UPDATE sync_task SET last_rpo_seconds=? WHERE id=? AND status<>'BLOCKED'")
                .doesNotContain("version");

        repository.updateTaskRpo(7, 0L);
        // An unproven RPO empties the column instead of keeping the earlier zero.
        repository.updateTaskRpo(7, null);
        verify(mapper).updateTaskRpo(7L, 0L);
        verify(mapper).updateTaskRpo(7L, null);
    }

    private final WorkerSyncMapper mapper = mock(WorkerSyncMapper.class);
    private final WorkerMyBatisSyncRepository repository = new WorkerMyBatisSyncRepository(mapper, "10.0.0.12");
    private final WorkerControlJob start = new WorkerControlJob(40, "SYNC_START", 7, "claim-start", "epoch");
    private final WorkerControlJob precheck = new WorkerControlJob(41, "SYNC_PRECHECK", 7, "claim-A", null);

    @Test
    void firstFlushCommitsIndependentlyAndDuplicateFailsAtTheLockedVersion() throws NoSuchMethodException {
        var transaction = WorkerMyBatisSyncRepository.class
                .getMethod("beginTargetFlush", WorkerSyncTask.class, String.class, String.class)
                .getAnnotation(Transactional.class);
        assertThat(transaction.propagation()).isEqualTo(Propagation.REQUIRES_NEW);
        var expected = task(SyncContractStatus.STARTING, 2, "FLUSH", "START", "epoch");
        when(mapper.lockTargetFlushIntent(expected)).thenReturn(
                new WorkerSyncMapper.FlushIntent(false, 3), new WorkerSyncMapper.FlushIntent(true, 4));
        when(mapper.markTargetFlush(7, "runtime", "worker", "epoch")).thenReturn(1);
        String reason = WorkerSyncStatePort.FLUSH_OUTCOME_UNKNOWN;
        when(mapper.failRepeatedFlush(7, "next", "takeover", "epoch", 4, reason)).thenReturn(1);

        assertThat(repository.beginTargetFlush(expected, "runtime", "worker")).isTrue();
        assertThat(repository.beginTargetFlush(expected, "next", "takeover")).isFalse();

        var order = inOrder(mapper);
        order.verify(mapper).lockTargetFlushIntent(expected);
        order.verify(mapper).markTargetFlush(7, "runtime", "worker", "epoch");
        order.verify(mapper).lockTargetFlushIntent(expected);
        order.verify(mapper).failRepeatedFlush(7, "next", "takeover", "epoch", 4, reason);
        order.verify(mapper).insertEvent(7, "STARTING", "FAILED", "sync:takeover", reason);
        verifyNoMoreInteractions(mapper);
    }

    @Test
    void repeatedFlushCanRecordTheRuntimeWhenTheOwnerWouldOverflowTheEvent() {
        var expected = task(SyncContractStatus.RESUMING, 2, "FLUSH", "RESTART_FULL", "epoch");
        var owner = "w".repeat(160);
        String reason = WorkerSyncStatePort.FLUSH_OUTCOME_UNKNOWN;
        when(mapper.lockTargetFlushIntent(expected)).thenReturn(new WorkerSyncMapper.FlushIntent(true, 2));
        when(mapper.failRepeatedFlush(7, "next", owner, "epoch", 2, reason)).thenReturn(1);
        assertThat(repository.beginTargetFlush(expected, "next", owner)).isFalse();
        verify(mapper).insertEvent(7, "RESUMING", "FAILED", "sync:runtime:next", reason);
    }

    @Test
    void lostIntentOrLeaseCannotStartAFlushOrFailItsSuccessor() {
        var expected = task(SyncContractStatus.RESUMING, 2, "FLUSH", "RESTART_FULL", "epoch");
        when(mapper.lockTargetFlushIntent(expected)).thenReturn(null,
                new WorkerSyncMapper.FlushIntent(false, 2), new WorkerSyncMapper.FlushIntent(true, 2));
        for (int i = 0; i < 3; i++)
            assertThatThrownBy(() -> repository.beginTargetFlush(expected, "old", "worker"))
                    .isInstanceOf(SyncRuntimeLeasedException.class);
        verify(mapper).markTargetFlush(7, "old", "worker", "epoch");
        verify(mapper).failRepeatedFlush(7, "old", "worker", "epoch", 2, WorkerSyncStatePort.FLUSH_OUTCOME_UNKNOWN);
        verify(mapper, never()).insertEvent(anyLong(), any(), any(), any(), any());
    }

    @Test
    void refusesPreserveOrdinaryResumeAndMissingEpochBeforeRegistration() {
        for (WorkerSyncTask expected : java.util.List.of(
                task(SyncContractStatus.STARTING, 2, "PRESERVE", "START", "epoch"),
                task(SyncContractStatus.RESUMING, 2, "FLUSH", "RESUME", "epoch"),
                task(SyncContractStatus.RESUMING, 2, "FLUSH", "RATE_LIMIT", "epoch"),
                task(SyncContractStatus.STARTING, 2, "FLUSH", "START", " ")))
            assertThatThrownBy(() -> repository.beginTargetFlush(expected, "runtime", "worker"))
                    .isInstanceOf(SyncRuntimeLeasedException.class);
        verifyNoInteractions(mapper);
    }

    @Test
    void startupLocksBeforeCheckingTheLeaseAndPublishesStateAndEventTogether() throws Exception {
        when(mapper.lockStartupVersion(7, 3)).thenReturn(3L);
        when(mapper.ownsStartup(7, "runtime", "worker")).thenReturn(true);
        when(mapper.findTask(7)).thenReturn(task(SyncContractStatus.STARTING, 3));
        when(mapper.transitionTask(7, 3, "FULL_SYNCING", null, null, null)).thenReturn(1);
        repository.startupTransition(7, 3, SyncContractStatus.FULL_SYNCING, "runtime", "worker", null, "start");
        InOrder order = inOrder(mapper);
        order.verify(mapper).lockStartupVersion(7, 3);
        order.verify(mapper).ownsStartup(7, "runtime", "worker");
        order.verify(mapper).transitionTask(7, 3, "FULL_SYNCING", null, null, null);
        order.verify(mapper).insertEvent(7, "STARTING", "FULL_SYNCING", "sync:worker", "start");
        assertThat(WorkerMyBatisSyncRepository.class
                .getMethod("startupTransition", long.class, long.class, SyncContractStatus.class, String.class,
                        String.class, String.class, String.class)
                .isAnnotationPresent(Transactional.class)).isTrue();
    }

    @Test
    void expiredOrReplacedClaimsCannotPublishSuccessOrFailureForTheSameTaskVersion() {
        when(mapper.lockStartupVersion(7, 3)).thenReturn(3L);
        for (var status : java.util.List.of(SyncContractStatus.FAILED, SyncContractStatus.FULL_SYNCING,
                SyncContractStatus.RESUMING)) {
            for (String runtime : new String[]{null, "previous"})
                assertThatThrownBy(() -> repository.startupTransition(7, 3, status, runtime, "old", null, "late"))
                        .isInstanceOf(SyncRuntimeLeasedException.class);
        }
        verify(mapper, never()).transitionTask(anyLong(), anyLong(), anyString(), any(), any(), any());
        verify(mapper, never()).insertEvent(anyLong(), any(), any(), any(), any());
    }

    @Test
    void rejectsIllegalTransitionWithoutWriting() {
        when(mapper.findTask(7)).thenReturn(task(SyncContractStatus.CREATED, 3));

        assertThatThrownBy(() -> repository.engineTransition(7, 3, SyncContractStatus.FULL_SYNCING, null,
                null, null, "bad", "worker"))
                .isInstanceOf(IllegalStateException.class);

        verify(mapper, never()).transitionTask(anyLong(), anyLong(), anyString(), any(), any(), any());
        verify(mapper, never()).insertEvent(anyLong(), any(), any(), any(), any());
    }

    @Test
    void rejectsVersionConflictBeforeWritingEvent() {
        when(mapper.findTask(7)).thenReturn(task(SyncContractStatus.STARTING, 3));
        when(mapper.transitionTask(7, 3, "FULL_SYNCING", null, null, null)).thenReturn(0);

        assertThatThrownBy(() -> repository.engineTransition(7, 3, SyncContractStatus.FULL_SYNCING, null,
                null, null, "start", "worker"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("version conflict");

        verify(mapper, never()).insertEvent(anyLong(), any(), any(), any(), any());
    }

    @Test
    void transitionsThenWritesEventInTransactionalBoundary() throws NoSuchMethodException {
        when(mapper.findTask(7)).thenReturn(task(SyncContractStatus.STARTING, 3));
        when(mapper.transitionTask(7, 3, "FULL_SYNCING", null, null, null)).thenReturn(1);

        repository.engineTransition(7, 3, SyncContractStatus.FULL_SYNCING, null, null, null, "start", "worker");

        InOrder order = inOrder(mapper);
        order.verify(mapper).transitionTask(7, 3, "FULL_SYNCING", null, null, null);
        order.verify(mapper).insertEvent(7, "STARTING", "FULL_SYNCING", "worker", "start");
        assertThat(WorkerMyBatisSyncRepository.class
                .getMethod("engineTransition", long.class, long.class, SyncContractStatus.class, Long.class,
                        String.class, String.class, String.class, String.class)
                .isAnnotationPresent(Transactional.class)).isTrue();
    }

    @Test
    void recoveryCannotCreateARuntimeAndAnUnassignedClaimDoesNotWrite() {
        when(mapper.lockRuntimeClaim(7, "worker-a", null)).thenReturn(7L);
        when(mapper.lockRuntimeClaim(7, "worker-a", start)).thenReturn(null);
        when(mapper.claimRuntime(7, "recovery", "worker-a", 30, "10.0.0.12", null)).thenReturn(1);
        when(mapper.consumeRecoveryDispatch(7, "worker-a")).thenReturn(1);
        assertThat(repository.claimRuntime(7, "recovery", "worker-a", 30, null)).isTrue();
        verify(mapper).consumeRecoveryDispatch(7, "worker-a");
        assertThat(repository.claimRuntime(7, "wrong-kind", "worker-a", 30, start)).isFalse();
        verify(mapper, never()).ensureRuntime(anyLong(), anyString());
        verify(mapper, never()).claimRuntime(anyLong(), any(), any(), anyLong(), any(), eq(start));
    }

    @Test
    void claimsThenRenewsWithProvidedOwner() {
        when(mapper.lockRuntimeClaim(7, "worker-a", start)).thenReturn(7L);
        when(mapper.claimRuntime(7, "runtime", "worker-a", 30, "10.0.0.12", start)).thenReturn(1);
        when(mapper.renewRuntime(7, "runtime", "worker-a", 30, "RUNNING", 9)).thenReturn(1);

        assertThat(repository.claimRuntime(7, "runtime", "worker-a", 30, start)).isTrue();
        assertThat(repository.renewRuntime(7, "runtime", "worker-a", 30, "RUNNING", 9)).isTrue();
        assertThat(repository.renewRuntime(7, "previous", "worker-a", 30, "RUNNING", 9)).isFalse();
        repository.parkRuntime(7, "runtime", "worker-a", "SHUTDOWN", null);
        repository.releaseRuntime(7, "runtime", "worker-a", "STOPPED", null);
        verify(mapper, never()).consumeRecoveryDispatch(anyLong(), any());
        verify(mapper).ensureRuntime(7, "runtime");
        verify(mapper).parkRuntime(7, "runtime", "worker-a", "SHUTDOWN", null);
        verify(mapper).releaseRuntime(7, "runtime", "worker-a", "STOPPED", null);
    }

    @Test
    void pauseOnlyPublishesForTheLockedLiveRunnerAndCurrentJob() throws NoSuchMethodException {
        var pause = new WorkerControlJob(41, "SYNC_PAUSE", 7, "p", null);
        when(mapper.pauseCurrent(pause)).thenReturn(true);
        when(mapper.ownsStartup(7, "runtime", "worker")).thenReturn(true, false, true);
        assertThat(repository.pauseCurrent(pause, "runtime", "worker")).isTrue();
        when(mapper.lockPauseJob(pause)).thenReturn(41L);
        when(mapper.lockPausingVersion(7)).thenReturn(9L);
        when(mapper.latestPauseJob(pause)).thenReturn(true);
        assertThatThrownBy(() -> repository.finishPause(pause, "runtime", "worker"))
                .isInstanceOf(SyncRuntimeLeasedException.class);
        verify(mapper, never()).completePause(any());
        when(mapper.completePause(pause)).thenReturn(1);
        when(mapper.transitionTask(7, 9, "PAUSED", null, null, null)).thenReturn(1);
        repository.finishPause(pause, "runtime", "worker");
        verify(mapper).insertEvent(eq(7L), eq("PAUSING"), eq("PAUSED"), eq("sync:worker"), contains("paused"));
        assertThat(WorkerMyBatisSyncRepository.class
                .getMethod("finishPause", WorkerControlJob.class, String.class, String.class)
                .isAnnotationPresent(Transactional.class)).isTrue();
    }

    @Test
    void onlyAnUnownedRuntimeAllowsTheClaimantToBlockAnUnconfirmedPause() {
        var pause = new WorkerControlJob(41, "SYNC_PAUSE", 7, "p", null);
        when(mapper.lockPauseJob(pause)).thenReturn(41L);
        when(mapper.lockPausingVersion(7)).thenReturn(9L);
        when(mapper.latestPauseJob(pause)).thenReturn(true);
        when(mapper.pauseLeaseAbsent(7)).thenReturn(false, true);
        assertThatThrownBy(() -> repository.finishPause(pause, null, "other"))
                .isInstanceOf(SyncRuntimeLeasedException.class);
        verify(mapper, never()).completePause(any());
        when(mapper.completePause(pause)).thenReturn(1);
        when(mapper.transitionTask(eq(7L), eq(9L), eq("BLOCKED"), isNull(), eq("BLOCKED_PAUSE_UNCONFIRMED"),
                contains("unconfirmed"))).thenReturn(1);
        repository.finishPause(pause, null, "other");
        verify(mapper).insertEvent(eq(7L), eq("PAUSING"), eq("BLOCKED"), eq("sync:other"), contains("manual resume"));
        verify(mapper, never()).releaseRuntime(anyLong(), any(), any(), any(), any());
        verify(mapper, never()).claimRuntime(anyLong(), any(), any(), anyLong(), any(), any());
    }

    @Test
    void lostSupersededOrWithdrawnPausesCannotPublishAnOutcome() {
        var pause = new WorkerControlJob(41, "SYNC_PAUSE", 7, "p", null);
        repository.finishPause(precheck, null, "other");
        verifyNoInteractions(mapper);
        when(mapper.lockPauseJob(pause)).thenReturn(null, 41L);
        when(mapper.lockPausingVersion(7)).thenReturn(null, 9L);
        when(mapper.latestPauseJob(pause)).thenReturn(false, true);
        when(mapper.pauseLeaseAbsent(7)).thenReturn(true);
        when(mapper.completePause(pause)).thenReturn(1, 1, 0);
        for (int i = 0; i < 4; i++)
            repository.finishPause(pause, null, "other");
        verify(mapper, times(4)).lockPauseJob(pause);
        verify(mapper, times(3)).lockPausingVersion(7);
        verify(mapper, times(2)).latestPauseJob(pause);
        verify(mapper).pauseLeaseAbsent(7);
        verify(mapper, times(3)).completePause(pause);
        verifyNoMoreInteractions(mapper);
    }

    @Test
    void precheckSqlFencesTheExactClaimAndDetectsLaterRequests() {
        var configuration = new org.apache.ibatis.session.Configuration();
        configuration.addMapper(WorkerSyncMapper.class);
        var namespace = WorkerSyncMapper.class.getName() + ".";
        for (String method : java.util.List.of("precheckCurrent", "lockPrecheckJob", "completePrecheck")) {
            var sql = configuration.getMappedStatement(namespace + method).getBoundSql(precheck).getSql();
            assertThat(sql).contains("id=? AND job_type='SYNC_PRECHECK' AND biz_id=?",
                    "lease_owner=CAST(? AS BINARY)", "status='RUNNING'", "lease_until>CURRENT_TIMESTAMP(3)");
            if (method.equals("lockPrecheckJob"))
                assertThat(sql).contains("FOR UPDATE");
            if (method.equals("precheckCurrent"))
                assertThat(sql).contains("status='CHECKING'", "NOT EXISTS", "newer.id>?");
        }
        assertThat(configuration.getMappedStatement(namespace + "lockCheckingVersion").getBoundSql(precheck).getSql())
                .contains("SELECT version FROM sync_task WHERE id=? AND status='CHECKING' FOR UPDATE");
        assertThat(configuration.getMappedStatement(namespace + "latestPrecheckJob").getBoundSql(precheck).getSql())
                .contains("NOT EXISTS", "newer.id>?", "newer.biz_id=?", "newer.job_type='SYNC_PRECHECK'");
    }

    @Test
    void publishesPrecheckUsingTheCurrentVersionInOneTransaction() throws NoSuchMethodException {
        when(mapper.precheckCurrent(precheck)).thenReturn(true);
        assertThat(repository.precheckCurrent(precheck)).isTrue();
        when(mapper.lockPrecheckJob(precheck)).thenReturn(41L);
        when(mapper.lockCheckingVersion(7)).thenReturn(9L);
        when(mapper.latestPrecheckJob(precheck)).thenReturn(true);
        when(mapper.completePrecheck(precheck)).thenReturn(1);
        when(mapper.transitionTask(7, 9, "READY", null, null, null)).thenReturn(1);

        repository.finishPrecheck(precheck, report("PASSED"), "worker");

        InOrder order = inOrder(mapper);
        order.verify(mapper).lockPrecheckJob(precheck);
        order.verify(mapper).lockCheckingVersion(7);
        order.verify(mapper).latestPrecheckJob(precheck);
        order.verify(mapper).completePrecheck(precheck);
        order.verify(mapper).transitionTask(7, 9, "READY", null, null, null);
        order.verify(mapper).insertPrecheck(argThat(row -> row.taskId == 7 && "PASSED".equals(row.status)));
        order.verify(mapper).insertEvent(7, "CHECKING", "READY", "worker", "precheck PASSED");
        assertThat(WorkerMyBatisSyncRepository.class
                .getMethod("finishPrecheck", WorkerControlJob.class, WorkerSyncPrecheckReport.class, String.class)
                .isAnnotationPresent(Transactional.class)).isTrue();
    }

    @Test
    void publishesFailedPrecheckWithItsReport() {
        when(mapper.lockPrecheckJob(precheck)).thenReturn(41L);
        when(mapper.lockCheckingVersion(7)).thenReturn(9L);
        when(mapper.latestPrecheckJob(precheck)).thenReturn(true);
        when(mapper.completePrecheck(precheck)).thenReturn(1);
        when(mapper.transitionTask(7, 9, "FAILED", null, null, "precheck failed")).thenReturn(1);

        repository.finishPrecheck(precheck, report("FAILED"), "worker");

        verify(mapper).insertPrecheck(argThat(row -> "FAILED".equals(row.status)));
        verify(mapper).insertEvent(7, "CHECKING", "FAILED", "worker", "precheck FAILED");
    }

    @Test
    void skipsLostClaimsIncludingExpiryWhileWaitingForTheTaskLock() {
        var start = new WorkerControlJob(41, "SYNC_START", 7, "claim-A", null);
        assertThat(repository.precheckCurrent(start)).isFalse();
        repository.finishPrecheck(start, null, "worker");
        verifyNoInteractions(mapper);

        when(mapper.lockPrecheckJob(precheck)).thenReturn(null, 41L);
        when(mapper.lockCheckingVersion(7)).thenReturn(9L);
        when(mapper.latestPrecheckJob(precheck)).thenReturn(true);
        when(mapper.completePrecheck(precheck)).thenReturn(0);
        repository.finishPrecheck(precheck, report("PASSED"), "worker");
        repository.finishPrecheck(precheck, report("PASSED"), "worker");

        verify(mapper, times(2)).lockPrecheckJob(precheck);
        verify(mapper).lockCheckingVersion(7);
        verify(mapper).latestPrecheckJob(precheck);
        verify(mapper).completePrecheck(precheck);
        verifyNoMoreInteractions(mapper);
    }

    @Test
    void cancelledOrSupersededPrechecksOnlyCompleteTheirOwnJob() {
        when(mapper.lockPrecheckJob(precheck)).thenReturn(41L);
        when(mapper.lockCheckingVersion(7)).thenReturn(null, 11L);
        when(mapper.latestPrecheckJob(precheck)).thenReturn(false);
        when(mapper.completePrecheck(precheck)).thenReturn(1);

        repository.finishPrecheck(precheck, null, "worker");
        repository.finishPrecheck(precheck, report("PASSED"), "worker");

        verify(mapper, times(2)).lockPrecheckJob(precheck);
        verify(mapper, times(2)).lockCheckingVersion(7);
        verify(mapper).latestPrecheckJob(precheck);
        verify(mapper, times(2)).completePrecheck(precheck);
        verifyNoMoreInteractions(mapper);
    }

    @Test
    void rejectsMissingOrMismatchedReportForCurrentRequestAndPropagatesLookupFailures() {
        when(mapper.lockPrecheckJob(precheck)).thenReturn(41L);
        when(mapper.lockCheckingVersion(7)).thenReturn(9L);
        var unavailable = new IllegalStateException("lookup failed");
        when(mapper.latestPrecheckJob(precheck)).thenReturn(true, true).thenThrow(unavailable);
        var wrong = new WorkerSyncPrecheckReport(8, "PASSED", "{}", Instant.now(), Instant.now().plusSeconds(600));
        assertThatThrownBy(() -> repository.finishPrecheck(precheck, null, "worker"))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> repository.finishPrecheck(precheck, wrong, "worker"))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> repository.finishPrecheck(precheck, report("PASSED"), "worker"))
                .isSameAs(unavailable);
        verify(mapper, never()).completePrecheck(any());
    }

    @Test
    void precheckVersionConflictAbortsPublication() {
        when(mapper.lockPrecheckJob(precheck)).thenReturn(41L);
        when(mapper.lockCheckingVersion(7)).thenReturn(9L);
        when(mapper.latestPrecheckJob(precheck)).thenReturn(true);
        when(mapper.completePrecheck(precheck)).thenReturn(1);
        when(mapper.transitionTask(7, 9, "READY", null, null, null)).thenReturn(0);
        assertThatThrownBy(() -> repository.finishPrecheck(precheck, report("PASSED"), "worker"))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("version conflict");
        verify(mapper, never()).insertPrecheck(any());
        verify(mapper, never()).insertEvent(anyLong(), any(), any(), any(), any());
    }

    private static WorkerSyncPrecheckReport report(String status) {
        Instant now = Instant.now();
        return new WorkerSyncPrecheckReport(7, status, "{}", now, now.plusSeconds(600));
    }

    @Test
    void precheckExpiryQueryChecksLatestReportOnDbClock() {
        org.apache.ibatis.session.Configuration configuration = new org.apache.ibatis.session.Configuration();
        configuration.addMapper(WorkerSyncMapper.class);
        String sql = configuration.getMappedStatement(WorkerSyncMapper.class.getName() + ".latestPrecheckExpired")
                .getBoundSql(java.util.Map.of("taskId", 7L)).getSql();
        assertThat(sql).contains("sync_precheck_report", "status<>'PASSED'", "valid_until<=CURRENT_TIMESTAMP(3)",
                "ORDER BY id DESC LIMIT 1");

        when(mapper.latestPrecheckExpired(7L)).thenReturn(null, 0, 1);
        assertThat(repository.isPrecheckExpired(7L)).isFalse();
        assertThat(repository.isPrecheckExpired(7L)).isFalse();
        assertThat(repository.isPrecheckExpired(7L)).isTrue();
    }

    @Test
    void failsClosedWhenRuntimeOwnerNoLongerMatches() {
        WorkerRuntimeObservation observation = new WorkerRuntimeObservation(7, "old-worker", "LEASE_LOST", 4L,
                Instant.now(), null, "lost");
        when(mapper.updateRuntimeObservation(anyLong(), anyString(), anyString(), any(), any(), any(), any()))
                .thenReturn(0);

        assertThatThrownBy(() -> repository.updateRuntimeObservation(observation))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("runtime lease lost");
    }

    private static WorkerSyncTask task(SyncContractStatus status, long version) {
        return task(status, version, "PRESERVE", "START", null);
    }

    private static WorkerSyncTask task(SyncContractStatus status, long version, String mode, String action,
            String epoch) {
        Instant now = Instant.now();
        return new WorkerSyncTask(7L, "SYNC-7", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL", status,
                "NATIVE_JAVA", 0, 0, "[]", "[]", "{}", mode, 0, 0, 1, 1, 1, 1, "SPOOL", action, true, null, null,
                epoch, null, null, version, now, now, null);
    }
}
