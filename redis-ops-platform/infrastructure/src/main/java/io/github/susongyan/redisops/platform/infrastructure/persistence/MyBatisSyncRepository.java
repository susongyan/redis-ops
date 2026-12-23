package io.github.susongyan.redisops.platform.infrastructure.persistence;

import io.github.susongyan.redisops.platform.common.BusinessException;
import io.github.susongyan.redisops.platform.domain.sync.*;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import java.time.Instant;
import java.util.*;

@Repository
public class MyBatisSyncRepository implements SyncRepository {
    private final SyncMapper mapper;
    private final ActorSnapshots actors;
    public MyBatisSyncRepository(SyncMapper mapper, ActorSnapshots actors) {
        this.mapper = mapper;
        this.actors = actors;
    }
    public SyncTask saveTask(SyncTask x, String op, String message) {
        var r = SyncMapper.TaskRow.from(x);
        mapper.insertTask(r);
        event(r.id, null, x.status(), op, message);
        return mapper.findTask(r.id);
    }
    public Optional<SyncTask> findTask(long id) {
        return Optional.ofNullable(mapper.findTask(id));
    }
    public List<SyncTask> findTasks(Long relationId) {
        return mapper.findTasks(relationId);
    }
    public Optional<SyncTask> findLatestTask(long relationId) {
        return Optional.ofNullable(mapper.findLatestTask(relationId));
    }
    public boolean updateTask(SyncTask x, long version, String op, String message) {
        var before = mapper.findTask(x.id());
        if (before == null || mapper.updateTask(SyncMapper.TaskRow.from(x), version) != 1)
            return false;
        event(x.id(), before.status(), x.status(), op, message);
        return true;
    }

    @Override
    public void requestSpoolCleanup(long taskId, String op) {
        SyncTask task = mapper.findTask(taskId);
        if (task == null || mapper.requestSpoolCleanup(taskId) != 1)
            return;
        event(taskId, task.status(), task.status(), op,
                "spool cleanup requested; workers will delete their local spool directories");
    }
    public List<SyncTaskEvent> findEvents(long id, int offset, int limit) {
        return mapper.findEvents(id, offset, limit);
    }
    public long countEvents(long id) {
        return mapper.countEvents(id);
    }
    public List<Long> findSplitSkipTaskIds(long windowSeconds) {
        return mapper.findSplitSkipTaskIds(windowSeconds);
    }
    public long countSplitSkips(long taskId) {
        return mapper.countSplitSkips(taskId);
    }
    public List<SyncTaskEvent> findSplitSkips(long taskId, int limit) {
        return mapper.findSplitSkips(taskId, limit);
    }
    @Override
    public List<SyncIntermediateTask> findIntermediateTasksWithEntryTime() {
        return mapper.findIntermediateTasksWithEntryTime();
    }
    @Override
    public List<SyncProgressSample> findRunningProgress(long lookbackSeconds) {
        return mapper.findRunningProgress(lookbackSeconds);
    }
    @Override
    public boolean existsStuckEventSince(long taskId, Instant enteredAt, long cooldownSeconds) {
        return mapper.existsStuckEventSince(taskId, enteredAt, cooldownSeconds);
    }
    @Override
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public StuckEventAppendResult appendStuckEventIfStillInStatus(long taskId, SyncTaskStatus expectedStatus,
            Instant enteredAt, long cooldownSeconds, String operator, String message) {
        SyncTaskStatus current = mapper.lockTaskStatus(taskId);
        if (current != expectedStatus)
            return StuckEventAppendResult.STATUS_CHANGED;
        if (mapper.existsStuckEventSince(taskId, enteredAt, cooldownSeconds))
            return StuckEventAppendResult.COOLDOWN_ACTIVE;
        event(taskId, expectedStatus, expectedStatus, operator, message);
        return StuckEventAppendResult.APPENDED;
    }
    public long countActiveTasks(long id) {
        return mapper.countActiveTasks(id);
    }
    public Optional<Long> findReverseActiveTaskId(long source, long target) {
        return Optional.ofNullable(mapper.findReverseActiveTaskId(source, target));
    }
    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<Long> lockTargetAndFindFlushConflict(long taskId, long targetClusterId, int targetDb,
            boolean flush) {
        if (mapper.lockTargetCluster(targetClusterId) == null)
            throw BusinessException.notFound("target cluster", targetClusterId);
        return Optional.ofNullable(mapper.findFlushConflict(taskId, targetClusterId, targetDb, flush));
    }
    public Switchover saveSwitchover(Switchover x) {
        var r = SyncMapper.SwitchoverRow.from(x);
        r.operatorSnapshot = actors.capture(x.operator());
        mapper.insertSwitchover(r);
        return mapper.findSwitchover(r.id);
    }
    public Optional<Switchover> findSwitchover(long id) {
        return Optional.ofNullable(mapper.findSwitchover(id));
    }
    public List<Switchover> findSwitchovers(long id) {
        return mapper.findSwitchovers(id);
    }
    public Optional<Switchover> findActiveSwitchoverByTask(long taskId) {
        return Optional.ofNullable(mapper.findActiveSwitchoverByTask(taskId));
    }
    public boolean updateSwitchover(Switchover x, long v) {
        return mapper.updateSwitchover(SyncMapper.SwitchoverRow.from(x), v) == 1;
    }
    public long countActiveSwitchovers(long id) {
        return mapper.countActiveSwitchovers(id);
    }
    public Optional<SyncRuntime> findRuntime(long taskId) {
        return Optional.ofNullable(mapper.findRuntime(taskId));
    }
    public List<SyncWorkerAssignment> findWorkerAssignments(List<Long> taskIds) {
        return taskIds.isEmpty() ? List.of() : mapper.findWorkerAssignments(taskIds);
    }
    public List<SyncWorkerInstance> findWorkers(long staleSeconds) {
        return mapper.findWorkers(staleSeconds);
    }
    public Optional<SyncWorkerInstance> findWorker(String instanceName, long staleSeconds) {
        return Optional.ofNullable(mapper.findWorker(instanceName, staleSeconds));
    }
    public List<SyncWorkerRuntimeRow> findWorkerRuntimes() {
        return mapper.findWorkerRuntimes();
    }
    public int purgeOfflineWorkers(long retentionSeconds) {
        return mapper.purgeOfflineWorkers(retentionSeconds);
    }
    public boolean claimRuntime(long taskId, String runtimeId, String owner, long leaseSeconds) {
        mapper.ensureRuntime(taskId, runtimeId);
        return mapper.claimRuntime(taskId, runtimeId, owner, leaseSeconds) == 1;
    }
    public boolean renewRuntime(long taskId, String owner, long leaseSeconds, String phase, long spoolBytes) {
        return mapper.renewRuntime(taskId, owner, leaseSeconds, phase, spoolBytes) == 1;
    }
    public void releaseRuntime(long taskId, String owner, String phase, String error) {
        mapper.releaseRuntime(taskId, owner, phase, error);
    }
    public void updateRuntimeObservation(long taskId, String owner, String phase, Long targetFenceGeneration,
            java.time.Instant fencePublishedAt, String recoveryAction, String error) {
        mapper.updateRuntimeObservation(taskId, owner, phase, targetFenceGeneration, fencePublishedAt,
                recoveryAction, error);
    }
    public List<SyncTask> findExpiredRecoverableTasks(int limit) {
        return mapper.findExpiredRecoverableTasks(Math.max(1, Math.min(limit, 100)));
    }
    public void appendTaskEvent(long taskId, String operator, String message) {
        SyncTask task = mapper.findTask(taskId);
        if (task == null)
            return;
        event(taskId, task.status(), task.status(), operator, message);
    }
    public List<SyncChannelCheckpoint> findChannels(long taskId) {
        return mapper.findChannels(taskId);
    }
    public void upsertChannel(SyncChannelCheckpoint checkpoint) {
        mapper.upsertChannel(checkpoint);
    }
    public Optional<SyncPrecheckReport> findLatestPrecheck(long taskId) {
        return Optional.ofNullable(mapper.findLatestPrecheck(taskId));
    }
    public SyncPrecheckReport savePrecheck(SyncPrecheckReport report) {
        var row = SyncMapper.SyncPrecheckReportRow.from(report);
        mapper.insertPrecheck(row);
        return new SyncPrecheckReport(row.id, row.taskId, row.status, row.reportJson, row.checkedAt, row.validUntil);
    }
    public List<SyncMetricSnapshot> findMetrics(long taskId, int limit) {
        return mapper.findMetrics(taskId, Math.max(1, Math.min(limit, 1000)));
    }
    public void saveMetric(SyncMetricSnapshot metric) {
        mapper.insertMetric(metric);
    }
    public List<SyncFullProgress> findFullProgress(long taskId) {
        return mapper.findFullProgress(taskId);
    }
    public void upsertFullProgress(SyncFullProgress progress) {
        mapper.upsertFullProgress(progress);
    }
    private void event(long id, SyncTaskStatus from, SyncTaskStatus to, String op, String message) {
        var r = new SyncMapper.EventRow();
        r.taskId = id;
        r.fromStatus = from == null ? null : from.name();
        r.toStatus = to.name();
        r.operator = op;
        r.operatorSnapshot = actors.capture(op);
        r.message = message;
        mapper.insertEvent(r);
    }
}
