package io.github.susongyan.redisops.platform.domain.sync;
import java.util.*;
public interface SyncRepository {
    SyncTask saveTask(SyncTask task, String operator, String message);
    Optional<SyncTask> findTask(long id);
    List<SyncTask> findTasks(Long relationId);
    Optional<SyncTask> findLatestTask(long relationId);
    boolean updateTask(SyncTask task, long version, String operator, String message);
    /** Flags the task so every sync worker deletes its local spool directory on the next sweep. */
    void requestSpoolCleanup(long taskId, String operator);
    List<SyncTaskEvent> findEvents(long taskId, int offset, int limit);
    long countEvents(long taskId);
    /** Tasks with a big-key split skip event written within the window (seconds, DB clock). */
    List<Long> findSplitSkipTaskIds(long windowSeconds);
    long countSplitSkips(long taskId);
    enum StuckEventAppendResult {
        APPENDED, COOLDOWN_ACTIVE, STATUS_CHANGED
    }
    /** Tasks in intermediate states (CHECKING/STARTING/RESUMING/PAUSING/STOPPING) with DB-clock dwell time. */
    List<SyncIntermediateTask> findIntermediateTasksWithEntryTime();
    List<SyncProgressSample> findRunningProgress(long lookbackSeconds);
    /** Whether a SYNC_TASK_STUCK diagnostic event already exists for this episode within cooldown. */
    boolean existsStuckEventSince(long taskId, java.time.Instant enteredAt, long cooldownSeconds);
    /**
     * Locks the task row, re-verifies it is still in {@code expectedStatus} and outside cooldown,
     * and appends a {@code SYNC_TASK_STUCK} timeline event. Safe under multi-instance concurrency.
     */
    StuckEventAppendResult appendStuckEventIfStillInStatus(long taskId, SyncTaskStatus expectedStatus,
            java.time.Instant enteredAt, long cooldownSeconds, String operator, String message);
    List<SyncTaskEvent> findSplitSkips(long taskId, int limit);
    long countActiveTasks(long relationId);
    /**
     * 单向守卫(灾备切换设计·二②):同对集群反方向上是否存在活态任务。
     * 活态=非终态(FAILED 可经 precheck 复活,计入);返回任务 id 用于友好报错。
     */
    Optional<Long> findReverseActiveTaskId(long source, long target);
    /** Serialize admission on the target asset until the caller commits the new task intent (ADR-068). */
    Optional<Long> lockTargetAndFindFlushConflict(long taskId, long targetClusterId, int targetDb, boolean flush);
    Switchover saveSwitchover(Switchover switchover);
    Optional<Switchover> findSwitchover(long id);
    List<Switchover> findSwitchovers(long relationId);
    Optional<Switchover> findActiveSwitchoverByTask(long taskId);
    boolean updateSwitchover(Switchover switchover, long version);
    long countActiveSwitchovers(long relationId);
    Optional<SyncRuntime> findRuntime(long taskId);
    List<SyncWorkerAssignment> findWorkerAssignments(List<Long> taskIds);
    List<SyncWorkerInstance> findWorkers(long staleSeconds);
    Optional<SyncWorkerInstance> findWorker(String instanceName, long staleSeconds);
    List<SyncWorkerRuntimeRow> findWorkerRuntimes();
    int purgeOfflineWorkers(long retentionSeconds);
    boolean claimRuntime(long taskId, String runtimeId, String owner, long leaseSeconds);
    boolean renewRuntime(long taskId, String owner, long leaseSeconds, String phase, long spoolBytes);
    void releaseRuntime(long taskId, String owner, String phase, String error);
    void updateRuntimeObservation(long taskId, String owner, String phase, Long targetFenceGeneration,
            java.time.Instant fencePublishedAt, String recoveryAction, String error);
    List<SyncTask> findExpiredRecoverableTasks(int limit);
    void appendTaskEvent(long taskId, String operator, String message);
    List<SyncChannelCheckpoint> findChannels(long taskId);
    void upsertChannel(SyncChannelCheckpoint checkpoint);
    Optional<SyncPrecheckReport> findLatestPrecheck(long taskId);
    SyncPrecheckReport savePrecheck(SyncPrecheckReport report);
    List<SyncMetricSnapshot> findMetrics(long taskId, int limit);
    void saveMetric(SyncMetricSnapshot metric);
    List<SyncFullProgress> findFullProgress(long taskId);
    void upsertFullProgress(SyncFullProgress progress);
}
