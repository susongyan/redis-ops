package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncPrecheckReport;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.runtime.WorkerControlJob;

import java.util.Optional;
import java.util.List;

/** Worker control-plane boundary; its implementation will move with Worker persistence. */
public interface WorkerSyncStatePort {
    WorkerSyncTask get(long taskId);

    /** Tasks present in the control table for the given ids; absent ids are simply not returned. */
    java.util.List<WorkerSyncTask> findTasks(java.util.Collection<Long> taskIds);

    Optional<WorkerSyncRuntime> runtime(long taskId);

    boolean claimRuntime(long taskId, String runtimeId, String owner, long leaseSeconds);

    /** The same worker may replace a runner. Only the original claim's runtimeId may mutate its lease. */
    boolean renewRuntime(long taskId, String runtimeId, String owner, long leaseSeconds, String phase, long spoolBytes);

    void releaseRuntime(long taskId, String runtimeId, String owner, String phase, String error);

    /**
     * Releases the runner without clearing the runtime lease: the lease expires on its own and
     * the task stays visible to {@link #findExpiredRecoverableTasks} for re-adoption (graceful
     * shutdown path).
     */
    void parkRuntime(long taskId, String runtimeId, String owner, String phase, String error);

    List<WorkerSyncTask> findExpiredRecoverableTasks(int limit);

    boolean canTransitionTo(long taskId, SyncContractStatus status);

    void engineTransition(long taskId, long version, SyncContractStatus status, Long rpoSeconds,
            String blockedReason, String error, String message, String operator);

    void appendEngineEvent(long taskId, String message, String operator);

    /** Task ids (from the given on-disk candidates) eligible for local spool deletion. */
    List<Long> findSpoolPurgeTaskIds(java.util.Collection<Long> taskIds, long graceSeconds);

    void zeroRuntimeSpoolBytes(long taskId);

    /** Is this still the live claim of the task's latest precheck request? */
    boolean precheckCurrent(WorkerControlJob job);

    /** Publish and complete atomically. A skipped, superseded request may have no report. */
    void finishPrecheck(WorkerControlJob job, WorkerSyncPrecheckReport report, String operator);

    /**
     * True when the task's latest precheck report is not {@code PASSED} or its {@code valid_until}
     * has elapsed on the database clock. Absent reports return {@code false} so fixtures without a
     * precheck row stay startable (ADR-050).
     */
    default boolean isPrecheckExpired(long taskId) {
        return false;
    }

    /**
     * True when at least one channel of the task's full sync in {@code fullSyncEpoch} never reached
     * {@code COMPLETED} (ADR-052): a resume of such a task redoes that full and belongs in
     * {@code FULL_SYNCING}, which no later transition from {@code INCR_SYNCING} can reach.
     */
    default boolean hasUnfinishedFullProgress(long taskId, String fullSyncEpoch) {
        return false;
    }
}
