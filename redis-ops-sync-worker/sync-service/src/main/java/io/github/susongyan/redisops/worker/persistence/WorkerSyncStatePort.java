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
    String FLUSH_OUTCOME_UNKNOWN = "Previous target FLUSHDB outcome unknown. Inspect all target masters, "
            + "then precheck and confirm a new full sync.";

    WorkerSyncTask get(long taskId);

    /** Tasks present in the control table for the given ids; absent ids are simply not returned. */
    java.util.List<WorkerSyncTask> findTasks(java.util.Collection<Long> taskIds);

    Optional<WorkerSyncRuntime> runtime(long taskId);

    /** Best-effort extension while preparing a takeover. It never grants or renews a runtime lease. */
    void renewRecoveryDispatch(long taskId, String owner, long leaseSeconds);

    /** The original control token, or null exclusively for a Platform-dispatched expired-runtime recovery. */
    boolean claimRuntime(long taskId, String runtimeId, String owner, long leaseSeconds, WorkerControlJob job);

    /**
     * Commit before sending the first FLUSHDB (ADR-066). True registers this attempt. False
     * records FAILED and an event for a previously registered epoch. Stale claims are rejected.
     */
    boolean beginTargetFlush(WorkerSyncTask expected, String runtimeId, String owner);

    /** The same worker may replace a runner. Only the original claim's runtimeId may mutate its lease. */
    boolean renewRuntime(long taskId, String runtimeId, String owner, long leaseSeconds, String phase, long spoolBytes);

    void releaseRuntime(long taskId, String runtimeId, String owner, String phase, String error);

    /**
     * Releases the runner without clearing the runtime lease: the lease expires on its own and
     * the task stays visible to {@link #findExpiredRecoverableTasks} for re-adoption (graceful
     * shutdown path).
     */
    void parkRuntime(long taskId, String runtimeId, String owner, String phase, String error);

    List<WorkerSyncTask> findExpiredRecoverableTasks(String owner, int limit);

    boolean canTransitionTo(long taskId, SyncContractStatus status);

    /** A failure before claiming the runtime belongs to the exact dispatch that was preparing it. */
    void failPendingStartup(long taskId, long version, String owner, WorkerControlJob job, String error,
            String message);

    /** A cold resume can lose its source before it has a runtime. Do not retire the target cursor. */
    void blockPendingResume(long taskId, long version, String owner, WorkerControlJob job, String reason,
            String error);

    /** Publish a start or takeover only under its own live runtime lease. */
    void startupTransition(long taskId, long version, SyncContractStatus status, String runtimeId,
            String owner, String error, String message);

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

    /** Check the latest pause request and both leases before touching the local runner. */
    boolean pauseCurrent(WorkerControlJob job, String runtimeId, String owner);

    /** Null runtimeId can only settle a pause with no live owner as BLOCKED (ADR-071). */
    void finishPause(WorkerControlJob job, String runtimeId, String owner);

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
