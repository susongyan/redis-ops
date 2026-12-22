package io.github.susongyan.redisops.worker.runtime;

/**
 * Times sampled on the database clock at claim. On reclaim, dueMs can include the previous
 * execution because an expired RUNNING job keeps its original next_run_at.
 */
public record WorkerControlJob(long id, String type, long taskId, String leaseOwner, String fullSyncEpoch,
        int attempt, long ageMs, long dueMs) {
    public WorkerControlJob(long id, String type, long taskId, String leaseOwner, String fullSyncEpoch) {
        this(id, type, taskId, leaseOwner, fullSyncEpoch, 0, 0, 0);
    }
}
