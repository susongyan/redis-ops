package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;

import java.time.Duration;

/**
 * One task-local replication execution. Implementations own Redis connections and spool resources, while the manager
 * owns process-level concurrency and the MySQL runtime lease.
 */
public interface SyncTaskRunner extends AutoCloseable {

    /**
     * Validate and allocate task-local resources without modifying the target Redis.
     */
    void prepare();

    /**
     * Supplies the fencing generation after the MySQL runtime lease has been claimed.
     */
    default void leaseAcquired(WorkerSyncRuntime runtime) {
        // Optional for runners that do not write target data.
    }

    /**
     * Clear superseded task metadata on a fresh PRESERVE sync, after registration for renewal.
     * A confirmed FLUSH instead requires the coordinator's complete reset before start (ADR-062).
     */
    default void prepareFreshTarget() {
        // Optional for runners that do not write target data.
    }

    /**
     * Extends the process-local lease safety deadline after MySQL confirms a renewal.
     */
    default void leaseRenewed(Duration duration) {
        // Optional for runners that do not write target data.
    }

    /**
     * Irreversibly removes this runner's local write authority.
     */
    default void revokeLease() {
        // Optional for runners that do not write target data.
    }

    /**
     * Fails if the local safety deadline elapsed, including after a long JVM pause.
     */
    default void assertLeaseValid() {
        // Optional for runners that do not write target data.
    }

    /**
     * Start source ingestion and target application after the target preparation has completed.
     */
    void start();

    /**
     * Stop target application at a confirmed boundary and disconnect live incremental inputs.
     */
    void pause();

    /**
     * Resume an intact full import in place, or reconnect from the target checkpoint.
     */
    void resume();

    /** Only a retained, live full-sync pipeline can resume without an incremental cursor. */
    default boolean pausedDuringFull() {
        return false;
    }

    /**
     * Whether this live instance can serve resume() in place. A runner torn down by a failure keeps
     * its managed entry so the resume finds it quickly, but its workers are already terminated and
     * resubmitting into them fails the task; such phases must be rebuilt through the recovery path.
     */
    default boolean resumableInPlace() {
        return true;
    }

    /**
     * Whether this runner still holds live replication resources and counts against the worker's
     * {@code max-concurrent-tasks} concurrency cap (ADR-050). Implementations whose failure path
     * flips {@link #phase()} before closing channels/sockets must keep returning {@code true} until
     * all channels and in-flight applies have actually closed, so a new task is never admitted
     * before the failed runner finishes tearing down.
     */
    default boolean occupiesSlot() {
        return resumableInPlace();
    }

    /**
     * Drain every source channel through its last received offset and stop normally.
     */
    void finish();

    /**
     * Stop immediately without claiming that the target is complete.
     */
    void cancel();

    /**
     * Stop taking new target applies, write any cursor deferred by skipped batches, and wait,
     * within the budget, for the in-flight applies to land their cursor. The lease, the status and
     * the spool stay untouched so the task can be parked and taken over later; cancel() is still
     * the caller's job. Returns false when an apply or a deferred cursor was still outstanding as
     * the budget ran out. A batch cut before its cursor write is replayed once by the takeover
     * (ADR-040) - which is what this gives nothing to replay.
     */
    default boolean drain(Duration timeout) {
        // Optional for runners without in-flight target applies.
        return true;
    }

    void updateLimits(WorkerSyncTask task);

    String phase();

    long spoolBytes();

    default long observe(SyncFlowMetrics.Reading reading) {
        return 0;
    }

    @Override
    void close();
}
