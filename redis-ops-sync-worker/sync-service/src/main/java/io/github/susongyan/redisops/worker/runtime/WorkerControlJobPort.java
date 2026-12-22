package io.github.susongyan.redisops.worker.runtime;

import java.time.Duration;
import java.util.Optional;

/** Worker boundary for claiming and completing sync control jobs. */
public interface WorkerControlJobPort {
    /**
     * Claims an unrouted control job (SYNC_PRECHECK/SYNC_START). {@code instanceName} is the
     * stable worker identity used for task assignment; a task assigned to another worker is
     * only claimable once that worker's registry heartbeat is older than {@code staleSeconds}
     * (or its registry row is gone), which is the failover escape hatch. When
     * {@code allowUnassigned} is {@code false} (worker at capacity), only jobs explicitly
     * assigned to {@code instanceName} are claimable (ADR-050).
     */
    Optional<WorkerControlJob> claim(String type, String leaseOwner, Duration leaseDuration,
            String instanceName, long staleSeconds, boolean allowUnassigned);

    default Optional<WorkerControlJob> claim(String type, String leaseOwner, Duration leaseDuration,
            String instanceName, long staleSeconds) {
        return claim(type, leaseOwner, leaseDuration, instanceName, staleSeconds, true);
    }

    Optional<WorkerControlJob> claimForRuntime(String type, String leaseOwner, String runtimeOwner,
            Duration leaseDuration, boolean allowExpiredRuntime);

    /** Renews only this live control-job claim. It grants no authority over the task runtime. */
    boolean renew(long jobId, String leaseOwner, Duration leaseDuration);

    void complete(long jobId, String leaseOwner);

    /**
     * Returns a claimed job to {@code PENDING} after {@code delay} without consuming a retry
     * attempt, used for benign backpressure such as a full worker or an active lease elsewhere
     * (ADR-050). A lost lease is ignored quietly.
     */
    void defer(long jobId, String leaseOwner, Duration delay, String error);

    boolean retryOrFail(long jobId, String leaseOwner, String error);
}
