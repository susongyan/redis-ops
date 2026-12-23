package io.github.susongyan.redisops.worker.runtime;

import java.time.Duration;
import java.util.Optional;

/** Worker boundary for claiming and completing sync control jobs. */
public interface WorkerControlJobPort {
    /** Claim only live Platform dispatches to this process. Local capacity still applies to unleased resumes. */
    Optional<WorkerControlJob> claimForRuntime(String type, String leaseOwner, String runtimeOwner,
            Duration leaseDuration, boolean allowExpiredRuntime);

    /** Renews only this live control-job claim. It grants no authority over the task runtime. */
    boolean renew(long jobId, String leaseOwner, String runtimeOwner, Duration leaseDuration);

    void complete(long jobId, String leaseOwner);

    /**
     * Returns a claimed job to {@code PENDING} after {@code delay} without consuming a retry
     * attempt, used for benign backpressure such as a full worker or an active lease elsewhere
     * (ADR-050). A lost lease is ignored quietly.
     */
    void defer(long jobId, String leaseOwner, Duration delay, String error);

    boolean retryOrFail(long jobId, String leaseOwner, String error);
}
