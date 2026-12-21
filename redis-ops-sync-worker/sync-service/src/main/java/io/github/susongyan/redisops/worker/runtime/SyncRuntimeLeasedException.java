package io.github.susongyan.redisops.worker.runtime;

/**
 * The runtime lease of a sync task is held by another live holder, so this instance could not
 * claim it. The task itself is fine: it keeps its status and the control job retries until the
 * lease is released (its holder drops a torn-down runner) or expires (a parked or crashed holder),
 * so a caller must not fail the task over this.
 *
 * <p>
 * Extends {@link IllegalStateException} like every other claim failure, so callers that only
 * care about a lost race - the recovery scan - keep treating it the same way.
 */
public class SyncRuntimeLeasedException extends IllegalStateException {
    public SyncRuntimeLeasedException() {
        super("sync runtime is already leased");
    }
}
