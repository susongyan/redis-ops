package io.github.susongyan.redisops.platform.domain.sync;

import java.time.Instant;

/** One observation per active source channel. The task lease is not a data-plane heartbeat. */
public record SyncProgressSample(long taskId, SyncTaskStatus status, long generation, String epoch,
        String channel, String replicationId, long received, long applied, Long metricId, long gap, long backlog,
        long spoolBytes, String stage, String fullStatus, long parsed, long appliedKeys, Instant observedAt) {
}
