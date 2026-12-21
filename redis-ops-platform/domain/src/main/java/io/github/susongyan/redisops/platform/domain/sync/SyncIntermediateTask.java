package io.github.susongyan.redisops.platform.domain.sync;

import java.time.Instant;

/**
 * Intermediate-state sync task projection with DB-clock state-entry timestamp and elapsed duration.
 * Field order matches {@code SyncMapper.findIntermediateTasksWithEntryTime} positional MyBatis
 * record mapping.
 */
public record SyncIntermediateTask(long taskId, String taskNo, SyncTaskStatus status, String desiredAction,
        String assignedWorker, String resetMode, Instant enteredAt, long stuckSeconds) {
}
