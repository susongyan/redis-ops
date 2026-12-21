package io.github.susongyan.redisops.platform.domain.job;

import java.time.Instant;

/**
 * Read-only diagnostic projection of an {@code async_job} row (e.g. for stuck-task watchdogs).
 * Field order matches {@code JobMapper.findLatestByBizId} positional MyBatis record mapping.
 */
public record AsyncJobSummary(long id, String jobType, String status, int attempts, int maxAttempts,
        String leaseOwner, Instant nextRunAt, String lastError) {
}
