package io.github.susongyan.redisops.platform.domain.sync;

import java.time.Instant;

public record SyncPrecheckReport(Long id, long taskId, String status, String reportJson, Instant checkedAt,
        Instant validUntil) {
    public boolean validAt(Instant now) {
        return "PASSED".equals(status) && checkedAt != null && checkedAt.isAfter(now.minusSeconds(600))
                && validUntil != null && validUntil.isAfter(now);
    }
}
