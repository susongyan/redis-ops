package io.github.susongyan.redisops.platform.domain.governance;

import java.time.Instant;

public record CleanupGovernanceTask(Long id, String taskNo, long clusterId, int databaseNo, String includePattern,
        long impactLimit, int scanRatePerSecond, TtlGovernanceStatus status, TtlApprovalStatus approvalStatus,
        String approvalNote, long version, Instant createdAt, Instant updatedAt, String mode, String acceptedRisk) {
    public static final String STRICT = "STRICT";
    public static final String KEY_NAME = "KEY_NAME";
    public static final String NAME_RISK = "DELETE_CHANGED_OR_RECREATED_V1";

    public boolean allowsNameDeletion() {
        return KEY_NAME.equals(mode) && NAME_RISK.equals(acceptedRisk) && approvalStatus == TtlApprovalStatus.APPROVED;
    }
}
