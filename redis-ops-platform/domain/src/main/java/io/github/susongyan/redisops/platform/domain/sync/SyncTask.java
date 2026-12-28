package io.github.susongyan.redisops.platform.domain.sync;
import java.time.Instant;
import java.util.Locale;
public record SyncTask(Long id, String taskNo, Long relationId, long sourceClusterId, long targetClusterId,
        SyncPurpose purpose, SyncMode syncMode, SyncTaskStatus status, String toolType,
        int sourceDb, int targetDb, String includePatternsJson, String excludePatternsJson,
        String commandPolicyJson, String resetMode,
        long rateLimitOps, long bandwidthLimitBytesPerSecond, long spoolLimitBytes,
        int fullApplyConcurrency, int fullApplyPipelineSize, int incrementalApplyPipelineSize,
        String bufferMode, String desiredAction, boolean writeFenced, String writeFenceNote, String blockedReason,
        String assignedWorker, String fullSyncEpoch, Long lastRpoSeconds, String lastError, long version,
        Instant createdAt, Instant updatedAt, Instant finishedAt) {
    public static final String RESET_MODE_PRESERVE = "PRESERVE";
    public static final String RESET_MODE_FLUSH = "FLUSH";
    /** Spool the snapshot and buffer incremental commands during the current run. */
    public static final String BUFFER_MODE_SPOOL = "SPOOL";
    /** Stream the snapshot and incremental commands directly. */
    public static final String BUFFER_MODE_MEMORY = "MEMORY";
    /** Stream the snapshot, then buffer incremental commands on disk (ADR-084). */
    public static final String BUFFER_MODE_HYBRID = "HYBRID";
    public static final long DEFAULT_RATE_LIMIT_OPS = 50_000;
    public static final long DEFAULT_BANDWIDTH_LIMIT = 1024L * 1024 * 1024;
    public static final long DEFAULT_SPOOL_LIMIT = 50L * 1024 * 1024 * 1024;
    public static final int DEFAULT_FULL_APPLY_CONCURRENCY = 4;
    public static final int DEFAULT_FULL_APPLY_PIPELINE_SIZE = 1000;
    public static final int DEFAULT_INCREMENTAL_APPLY_PIPELINE_SIZE = 1000;

    public SyncTask {
        resetMode = normalizeResetMode(resetMode);
        bufferMode = normalizeBufferMode(bufferMode);
    }

    public SyncTask(Long id, String taskNo, Long relationId, long sourceClusterId, long targetClusterId,
            SyncPurpose purpose, SyncMode syncMode, SyncTaskStatus status, String toolType,
            int sourceDb, int targetDb, String includePatternsJson, String excludePatternsJson,
            long rateLimitOps, long bandwidthLimitBytesPerSecond, long spoolLimitBytes,
            int fullApplyConcurrency, int fullApplyPipelineSize, int incrementalApplyPipelineSize,
            String desiredAction, boolean writeFenced, String writeFenceNote, String blockedReason,
            String fullSyncEpoch, Long lastRpoSeconds, String lastError, long version,
            Instant createdAt, Instant updatedAt, Instant finishedAt) {
        this(id, taskNo, relationId, sourceClusterId, targetClusterId, purpose, syncMode, status, toolType,
                sourceDb, targetDb, includePatternsJson, excludePatternsJson,
                "{\"allowDestructiveCommands\":false,\"allowSafeSplit\":true,"
                        + "\"additionalBlockedCommands\":[],\"policyVersion\":\"v3\"}",
                RESET_MODE_PRESERVE,
                rateLimitOps, bandwidthLimitBytesPerSecond, spoolLimitBytes, fullApplyConcurrency,
                fullApplyPipelineSize, incrementalApplyPipelineSize, BUFFER_MODE_SPOOL, desiredAction, writeFenced,
                writeFenceNote, blockedReason, null, fullSyncEpoch, lastRpoSeconds, lastError, version, createdAt,
                updatedAt, finishedAt);
    }

    public SyncTask withStatus(SyncTaskStatus target, String desired, String blocked, String error, Long rpo) {
        Instant now = Instant.now();
        return new SyncTask(id, taskNo, relationId, sourceClusterId, targetClusterId, purpose, syncMode, target,
                toolType,
                sourceDb, targetDb, includePatternsJson, excludePatternsJson, commandPolicyJson, resetMode,
                rateLimitOps, bandwidthLimitBytesPerSecond,
                spoolLimitBytes, fullApplyConcurrency, fullApplyPipelineSize, incrementalApplyPipelineSize,
                bufferMode, desired, writeFenced, writeFenceNote, blocked, assignedWorker, fullSyncEpoch,
                rpo == null ? lastRpoSeconds : rpo, error, version, createdAt, now, target.terminal() ? now : null);
    }

    public SyncTask withResetMode(String mode) {
        return new SyncTask(id, taskNo, relationId, sourceClusterId, targetClusterId, purpose, syncMode, status,
                toolType, sourceDb, targetDb, includePatternsJson, excludePatternsJson, commandPolicyJson, mode,
                rateLimitOps, bandwidthLimitBytesPerSecond, spoolLimitBytes, fullApplyConcurrency,
                fullApplyPipelineSize, incrementalApplyPipelineSize, bufferMode, desiredAction, writeFenced,
                writeFenceNote, blockedReason, assignedWorker, fullSyncEpoch, lastRpoSeconds, lastError, version,
                createdAt, updatedAt, finishedAt);
    }

    public SyncTask withAssignedWorker(String worker) {
        return new SyncTask(id, taskNo, relationId, sourceClusterId, targetClusterId, purpose, syncMode, status,
                toolType, sourceDb, targetDb, includePatternsJson, excludePatternsJson, commandPolicyJson,
                resetMode, rateLimitOps, bandwidthLimitBytesPerSecond, spoolLimitBytes, fullApplyConcurrency,
                fullApplyPipelineSize, incrementalApplyPipelineSize, bufferMode, desiredAction, writeFenced,
                writeFenceNote, blockedReason, worker, fullSyncEpoch, lastRpoSeconds, lastError, version, createdAt,
                updatedAt, finishedAt);
    }

    private static String normalizeResetMode(String value) {
        if (value == null || value.isBlank())
            return RESET_MODE_PRESERVE;
        String normalized = value.trim().toUpperCase(Locale.ROOT);
        if (!RESET_MODE_PRESERVE.equals(normalized) && !RESET_MODE_FLUSH.equals(normalized))
            throw new IllegalArgumentException("invalid sync task reset mode: " + value);
        return normalized;
    }

    /** Keep reading all supported modes even while creation of new HYBRID tasks is disabled. */
    public static String normalizeBufferMode(String value) {
        if (value == null || value.isBlank())
            return BUFFER_MODE_SPOOL;
        String normalized = value.trim().toUpperCase(Locale.ROOT);
        if (!BUFFER_MODE_SPOOL.equals(normalized) && !BUFFER_MODE_MEMORY.equals(normalized)
                && !BUFFER_MODE_HYBRID.equals(normalized))
            throw new IllegalArgumentException("invalid sync task buffer mode: " + value);
        return normalized;
    }
}
