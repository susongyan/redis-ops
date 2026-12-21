package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommandReader;
import io.github.susongyan.redisops.worker.protocol.SourceTransactionAssembler;

/**
 * Decoupled incremental replication, transaction assembly, and ordinary batch size limits (ADR-051).
 * The spool per-record read limit is never configured independently — it is always derived as
 * {@link #spoolRecordReadLimitBytes()} so replication read and spool replay cannot drift apart.
 */
public record ReplicationLimits(int maxFrameBytes, int maxArguments, int transactionMaxCommands,
        long transactionMaxBytes, long incrementalBatchMaxBytes) {

    public static final int MIN_FRAME_BYTES = 1024;
    public static final int MIN_ARGUMENTS = 16;
    public static final long MIN_TRANSACTION_BYTES = 1024;
    public static final long MIN_INCREMENTAL_BATCH_BYTES = 1024;
    public static final long MAX_INCREMENTAL_BATCH_BYTES = 512L * 1024 * 1024;
    public static final long DEFAULT_INCREMENTAL_BATCH_BYTES = 4L * 1024 * 1024;

    public ReplicationLimits {
        if (maxFrameBytes < MIN_FRAME_BYTES || maxFrameBytes > ReplicationCommandReader.HARD_MAX_FRAME_BYTES)
            throw new IllegalArgumentException(
                    "replicationMaxFrameBytes must be between " + MIN_FRAME_BYTES + " and "
                            + ReplicationCommandReader.HARD_MAX_FRAME_BYTES);
        if (maxArguments < MIN_ARGUMENTS || maxArguments > ReplicationCommandReader.HARD_MAX_ARGUMENTS)
            throw new IllegalArgumentException(
                    "replicationMaxArguments must be between " + MIN_ARGUMENTS + " and "
                            + ReplicationCommandReader.HARD_MAX_ARGUMENTS);
        if (transactionMaxCommands < 1 || transactionMaxCommands > SourceTransactionAssembler.HARD_MAX_COMMANDS)
            throw new IllegalArgumentException(
                    "transactionMaxCommands must be between 1 and " + SourceTransactionAssembler.HARD_MAX_COMMANDS);
        if (transactionMaxBytes < MIN_TRANSACTION_BYTES
                || transactionMaxBytes > SourceTransactionAssembler.HARD_MAX_BYTES)
            throw new IllegalArgumentException(
                    "transactionMaxBytes must be between " + MIN_TRANSACTION_BYTES + " and "
                            + SourceTransactionAssembler.HARD_MAX_BYTES);
        if (incrementalBatchMaxBytes < MIN_INCREMENTAL_BATCH_BYTES
                || incrementalBatchMaxBytes > MAX_INCREMENTAL_BATCH_BYTES)
            throw new IllegalArgumentException(
                    "incrementalApplyBatchMaxBytes must be between " + MIN_INCREMENTAL_BATCH_BYTES + " and "
                            + MAX_INCREMENTAL_BATCH_BYTES);
    }

    public static ReplicationLimits defaults() {
        return new ReplicationLimits(
                ReplicationCommandReader.DEFAULT_MAX_FRAME_BYTES,
                ReplicationCommandReader.DEFAULT_MAX_ARGUMENTS,
                SourceTransactionAssembler.DEFAULT_MAX_COMMANDS,
                SourceTransactionAssembler.DEFAULT_MAX_BYTES,
                DEFAULT_INCREMENTAL_BATCH_BYTES);
    }

    /** Derived spool read ceiling: {@code maxFrameBytes + 56} (worst-case plain/GCM framing overhead). */
    public long spoolRecordReadLimitBytes() {
        return EncryptedSpool.maxRecordBytesForFrame(maxFrameBytes);
    }
}
