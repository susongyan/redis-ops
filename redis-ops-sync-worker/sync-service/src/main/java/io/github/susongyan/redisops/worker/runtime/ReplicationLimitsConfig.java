package io.github.susongyan.redisops.worker.runtime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Single Spring configuration binding point for {@link ReplicationLimits} (ADR-051).
 */
@Component
class ReplicationLimitsConfig {
    private static final Logger log = LoggerFactory.getLogger(ReplicationLimitsConfig.class);

    private final ReplicationLimits limits;

    ReplicationLimitsConfig(
            @Value("${sync.engine.replication-max-frame-bytes:134217728}") int maxFrameBytes,
            @Value("${sync.engine.replication-max-arguments:1048576}") int maxArguments,
            @Value("${sync.engine.transaction-max-commands:100000}") int transactionMaxCommands,
            @Value("${sync.engine.transaction-max-bytes:134217728}") long transactionMaxBytes,
            @Value("${sync.engine.incremental-apply-batch-max-bytes:4194304}") long incrementalBatchMaxBytes,
            @Value("${sync.engine.segment-bytes:268435456}") long segmentBytes) {
        this.limits = new ReplicationLimits(maxFrameBytes, maxArguments, transactionMaxCommands,
                transactionMaxBytes, incrementalBatchMaxBytes);
        long derivedSpoolReadLimit = limits.spoolRecordReadLimitBytes();
        if (segmentBytes > 0 && derivedSpoolReadLimit > segmentBytes) {
            log.warn(
                    "Derived spool record read limit ({} bytes, replication-max-frame-bytes={} + {}) exceeds "
                            + "sync.engine.segment-bytes ({} bytes); oversized commands will occupy standalone "
                            + "segments and raise sync.engine.segment-bytes if frequent",
                    derivedSpoolReadLimit, maxFrameBytes, EncryptedSpool.MAX_RECORD_OVERHEAD_BYTES, segmentBytes);
        }
    }

    ReplicationLimits limits() {
        return limits;
    }
}
