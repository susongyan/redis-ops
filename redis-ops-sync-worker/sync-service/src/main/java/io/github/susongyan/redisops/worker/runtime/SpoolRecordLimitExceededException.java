package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RespProtocolException;

/**
 * Raised when a complete on-disk spool record exceeds the configured read limit (ADR-051). Unlike a
 * torn tail or corrupt framing error, {@link EncryptedSpool} never truncates a segment on this
 * exception so lowering {@code sync.engine.replication-max-frame-bytes} across a restart cannot
 * discard acknowledged records.
 */
public final class SpoolRecordLimitExceededException extends RespProtocolException {
    public SpoolRecordLimitExceededException(String message) {
        super(message);
    }
}
