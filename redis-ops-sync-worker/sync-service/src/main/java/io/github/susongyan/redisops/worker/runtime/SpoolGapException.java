package io.github.susongyan.redisops.worker.runtime;

/** A missing published range. Only a live applier with a verified target cursor may replace the queue. */
final class SpoolGapException extends SyncBlockedException {
    SpoolGapException(String message, Throwable cause) {
        super("BLOCKED_REQUIRES_FULL_RESYNC", message, cause);
    }

    SpoolGapException(long after, long through) {
        this("the sync spool is missing the commands between offsets " + after + " and " + through, null);
    }
}
