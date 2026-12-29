package io.github.susongyan.redisops.worker.runtime;

public sealed class SyncBlockedException extends RuntimeException permits SpoolGapException {
    private final String reason;

    public SyncBlockedException(String reason, String message) {
        super(message);
        this.reason = reason;
    }

    /** The failure behind the block rides along, so every record of it carries its cause chain (ADR-041 §2). */
    public SyncBlockedException(String reason, String message, Throwable cause) {
        super(message, cause);
        this.reason = reason;
    }

    public String reason() {
        return reason;
    }
}
