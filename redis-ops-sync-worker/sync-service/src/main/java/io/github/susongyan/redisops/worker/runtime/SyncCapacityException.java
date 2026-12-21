package io.github.susongyan.redisops.worker.runtime;

/**
 * Raised when this worker already has {@code max-concurrent-tasks} runners occupying concurrency
 * slots. Unlike an execution failure, this is a benign backpressure signal: the task stays in its
 * current status and its control job is deferred without consuming retry attempts (ADR-050).
 */
class SyncCapacityException extends IllegalStateException {
    private static final String DEFAULT_MESSAGE = "sync worker concurrency limit reached";
    private final long suggestedDelaySeconds;

    SyncCapacityException() {
        this(DEFAULT_MESSAGE, -1);
    }

    SyncCapacityException(String message, long suggestedDelaySeconds) {
        super(message);
        this.suggestedDelaySeconds = suggestedDelaySeconds;
    }

    static SyncCapacityException immediateHandover(String message) {
        return new SyncCapacityException(message, 1);
    }

    /**
     * Positive override (e.g. 1s right after releasing a lease for handover), or {@code <= 0} for the default defer
     * delay.
     */
    long suggestedDelaySeconds() {
        return suggestedDelaySeconds;
    }
}
