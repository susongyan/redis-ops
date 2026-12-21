package io.github.susongyan.redisops.worker.runtime;

import java.time.Duration;

/**
 * The cursor write a fully skipped batch defers (ADR-040 §3): the in-memory offset advances at
 * once and the target cursor follows with the next batch that carries commands, or on its own
 * once the apply loop has been idle for {@link #IDLE_FLUSH}, or before a pause, finish or drain —
 * whichever comes first. Nothing but the apply thread marks or flushes, so there is no
 * synchronization; a crash before the write costs a replay of the skipped commands only.
 */
final class DeferredCursor {
    static final Duration IDLE_FLUSH = Duration.ofSeconds(5);
    private static final long NONE = -1;
    private long offset = NONE;
    private long markedAtNanos;

    /** The cursor must reach {@code offset}; the first mark of a quiet period starts the idle clock. */
    void mark(long offset, long nowNanos) {
        if (this.offset == NONE)
            markedAtNanos = nowNanos;
        this.offset = Math.max(this.offset, offset);
    }

    boolean dirty() {
        return offset != NONE;
    }

    /** True when nothing carrying came for {@link #IDLE_FLUSH} since the first deferred mark. */
    boolean due(long nowNanos) {
        return offset != NONE && nowNanos - markedAtNanos >= IDLE_FLUSH.toNanos();
    }

    /** The offset the next cursor write must carry. */
    long offset() {
        if (offset == NONE)
            throw new IllegalStateException("no deferred cursor write");
        return offset;
    }

    /** A confirmed write put the cursor at {@code writtenOffset} or beyond: nothing left to defer. */
    void written(long writtenOffset) {
        if (offset != NONE && writtenOffset >= offset)
            offset = NONE;
    }
}
