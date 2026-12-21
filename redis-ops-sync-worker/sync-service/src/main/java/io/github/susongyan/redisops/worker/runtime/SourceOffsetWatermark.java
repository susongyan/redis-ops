package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RedisErrorException;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;
import io.micrometer.core.instrument.Counter;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * The source's replication offset, read with {@code INFO replication} at most once a second by the
 * replication reader, on a connection of its own (ADR-043 §2). The reader only records what the
 * source answered and when; the metric sampler on the apply thread decides whether that proves an
 * RPO of zero ({@link #provesZero}). Nothing here may change the state of the task: a source that
 * cannot answer {@code INFO} — {@code LOADING}, {@code CLUSTERDOWN}, an ACL, a dropped connection —
 * costs the RPO reading, not the sync. A failure therefore closes the session, is counted, is
 * reported at most once a minute and backs off for five seconds; it is never thrown.
 */
final class SourceOffsetWatermark implements AutoCloseable {
    /** What the watermark needs from a connection to the source; {@link TargetCommandSession} is one. */
    interface Session extends AutoCloseable {
        /**
         * Replication id and offset of the connected node as a master reports them; empty when it is
         * not a master or reports no offset, which proves nothing either way.
         */
        Optional<MasterOffset> replicationOffset() throws IOException;

        @Override
        void close();
    }

    /** Opens a connection to the source node the channel replicates from. */
    @FunctionalInterface
    interface Opener {
        Session open() throws IOException;
    }

    /** {@code master_replid} and {@code master_repl_offset}: the offset of the last byte the master propagated. */
    record MasterOffset(String replicationId, long offset) {
    }

    /** One reading: what the source answered, and when the answer arrived. */
    record Watermark(MasterOffset offset, Instant readAt) {
    }

    /** A reading older than this says nothing about now: the reader reads once a second. */
    static final Duration FRESH_FOR = Duration.ofSeconds(3);
    /** How long a failed reading waits before the next attempt. */
    static final Duration RETRY_AFTER = Duration.ofSeconds(5);
    private static final long MIN_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long REPORT_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);

    private final Opener opener;
    private final Counter failed;
    private final Consumer<Throwable> reporter;
    private final LongSupplier nanoTime;
    private final Clock clock;
    private volatile Session session;
    private volatile Watermark watermark;
    private volatile boolean closed;
    private long lastAttemptNanos;
    private long retryNotBeforeNanos;
    private long lastReportNanos;
    private boolean attempted;
    private boolean reported;

    SourceOffsetWatermark(Opener opener, Counter failed, Consumer<Throwable> reporter) {
        this(opener, failed, reporter, System::nanoTime, Clock.systemUTC());
    }

    SourceOffsetWatermark(Opener opener, Counter failed, Consumer<Throwable> reporter, LongSupplier nanoTime,
            Clock clock) {
        this.opener = opener;
        this.failed = failed;
        this.reporter = reporter;
        this.nanoTime = nanoTime;
        this.clock = clock;
    }

    /**
     * Reads the offset unless the last attempt is under a second old or a failure backed off. Reader
     * thread only; never throws.
     */
    void read() {
        long tick = nanoTime.getAsLong();
        if (closed || attempted && tick - lastAttemptNanos < MIN_INTERVAL_NANOS || tick < retryNotBeforeNanos)
            return;
        attempted = true;
        lastAttemptNanos = tick;
        Session current = session;
        try {
            if (current == null)
                session = current = opener.open();
            Optional<MasterOffset> offset = current.replicationOffset();
            // A node that is not the master any more, or reports no offset, proves nothing.
            watermark = offset.map(value -> new Watermark(value, Instant.now(clock))).orElse(null);
        } catch (IOException | RuntimeException failure) {
            // Closed or dropped while reading: the failure is the closing, not the source.
            if (closed || current != session)
                return;
            reset();
            failed.increment();
            if (!reported || tick - lastReportNanos >= REPORT_INTERVAL_NANOS) {
                reported = true;
                lastReportNanos = tick;
                reporter.accept(failure);
            }
            retryNotBeforeNanos = tick + RETRY_AFTER.toNanos();
        }
    }

    /**
     * The last reading: null before the first one and after one that proved nothing. A failed reading
     * leaves the previous one in place; its age makes it unusable within seconds.
     */
    Watermark watermark() {
        return watermark;
    }

    /**
     * Whether the reading proves an RPO of zero for a channel that has applied {@code applied} under
     * {@code replicationId}, sampled at {@code now}: the reading is fresh, is of the same replication
     * id, and the applied offset covers it. {@code applied} only grows, so everything the source had
     * propagated at the reading is on the target — at the latest, which is the reading's own age.
     */
    static boolean provesZero(Watermark watermark, String replicationId, long applied, Instant now) {
        return watermark != null
                && applied >= watermark.offset().offset()
                && watermark.offset().replicationId().equals(replicationId)
                && Duration.between(watermark.readAt(), now).compareTo(FRESH_FOR) <= 0;
    }

    /**
     * Bytes the source had propagated at the last reading of the same replication id that the target
     * has not applied; this covers the bytes still on their way to the reader, which the in-worker
     * gap does not. Zero without such a reading.
     */
    static long outstanding(Watermark watermark, String replicationId, long applied) {
        if (watermark == null || !watermark.offset().replicationId().equals(replicationId))
            return 0;
        return Math.max(0, watermark.offset().offset() - applied);
    }

    /** Terminal: nothing is read afterwards, and a failure of the closing is not reported. */
    @Override
    public void close() {
        closed = true;
        reset();
    }

    /**
     * Drops the connection; the next read opens one to the node that is the source by then. Safe
     * while the reader is reading: that reading fails, and the failure is not counted as the source's.
     */
    void reset() {
        Session current = session;
        session = null;
        if (current != null)
            current.close();
    }

    /** The error word for events and logs: a Redis reply's first word, or an IO failure's exception name. */
    static String describe(Throwable error) {
        if (error instanceof RedisErrorException reply)
            return TargetErrorClass.errorWord(new RespValue.Error(reply.errorText())).orElse("ERR");
        return error.getClass().getSimpleName();
    }
}
