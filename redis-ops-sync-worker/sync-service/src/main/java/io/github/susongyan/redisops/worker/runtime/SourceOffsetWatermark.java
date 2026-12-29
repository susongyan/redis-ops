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
import java.util.OptionalLong;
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
 *
 * <p>
 * Right after the offset, on the same connection, it also reads the source's wall clock with
 * {@code TIME} (ADR-053): the difference to the local clock is what turns relative TTLs into absolute
 * ones. It is a difference of two running clocks, so one reading serves for long: it is read at the
 * first {@link #read()} of a watermark, again after every reconnect — the new node has a clock of its
 * own — and from then on at most once a minute, which covers a step of the local clock. That reading is
 * best effort — a source that cannot answer keeps the previous one and is counted, nothing else.
 */
final class SourceOffsetWatermark implements AutoCloseable {
    /** What the watermark needs from a connection to the source; {@link TargetCommandSession} is one. */
    interface Session extends AutoCloseable {
        /**
         * Replication id and offset of the connected node as a master reports them; empty when it is
         * not a master or reports no offset, which proves nothing either way.
         */
        Optional<MasterOffset> replicationOffset() throws IOException;

        default boolean demoted() {
            return false;
        }

        /**
         * Wall-clock time of the connected node in milliseconds since the epoch, as {@code TIME}
         * reports it; empty when it does not answer with one.
         */
        OptionalLong sourceTimeMillis() throws IOException;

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

    /**
     * The source's wall clock minus the local one, in milliseconds, at the moment the reply arrived
     * (ADR-053). A difference of two running clocks, so it stays usable far longer than an offset
     * reading: clocks drift by parts per million.
     */
    record ClockReading(long offsetMillis, Instant readAt) {
    }

    /**
     * What {@link #clockOffsetMillis()} answers before the first reading of the source's clock
     * (ADR-053). Not {@code -1}: that is a difference of one millisecond, which a reading can have.
     */
    static final long NO_READING = Long.MIN_VALUE;
    /** A reading older than this says nothing about now: the reader reads once a second. */
    static final Duration FRESH_FOR = Duration.ofSeconds(3);
    /** How long a failed reading waits before the next attempt. */
    static final Duration RETRY_AFTER = Duration.ofSeconds(5);
    /** How long the source's clock serves before it is asked for again (ADR-053). */
    static final long CLOCK_REFRESH_NANOS = TimeUnit.SECONDS.toNanos(60);
    private static final long MIN_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long REPORT_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);

    private final Opener opener;
    private final Counter failed;
    private final Consumer<Throwable> reporter;
    private final Counter clockFailed;
    private final LongSupplier nanoTime;
    private final Clock clock;
    private volatile Session session;
    private volatile Watermark watermark;
    private volatile ClockReading clockReading;
    private volatile boolean closed;
    /** The connection was dropped: the next node may have another clock, so the clock is read again. */
    private volatile boolean clockRefreshForced;
    private long lastAttemptNanos;
    private long retryNotBeforeNanos;
    private long lastReportNanos;
    /** When the source's clock last answered; the reader's thread only. */
    private long clockReadNanos;
    private boolean attempted;
    private boolean reported;

    SourceOffsetWatermark(Opener opener, Counter failed, Consumer<Throwable> reporter, Counter clockFailed) {
        this(opener, failed, reporter, clockFailed, System::nanoTime, Clock.systemUTC());
    }

    SourceOffsetWatermark(Opener opener, Counter failed, Consumer<Throwable> reporter, Counter clockFailed,
            LongSupplier nanoTime, Clock clock) {
        this.opener = opener;
        this.failed = failed;
        this.reporter = reporter;
        this.clockFailed = clockFailed;
        this.nanoTime = nanoTime;
        this.clock = clock;
    }

    /**
     * Reads the offset unless the last attempt is under a second old or a failure backed off, then
     * the source's clock on the same connection. Reader thread only; never throws.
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
            return;
        }
        readClock(current);
    }

    /**
     * The source's clock, right after its offset — asked for when there is no reading yet, after
     * the connection was dropped, or when the last one is {@link #CLOCK_REFRESH_NANOS} old; the
     * reading in place serves meanwhile. Best effort (ADR-053): a source that cannot answer
     * {@code TIME} keeps the last reading and is counted, nothing else — no backoff, no report, no
     * effect on the offset reading — and is asked again at the next read. A dropped connection is
     * dropped here too, so that the next reading opens a fresh one instead of failing on the dead one.
     */
    private void readClock(Session current) {
        if (clockReading != null && !clockRefreshForced && nanoTime.getAsLong() - clockReadNanos < CLOCK_REFRESH_NANOS)
            return;
        long before = nanoTime.getAsLong();
        try {
            OptionalLong sourceTime = current.sourceTimeMillis();
            // Closed or moved to another node while asking: the answer is of no one's source.
            if (closed || current != session)
                return;
            if (sourceTime.isEmpty()) {
                clockFailed.increment();
                return;
            }
            // Half the round trip, in milliseconds, is how far the source's clock had got by the
            // time its answer arrived here, where the local clock is read at that same moment.
            long roundTripMillis = (nanoTime.getAsLong() - before) / 2_000_000;
            clockReading = new ClockReading(sourceTime.getAsLong() + roundTripMillis - clock.millis(),
                    Instant.now(clock));
            clockReadNanos = nanoTime.getAsLong();
            clockRefreshForced = false;
        } catch (IOException dropped) {
            if (closed || current != session)
                return;
            clockFailed.increment();
            reset();
        } catch (RuntimeException refused) {
            // An error reply, an ACL, a renamed command: the connection is fine, the clock is not had.
            if (closed || current != session)
                return;
            clockFailed.increment();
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
     * The source's wall clock minus the local one, in milliseconds (ADR-053); {@link #NO_READING}
     * before the first reading. A source that cannot answer {@code TIME} leaves the previous reading
     * in place.
     */
    long clockOffsetMillis() {
        ClockReading reading = clockReading;
        return reading == null ? NO_READING : reading.offsetMillis();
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
     * Drops the connection; the next read opens one to the node that is the source by then, and asks
     * it for its clock again (ADR-053). Safe while the reader is reading: that reading fails, and the
     * failure is not counted as the source's.
     */
    void reset() {
        Session current = session;
        session = null;
        clockRefreshForced = true;
        if (current != null)
            current.close();
    }

    /** Called after the old reader exits. A new replication input cannot reuse its proof of zero lag. */
    void retireInput() {
        reset();
        watermark = null;
        clockReading = null;
        attempted = false;
        retryNotBeforeNanos = 0;
    }

    /** The error word for events and logs: a Redis reply's first word, or an IO failure's exception name. */
    static String describe(Throwable error) {
        if (error instanceof RedisErrorException reply)
            return TargetErrorClass.errorWord(new RespValue.Error(reply.errorText())).orElse("ERR");
        return error.getClass().getSimpleName();
    }
    boolean demoted() {
        Session current = session;
        return current != null && current.demoted();
    }
}
