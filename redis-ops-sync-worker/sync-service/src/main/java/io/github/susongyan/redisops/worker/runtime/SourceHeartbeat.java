package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RedisErrorException;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;
import io.micrometer.core.instrument.Counter;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * The task's heartbeat key on the source, written at most once a second. The write is not on the
 * data path: the runner only reads the same key back from the replication stream as its lag
 * watermark. A source that refuses it for a reason that clears by itself - a Cluster in FAIL state
 * for one node timeout, LOADING while a node restarts, MISCONF, a dropped connection - must
 * therefore not fail a task whose replication link is still delivering. Such a refusal is retried
 * on the next tick and counted, so the lag grows from the last heartbeat that landed, which is
 * what the platform should see. One immediate retry on a refreshed session still covers MOVED
 * after a source failover. Only a reply the source will give again (ADR-040 §6: every class not
 * known transient) escapes to the caller, as does a blocked endpoint refresh.
 */
final class SourceHeartbeat {
    /** What the heartbeat needs from a connection to the source; {@link TargetCommandSession} is one. */
    interface Session extends AutoCloseable {
        void writeHeartbeat(long timestampMillis) throws IOException;

        @Override
        void close();
    }

    /** Opens a session to the source's current heartbeat endpoint. */
    @FunctionalInterface
    interface Opener {
        Session open() throws IOException;
    }

    /** Re-resolves that endpoint; a failover may have moved it. */
    @FunctionalInterface
    interface Refresher {
        void refresh() throws IOException;
    }

    private static final long MIN_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long REPORT_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);

    private final Opener opener;
    private final Refresher refresher;
    private final Counter deferred;
    private final Consumer<Throwable> reporter;
    private final LongSupplier nanoTime;
    private volatile Session session;
    private volatile boolean closed;
    private long lastAttemptNanos;
    private long lastReportNanos;
    private boolean attempted;
    private boolean reported;

    SourceHeartbeat(Opener opener, Refresher refresher, Counter deferred, Consumer<Throwable> reporter)
            throws IOException {
        this(opener, refresher, deferred, reporter, System::nanoTime);
    }

    SourceHeartbeat(Opener opener, Refresher refresher, Counter deferred, Consumer<Throwable> reporter,
            LongSupplier nanoTime) throws IOException {
        this.opener = opener;
        this.refresher = refresher;
        this.deferred = deferred;
        this.reporter = reporter;
        this.nanoTime = nanoTime;
        this.session = opener.open();
    }

    /** Writes the heartbeat unless the last attempt is under a second old; never blocks on a transient refusal. */
    void write() throws IOException {
        long now = nanoTime.getAsLong();
        if (closed || attempted && now - lastAttemptNanos < MIN_INTERVAL_NANOS)
            return;
        attempted = true;
        lastAttemptNanos = now;
        try {
            if (session == null)
                session = opener.open();
            session.writeHeartbeat(System.currentTimeMillis());
        } catch (IOException | RespProtocolException firstFailure) {
            // Redis error replies surface as RespProtocolException (MOVED after a source failover),
            // not as IOException: re-resolve the endpoint and retry those too.
            reset();
            if (closed)
                return;
            try {
                refresher.refresh();
                session = opener.open();
                session.writeHeartbeat(System.currentTimeMillis());
            } catch (IOException | RespProtocolException retryFailure) {
                if (!clearsByItself(retryFailure)) {
                    retryFailure.addSuppressed(firstFailure);
                    throw retryFailure;
                }
                deferred.increment();
                if (!reported || now - lastReportNanos >= REPORT_INTERVAL_NANOS) {
                    reported = true;
                    lastReportNanos = now;
                    reporter.accept(retryFailure);
                }
                reset();
            }
        }
    }

    /** Terminal: nothing is written afterwards, even if the caller's reader thread is still in write(). */
    void close() {
        closed = true;
        reset();
    }

    /** Drops the current session; the next write opens a new one against the refreshed endpoint. */
    void reset() {
        Session current = session;
        session = null;
        if (current != null)
            current.close();
    }

    /** IO failures and the transient words of the ADR-040 §6 table; every other reply is permanent. */
    static boolean clearsByItself(Throwable error) {
        return error instanceof IOException
                || error instanceof RedisErrorException reply && reply.errorClass() == TargetErrorClass.TRANSIENT;
    }

    /** The error word for events and logs: a Redis reply's first word, or an IO failure's exception name. */
    static String describe(Throwable error) {
        if (error instanceof RedisErrorException reply)
            return TargetErrorClass.errorWord(new RespValue.Error(reply.errorText())).orElse("ERR");
        return error.getClass().getSimpleName();
    }
}
