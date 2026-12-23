package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;

import java.io.EOFException;
import java.io.IOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Applies one incremental batch with the bounded recovery of ADR-040 §5 and §6. The three stages
 * of the protocol are driven here rather than inside the target because a lost connection means
 * different things per stage: before the business commands nothing landed, after them every
 * business reply was read and only the cursor write is missing. A standalone target and a Cluster
 * router both expose their stages as a {@link Batch}.
 *
 * Budgets per batch: failed writes allow {@value #MAX_REBUILDS} rebuilds, and the
 * business commands are resent at most {@value #MAX_RESENDS} times, because every resend repeats
 * whatever landed the first time. ADR-059 allows a durable receiver to keep waiting for
 * connectivity without renewing either write budget.
 */
final class TargetBatchApplier {
    private static final Logger log = LoggerFactory.getLogger(TargetBatchApplier.class);

    interface OutageWait {
        void await(int attempt, boolean pendingWrite);
    }

    interface Reconnect {
        void reopen() throws IOException;
    }

    /** Receives task event lines; the caller adds the actor. */
    interface Events {
        void event(String line);
    }

    /** How the applier waits; the production one parks, bounded by the lease. */
    interface Pause {
        void pause(Duration duration, LeaseGuard leaseGuard);
    }

    /**
     * One batch on its way to the target: the stages of ADR-040 §3, without any recovery. The
     * applier calls {@link #readControlState} before every attempt; {@link #send} only sends what
     * an earlier attempt did not read back completely, so a resend after a lost connection repeats
     * nothing that is known to have landed.
     */
    interface Batch {
        /** Commands whose replies were not read back yet: the whole batch until the first send. */
        int pendingCommands();

        /** The detail a resend event adds after the command count; empty for a single target. */
        default String resendDetail() {
            return "";
        }

        TargetCommandSession.ControlState readControlState(LeaseGuard leaseGuard) throws IOException;

        /** Open pending node connections before spending the single business resend. */
        default void prepareRetry(LeaseGuard leaseGuard) throws IOException {
        }

        /** {@code fence} is the fence the batch was validated against (ADR-040 §3 step 1). */
        void send(TargetFence fence, LeaseGuard leaseGuard) throws IOException;

        void writeCursor(TargetCheckpoint next, LeaseGuard leaseGuard) throws IOException;
    }

    /**
     * The batch of one standalone session (ADR-040 §3). Every stage asks the supplier for the
     * session: a rebuilt session is a new object, and the batch must not stay bound to the closed
     * one. A standalone batch is sent as a whole, so a resend repeats all of it.
     */
    static final class SessionBatch implements Batch {
        private final Supplier<TargetCommandSession> session;
        private final List<CommandPlan.PlannedCommand> commands;

        private final boolean transaction;

        SessionBatch(Supplier<TargetCommandSession> session, List<CommandPlan.PlannedCommand> commands) {
            this(session, commands, false);
        }

        SessionBatch(Supplier<TargetCommandSession> session, List<CommandPlan.PlannedCommand> commands,
                boolean transaction) {
            this.transaction = transaction;
            this.session = session;
            this.commands = List.copyOf(commands);
        }

        @Override
        public int pendingCommands() {
            return commands.size();
        }

        @Override
        public TargetCommandSession.ControlState readControlState(LeaseGuard leaseGuard) throws IOException {
            return session.get().readControlState(leaseGuard);
        }

        @Override
        public void send(TargetFence fence, LeaseGuard leaseGuard) throws IOException {
            if (transaction) {
                session.get().applyMulti(commands, fence, leaseGuard);
                return;
            }
            try {
                session.get().applyPipeline(commands, leaseGuard);
            } catch (TargetCommandRejectedException rejected) {
                throw rejected.beside(commands.size() - rejected.rejected());
            }
        }

        @Override
        public void writeCursor(TargetCheckpoint next, LeaseGuard leaseGuard) throws IOException {
            session.get().writeCursor(next, leaseGuard);
        }
    }

    /** The window may accept more source reads before the same cursor confirmation. Never guess its last reply. */
    interface ProgressiveBatch extends Batch {
        TargetCheckpoint contiguousCheckpoint();
    }

    static final int MAX_REBUILDS = 3;
    static final int MAX_RESENDS = 1;
    static final Duration REBUILD_PAUSE = Duration.ofSeconds(1);
    static final Duration TRANSIENT_PAUSE = Duration.ofSeconds(1);

    private final Reconnect reconnect;
    private final Events events;
    private final Pause pause;
    private final int maxResends;

    TargetBatchApplier(Reconnect reconnect, Events events) {
        this(reconnect, events, TargetBatchApplier::pause);
    }

    TargetBatchApplier(Reconnect reconnect, Events events, Pause pause) {
        this(reconnect, events, pause, MAX_RESENDS);
    }

    TargetBatchApplier(Reconnect reconnect, Events events, int maxResends) {
        this(reconnect, events, TargetBatchApplier::pause, maxResends);
    }

    private TargetBatchApplier(Reconnect reconnect, Events events, Pause pause, int maxResends) {
        this.maxResends = maxResends;
        this.reconnect = reconnect;
        this.events = events;
        this.pause = pause;
    }

    TargetCheckpoint apply(Batch batch, TargetCheckpoint next, TargetFence fence, LeaseGuard leaseGuard)
            throws IOException {
        return apply(batch, next, fence, leaseGuard, null, null);
    }

    TargetCheckpoint apply(Batch batch, TargetCheckpoint next, TargetFence fence, LeaseGuard leaseGuard,
            TargetCheckpoint previous, OutageWait outage) throws IOException {
        int attempts = 0;
        boolean reopen = false;
        boolean cursorAttempted = false;
        boolean pendingWrite = false;
        boolean sent = batch.pendingCommands() == 0;
        boolean businessRead = batch.pendingCommands() == 0;
        int rebuilds = 0;
        int resends = 0;
        Throwable lastFailure = null;
        while (true) {
            boolean writing = false;
            try {
                if (reopen) {
                    leaseGuard.assertValid();
                    reconnect.reopen();
                    reopen = false;
                }
                var state = batch.readControlState(leaseGuard);
                CursorDecision decision = CursorDecision.of(state, next, fence);
                // A MOVED can change the anchor without a network retry. Whenever a confirmed
                // baseline exists, verify it on every read before either sending or skipping.
                if (previous != null) {
                    leaseGuard.assertValid();
                    verifyRecovery(state, previous, cursorAttempted ? next : null);
                }
                if (decision.sendCommands() && !businessRead) {
                    if (sent) {
                        // Repeating a batch that may have landed: allowed once, never twice.
                        if (resends >= maxResends)
                            throw blocked(lastFailure);
                        if (attempts > 0)
                            batch.prepareRetry(leaseGuard);
                        resends++;
                        events.event("TARGET_BATCH_RESENT commands=" + batch.pendingCommands()
                                + batch.resendDetail() + " reason="
                                + (lastFailure instanceof TargetCommandRejectedException
                                        ? "transient"
                                        : "connection"));
                    }
                    // Counted as sent before it goes out: a lost reply says nothing about whether it landed.
                    writing = true;
                    pendingWrite = true;
                    sent = true;
                    batch.send(fence, leaseGuard);
                    businessRead = true;
                    if (batch instanceof ProgressiveBatch window) {
                        // Retain this exact position through a lost metadata reply. A later group's
                        // success cannot advance the checkpoint across a hole in the source stream.
                        next = window.contiguousCheckpoint();
                        decision = new CursorDecision(next, false, true);
                    }
                }
                if (decision.writeCursor()) {
                    writing = true;
                    pendingWrite = true;
                    cursorAttempted = true;
                    batch.writeCursor(decision.outcome(), leaseGuard);
                }
                if (attempts > 0)
                    log.info("Target batch confirmed after {} network retries", attempts);
                return decision.outcome();
            } catch (TargetCommandRejectedException rejected) {
                events.event(rejected.eventLine());
                lastFailure = rejected;
                log.warn("The target refused a command of an incremental batch ({}): {}", rejected.errorClass(),
                        FailureDetail.describe(rejected));
                if (rejected.errorClass() == TargetErrorClass.PERMANENT || resends >= maxResends
                        || (batch instanceof SessionBatch && rejected.partial()))
                    throw blocked(rejected);
                // The refused command did not execute; wait for the cause to clear, then resend.
                pause.pause(TRANSIENT_PAUSE, leaseGuard);
                businessRead = false;
            } catch (IOException | RespProtocolException error) {
                if (previous != null && outage != null && transportFailure(error)) {
                    // Only waiting for a connection or reading control state is unbounded. Keep this
                    // very Batch, including its node confirmations, even across long outages.
                    if (writing) {
                        lastFailure = error;
                        if (rebuilds++ >= MAX_REBUILDS)
                            throw blocked(error);
                    }
                    if (attempts == 0)
                        log.warn("Target disconnected during SPOOL replay, retaining the current batch: {}",
                                FailureDetail.describe(error));
                    leaseGuard.assertValid();
                    outage.await(++attempts, pendingWrite);
                    reopen = true;
                    continue;
                }
                lastFailure = error;
                if (rebuilds >= MAX_REBUILDS) {
                    log.error("The target session failed {} times while one incremental batch was in flight; "
                            + "the task blocks and keeps its keys: {}", rebuilds + 1, FailureDetail.describe(error),
                            error);
                    throw blocked(error);
                }
                rebuilds++;
                log.warn("The target session failed while an incremental batch was in flight; it is rebuilt ({} "
                        + "of {}) and the batch outcome is read back before anything is repeated: {}", rebuilds,
                        MAX_REBUILDS, FailureDetail.describe(error), error);
                rebuild(leaseGuard);
            }
        }
    }

    private static boolean transportFailure(Throwable failure) {
        for (Throwable cause = failure; cause instanceof IOException; cause = cause.getCause()) {
            if (cause instanceof SocketException || cause instanceof SocketTimeoutException
                    || cause instanceof EOFException || cause instanceof UnknownHostException)
                return true;
        }
        return false;
    }

    private static void verifyRecovery(TargetCommandSession.ControlState state, TargetCheckpoint previous,
            TargetCheckpoint submitted) {
        TargetCheckpoint cursor = state.cursor().orElse(null);
        if (!samePosition(cursor, previous) && !samePosition(cursor, submitted))
            throw new SyncBlockedException("BLOCKED_RESERVED_NAMESPACE",
                    "target checkpoint no longer matches the confirmed or submitted position");
    }

    private static boolean samePosition(TargetCheckpoint a, TargetCheckpoint b) {
        return a != null && b != null && a.appliedOffset() == b.appliedOffset()
                && a.generation() == b.generation() && a.epoch().equals(b.epoch())
                && a.sourceDatabase() == b.sourceDatabase()
                && java.util.Objects.equals(a.replicationId(), b.replicationId());
    }

    /**
     * Closes nothing itself: the session that failed is replaced by {@link Reconnect}, which
     * writes nothing before the fresh session has read the target state.
     */
    private void rebuild(LeaseGuard leaseGuard) throws IOException {
        Throwable last = null;
        for (int attempt = 1; attempt <= MAX_REBUILDS; attempt++) {
            if (attempt > 1)
                pause.pause(REBUILD_PAUSE, leaseGuard);
            try {
                reconnect.reopen();
                return;
            } catch (IOException | RespProtocolException error) {
                last = error;
                log.warn("The target session cannot be reopened after a lost incremental batch ({} of {}): {}",
                        attempt, MAX_REBUILDS, FailureDetail.describe(error), error);
            }
        }
        throw new SyncBlockedException("BLOCKED_TARGET_UNREACHABLE",
                "the target session could not be reopened after a lost batch", last);
    }

    /** The failure that spent the batch's budget; the last error is its cause (ADR-041 §2). */
    private static SyncBlockedException blocked(Throwable cause) {
        if (cause instanceof TargetCommandRejectedException rejected)
            // The key and the server's text stay in the poison event alone (ADR-040 §6).
            return new SyncBlockedException("BLOCKED_TARGET_COMMAND_REJECTED",
                    "the target kept refusing a command of the batch: " + rejected.getMessage());
        return new SyncBlockedException("BLOCKED_TARGET_UNREACHABLE",
                "the target could not be reached and the outcome of the batch stays unconfirmed", cause);
    }

    /**
     * Waits, but not past the lease: an expired or revoked lease ends the wait with
     * {@link LeaseGuard.LeaseLostException}.
     */
    static void pause(Duration duration, LeaseGuard leaseGuard) {
        leaseGuard.assertValid();
        LockSupport.parkNanos(duration.toNanos());
        leaseGuard.assertValid();
    }
}
