package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;

import java.io.IOException;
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
 * Budgets per batch: the target session is rebuilt at most {@value #MAX_REBUILDS} times, and the
 * business commands are resent at most {@value #MAX_RESENDS} times, because every resend repeats
 * whatever landed the first time. Anything beyond that blocks the task and keeps its keys. Every
 * failed attempt is logged with its cause chain, and the block that ends the budget carries the
 * last failure as its cause (ADR-041 §2).
 */
final class TargetBatchApplier {
    private static final Logger log = LoggerFactory.getLogger(TargetBatchApplier.class);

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

        SessionBatch(Supplier<TargetCommandSession> session, List<CommandPlan.PlannedCommand> commands) {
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
            session.get().applyMulti(commands, fence, leaseGuard);
        }

        @Override
        public void writeCursor(TargetCheckpoint next, LeaseGuard leaseGuard) throws IOException {
            session.get().writeCursor(next, leaseGuard);
        }
    }

    static final int MAX_REBUILDS = 3;
    static final int MAX_RESENDS = 1;
    static final Duration REBUILD_PAUSE = Duration.ofSeconds(1);
    static final Duration TRANSIENT_PAUSE = Duration.ofSeconds(1);

    private final Reconnect reconnect;
    private final Events events;
    private final Pause pause;

    TargetBatchApplier(Reconnect reconnect, Events events) {
        this(reconnect, events, TargetBatchApplier::pause);
    }

    TargetBatchApplier(Reconnect reconnect, Events events, Pause pause) {
        this.reconnect = reconnect;
        this.events = events;
        this.pause = pause;
    }

    TargetCheckpoint apply(Batch batch, TargetCheckpoint next, TargetFence fence, LeaseGuard leaseGuard)
            throws IOException {
        boolean sent = batch.pendingCommands() == 0;
        boolean businessRead = batch.pendingCommands() == 0;
        int rebuilds = 0;
        int resends = 0;
        Throwable lastFailure = null;
        while (true) {
            try {
                CursorDecision decision = CursorDecision.of(batch.readControlState(leaseGuard), next,
                        fence);
                if (decision.sendCommands() && !businessRead) {
                    if (sent) {
                        // Repeating a batch that may have landed: allowed once, never twice.
                        if (resends >= MAX_RESENDS)
                            throw blocked(lastFailure);
                        resends++;
                        events.event("TARGET_BATCH_RESENT commands=" + batch.pendingCommands()
                                + batch.resendDetail() + " reason="
                                + (lastFailure instanceof TargetCommandRejectedException
                                        ? "transient"
                                        : "connection"));
                    }
                    // Counted as sent before it goes out: a lost reply says nothing about whether it landed.
                    sent = true;
                    batch.send(fence, leaseGuard);
                    businessRead = true;
                }
                if (decision.writeCursor())
                    batch.writeCursor(decision.outcome(), leaseGuard);
                return decision.outcome();
            } catch (TargetCommandRejectedException rejected) {
                events.event(rejected.eventLine());
                lastFailure = rejected;
                log.warn("The target refused a command of an incremental batch ({}): {}", rejected.errorClass(),
                        FailureDetail.describe(rejected));
                if (rejected.errorClass() == TargetErrorClass.PERMANENT || resends >= MAX_RESENDS)
                    throw blocked(rejected);
                // The refused command did not execute; wait for the cause to clear, then resend.
                pause.pause(TRANSIENT_PAUSE, leaseGuard);
                businessRead = false;
            } catch (IOException | RespProtocolException error) {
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

    /**
     * Closes nothing itself: the session that failed is replaced by {@link Reconnect}, which
     * writes nothing before the fresh session has read the target state.
     */
    private void rebuild(LeaseGuard leaseGuard) throws IOException {
        IOException last = null;
        for (int attempt = 1; attempt <= MAX_REBUILDS; attempt++) {
            if (attempt > 1)
                pause.pause(REBUILD_PAUSE, leaseGuard);
            try {
                reconnect.reopen();
                return;
            } catch (IOException error) {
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
