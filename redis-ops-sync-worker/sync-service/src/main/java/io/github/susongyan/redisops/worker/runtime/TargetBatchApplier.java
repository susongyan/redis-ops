package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

/**
 * Applies one incremental batch with the bounded recovery of ADR-040 §5 and §6. The three stages
 * of the protocol are driven here rather than inside the target because a lost connection means
 * different things per stage: before the business commands nothing landed, after them every
 * business reply was read and only the cursor write is missing. A standalone target and a Cluster
 * router both expose their stages as a {@link Batch}.
 *
 * Budgets per batch: the target session is rebuilt at most {@value #MAX_REBUILDS} times, and the
 * business commands are resent at most {@value #MAX_RESENDS} times, because every resend repeats
 * whatever landed the first time. Anything beyond that blocks the task and keeps its keys.
 */
final class TargetBatchApplier {
    interface Reconnect {
        void reopen() throws IOException;
    }

    /** Receives task event lines; the caller adds the actor. */
    interface Events {
        void event(String line);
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

    TargetBatchApplier(Reconnect reconnect, Events events) {
        this.reconnect = reconnect;
        this.events = events;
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
                if (rejected.errorClass() == TargetErrorClass.PERMANENT || resends >= MAX_RESENDS)
                    throw blocked(rejected);
                // The refused command did not execute; wait for the cause to clear, then resend.
                pause(TRANSIENT_PAUSE, leaseGuard);
                businessRead = false;
            } catch (IOException | RespProtocolException error) {
                lastFailure = error;
                if (rebuilds >= MAX_REBUILDS)
                    throw blocked(error);
                rebuilds++;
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
                pause(REBUILD_PAUSE, leaseGuard);
            try {
                reconnect.reopen();
                return;
            } catch (IOException error) {
                last = error;
            }
        }
        throw new SyncBlockedException("BLOCKED_TARGET_UNREACHABLE",
                "cannot reconnect to the target Redis after a lost batch"
                        + (last == null ? "" : ": " + last.getClass().getSimpleName()));
    }

    private static SyncBlockedException blocked(Throwable cause) {
        if (cause instanceof TargetCommandRejectedException rejected)
            return new SyncBlockedException("BLOCKED_TARGET_COMMAND_REJECTED", rejected.getMessage());
        return new SyncBlockedException("BLOCKED_TARGET_UNREACHABLE",
                "target Redis could not be reached and the batch outcome stays unconfirmed");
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
