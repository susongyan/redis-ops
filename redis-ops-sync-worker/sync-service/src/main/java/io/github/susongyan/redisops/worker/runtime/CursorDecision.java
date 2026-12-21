package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.runtime.TargetCommandSession.ControlState;
import io.github.susongyan.redisops.worker.runtime.TargetCommandSession.FencingException;

import java.time.Instant;

/**
 * What an incremental batch does given the control state read in its WATCH window (ADR-040 §3
 * step 1). The fence must belong to this runtime and the cursor to this full sync epoch; a cursor
 * that already reached the batch offset means the batch was applied by an earlier attempt (a
 * replay after a crash or a lost reply) and is not sent again.
 *
 * @param outcome
 *            the checkpoint the caller takes as applied
 * @param sendCommands
 *            whether the batch's commands still have to be sent
 * @param writeCursor
 *            whether {@code outcome} still has to be written
 */
record CursorDecision(TargetCheckpoint outcome, boolean sendCommands, boolean writeCursor) {

    static CursorDecision of(ControlState state, TargetCheckpoint next, TargetFence expectedFence) {
        if (state.fence().isEmpty() || !state.fence().get().ownedBy(expectedFence))
            throw new FencingException("target fence no longer belongs to this worker runtime");
        if (state.cursor().isEmpty())
            return new CursorDecision(next, true, true);
        TargetCheckpoint cursor = state.cursor().get();
        if (!cursor.epoch().equals(next.epoch()))
            throw new SyncBlockedException("BLOCKED_RESERVED_NAMESPACE",
                    "target checkpoint belongs to another full sync epoch");
        if (cursor.generation() > next.generation())
            throw new FencingException("target checkpoint belongs to a newer worker generation");
        if (cursor.appliedOffset() > next.appliedOffset())
            return new CursorDecision(cursor, false, false);
        if (cursor.appliedOffset() == next.appliedOffset()) {
            if (cursor.generation() == next.generation())
                return new CursorDecision(cursor, false, false);
            // Same position, older writer: only the generation on the cursor moves forward.
            return new CursorDecision(new TargetCheckpoint(cursor.epoch(), next.generation(),
                    cursor.replicationId(), cursor.appliedOffset(), cursor.sourceDatabase(), Instant.now()),
                    false, true);
        }
        return new CursorDecision(next, true, true);
    }
}
