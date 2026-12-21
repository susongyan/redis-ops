package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.runtime.TargetCommandSession.ControlState;
import io.github.susongyan.redisops.worker.runtime.TargetCommandSession.FencingException;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/** The decision table of ADR-040 §3 step 1, one case per row. */
class CursorDecisionTest {
    private static final TargetFence FENCE = new TargetFence("epoch", 1, "runtime", "worker", Instant.EPOCH);
    private static final TargetCheckpoint NEXT = checkpoint(1, 100);

    @Test
    void emptyTargetSendsTheBatchAndWritesTheCursor() {
        var decision = CursorDecision.of(state(FENCE, null), NEXT, FENCE);
        assertEquals(NEXT, decision.outcome());
        assertTrue(decision.sendCommands());
        assertTrue(decision.writeCursor());
    }

    @Test
    void missingOrForeignFenceRevokesTheWriter() {
        assertThrows(FencingException.class, () -> CursorDecision.of(state(null, NEXT), NEXT, FENCE));
        assertThrows(FencingException.class, () -> CursorDecision.of(
                state(new TargetFence("epoch", 1, "other-runtime", "worker", Instant.EPOCH), NEXT), NEXT, FENCE));
        assertThrows(FencingException.class, () -> CursorDecision.of(
                state(new TargetFence("epoch", 2, "runtime", "worker", Instant.EPOCH), NEXT), NEXT, FENCE));
    }

    @Test
    void cursorOfAnotherEpochBlocksOnTheReservedNamespace() {
        var blocked = assertThrows(SyncBlockedException.class,
                () -> CursorDecision.of(state(FENCE, checkpoint(1, 100, "other-epoch")), NEXT, FENCE));
        assertEquals("BLOCKED_RESERVED_NAMESPACE", blocked.reason());
    }

    @Test
    void cursorOfANewerGenerationRevokesTheWriter() {
        assertThrows(FencingException.class, () -> CursorDecision.of(state(FENCE, checkpoint(2, 50)), NEXT, FENCE));
    }

    @Test
    void reachedCursorMeansTheBatchAlreadyLanded() {
        var decision = CursorDecision.of(state(FENCE, checkpoint(1, 100)), NEXT, FENCE);
        assertFalse(decision.sendCommands());
        assertFalse(decision.writeCursor());
        assertEquals(100, decision.outcome().appliedOffset());
    }

    @Test
    void cursorAheadOfTheRequestIsAdoptedAsIs() {
        var decision = CursorDecision.of(state(FENCE, checkpoint(1, 150)), NEXT, FENCE);
        assertFalse(decision.sendCommands());
        assertFalse(decision.writeCursor());
        assertEquals(150, decision.outcome().appliedOffset());
    }

    @Test
    void sameOffsetFromAnOlderWriterOnlyMovesTheGenerationForward() {
        var decision = CursorDecision.of(state(FENCE, checkpoint(0, 100)), NEXT, FENCE);
        assertFalse(decision.sendCommands());
        assertTrue(decision.writeCursor());
        assertEquals(1, decision.outcome().generation());
        assertEquals(100, decision.outcome().appliedOffset());
    }

    @Test
    void olderCursorSendsTheBatchAndWritesTheCursor() {
        var decision = CursorDecision.of(state(FENCE, checkpoint(1, 40)), NEXT, FENCE);
        assertEquals(NEXT, decision.outcome());
        assertTrue(decision.sendCommands());
        assertTrue(decision.writeCursor());
    }

    private static ControlState state(TargetFence fence, TargetCheckpoint cursor) {
        return new ControlState(Optional.ofNullable(fence), Optional.ofNullable(cursor));
    }

    private static TargetCheckpoint checkpoint(long generation, long offset) {
        return checkpoint(generation, offset, "epoch");
    }

    private static TargetCheckpoint checkpoint(long generation, long offset, String epoch) {
        return new TargetCheckpoint(epoch, generation, "repl", offset, 0, Instant.EPOCH);
    }
}
