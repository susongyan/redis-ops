package io.github.susongyan.redisops.worker.protocol;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class SourceExecutionBatcherTest {
    @Test
    void separatesOrdinaryCommandsAndNeverAdvancesToOpenTransaction() {
        var batcher = new SourceExecutionBatcher();
        var first = batcher.accept(List.of(command(1, "INCR", "a"), command(2, "MULTI"), command(3, "INCR", "b")), 0);
        assertEquals(1, first.size());
        assertFalse(first.get(0).transaction());
        assertEquals(1, first.get(0).endOffset());
        assertTrue(batcher.hasOpenTransaction());
        // A replay re-feeds from the committed boundary and overlaps what was handed out: do not assemble or
        // apply the same prefix twice.
        var next = batcher.accept(List.of(command(2, "MULTI"), command(3, "INCR", "b"), command(4, "INCR", "c"),
                command(5, "EXEC"), command(6, "INCR", "d")), 1);
        assertEquals(2, next.size());
        assertTrue(next.get(0).transaction());
        assertEquals(2, next.get(0).commands().size());
        assertEquals(5, next.get(0).endOffset());
        assertFalse(next.get(1).transaction());
        assertEquals(6, next.get(1).endOffset());
    }
    @Test
    void restartReplaysOnlyFromCommittedBoundary() {
        var restarted = new SourceExecutionBatcher();
        var units = restarted.accept(List.of(command(1, "INCR", "a"), command(2, "MULTI"),
                command(3, "INCR", "b"), command(4, "EXEC")), 1);
        assertEquals(1, units.size());
        assertTrue(units.get(0).transaction());
        assertEquals(4, units.get(0).endOffset());
        assertDoesNotThrow(restarted::endOfInput);
    }
    @Test
    void ordinaryUnitsFollowTheGivenBatchSizeAndATransactionIsNeverSplitByIt() {
        var batcher = new SourceExecutionBatcher();
        var units = batcher.accept(ordinary(250), 0, 40);
        assertEquals(7, units.size());
        for (int i = 0; i < 6; i++) {
            assertFalse(units.get(i).transaction());
            assertEquals(40, units.get(i).commands().size());
            assertEquals(40L * (i + 1), units.get(i).endOffset());
        }
        assertEquals(10, units.get(6).commands().size());
        assertEquals(250, units.get(6).endOffset());
        // No size given: the default of 1000. A size below 1 is one command per unit, never "never flush".
        assertEquals(List.of(1000, 1000, 500), sizes(new SourceExecutionBatcher().accept(ordinary(2500), 0)));
        assertEquals(List.of(1, 1, 1, 1), sizes(new SourceExecutionBatcher().accept(ordinary(4), 0, 0)));
        var split = new SourceExecutionBatcher().accept(List.of(command(1, "INCR", "a"), command(2, "MULTI"),
                command(3, "INCR", "b"), command(4, "INCR", "c"), command(5, "EXEC"), command(6, "INCR", "d")), 0, 2);
        assertEquals(List.of(1, 2, 1), sizes(split));
        assertTrue(split.get(1).transaction());
    }
    private List<Integer> sizes(List<SourceTransactionAssembler.Unit> units) {
        return units.stream().map(unit -> unit.commands().size()).toList();
    }
    private List<ReplicationCommand> ordinary(int count) {
        return java.util.stream.LongStream.rangeClosed(1, count).mapToObj(offset -> command(offset, "INCR", "a"))
                .toList();
    }
    private ReplicationCommand command(long offset, String... args) {
        return new ReplicationCommand(args[0],
                Arrays.stream(args).map(a -> a.getBytes(StandardCharsets.US_ASCII)).toList(), offset, offset);
    }
}
