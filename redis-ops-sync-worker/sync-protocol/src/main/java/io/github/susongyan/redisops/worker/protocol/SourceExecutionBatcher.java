package io.github.susongyan.redisops.worker.protocol;

import java.util.ArrayList;
import java.util.List;

/** Keeps transaction boundaries across spool/live batches and suppresses their overlapping delivery. */
public final class SourceExecutionBatcher {
    /** Ordinary commands per unit when the caller names no size; one unit becomes one target transaction. */
    public static final int DEFAULT_BATCH_SIZE = 1000;
    private final SourceTransactionAssembler transactions;
    private long consumedOffset = -1;

    public SourceExecutionBatcher() {
        this(SourceTransactionAssembler.DEFAULT_MAX_COMMANDS, SourceTransactionAssembler.DEFAULT_MAX_BYTES);
    }

    public SourceExecutionBatcher(int transactionMaxCommands, long transactionMaxBytes) {
        this.transactions = new SourceTransactionAssembler(transactionMaxCommands, transactionMaxBytes);
    }

    public List<SourceTransactionAssembler.Unit> accept(List<ReplicationCommand> commands, long committedOffset) {
        return accept(commands, committedOffset, DEFAULT_BATCH_SIZE);
    }

    /**
     * {@code batchSize} (at least 1) is the task's incremental batch size: the ordinary commands of one
     * unit never exceed it, so one unit is never more than one target transaction of that size (ADR-040
     * §3). The runner cuts its live and replay batches to the same size; passing it here keeps the two in
     * step when the task row changes the size. A source transaction is never split by it.
     */
    public List<SourceTransactionAssembler.Unit> accept(List<ReplicationCommand> commands, long committedOffset,
            int batchSize) {
        int limit = Math.max(1, batchSize);
        List<SourceTransactionAssembler.Unit> result = new ArrayList<>();
        List<ReplicationCommand> ordinary = new ArrayList<>();
        for (var command : commands) {
            if (command.endOffset() <= Math.max(consumedOffset, committedOffset))
                continue;
            var completed = transactions.accept(command);
            consumedOffset = command.endOffset();
            if (completed.isEmpty()) {
                flush(ordinary, result);
                continue;
            }
            var unit = completed.get();
            if (unit.transaction()) {
                flush(ordinary, result);
                result.add(unit);
            } else {
                ordinary.add(command);
                if (ordinary.size() == limit)
                    flush(ordinary, result);
            }
        }
        flush(ordinary, result);
        return result;
    }

    public boolean hasOpenTransaction() {
        return transactions.hasOpenTransaction();
    }
    public void endOfInput() {
        transactions.endOfInput();
    }

    private void flush(List<ReplicationCommand> commands, List<SourceTransactionAssembler.Unit> result) {
        if (commands.isEmpty())
            return;
        result.add(new SourceTransactionAssembler.Unit(false, commands, commands.get(0).startOffset(),
                commands.get(commands.size() - 1).endOffset()));
        commands.clear();
    }
}
