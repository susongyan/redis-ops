package io.github.susongyan.redisops.worker.protocol;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** One replication channel, one consumer. Never emits an unfinished source transaction. */
public final class SourceTransactionAssembler {
    /** Legacy defaults retained for source compatibility; prefer {@code DEFAULT_*} / {@code HARD_*}. */
    public static final int MAX_COMMANDS = 10_000;
    public static final long MAX_BYTES = 16L * 1024 * 1024;
    public static final int DEFAULT_MAX_COMMANDS = 100_000;
    public static final long DEFAULT_MAX_BYTES = 128L * 1024 * 1024;
    public static final int HARD_MAX_COMMANDS = 1_000_000;
    public static final long HARD_MAX_BYTES = 512L * 1024 * 1024;

    private final int commandLimit;
    private final long byteLimit;
    private final List<ReplicationCommand> pending = new ArrayList<>();
    private boolean open;
    private boolean failed;
    private long bytes;
    private long startOffset;
    private long lastOffset = -1;

    public record Unit(boolean transaction, List<ReplicationCommand> commands, long startOffset, long endOffset) {
        public Unit {
            commands = List.copyOf(commands);
        }
    }

    /**
     * Carries the stable machine reason code in {@link #getMessage()} / {@link #reason()} and safe
     * zero-leak operational diagnostics (counts, bytes, limits, verb, offsets — never keys or
     * values) in {@link #detail()}.
     */
    public static final class AssemblyException extends IllegalStateException {
        private final String reason;
        private final String detail;

        public AssemblyException(String reason, String detail) {
            super(reason);
            this.reason = reason;
            this.detail = detail;
        }

        public String reason() {
            return reason;
        }

        public String detail() {
            return detail;
        }
    }

    public SourceTransactionAssembler() {
        this(DEFAULT_MAX_COMMANDS, DEFAULT_MAX_BYTES);
    }

    public SourceTransactionAssembler(int commandLimit, long byteLimit) {
        if (commandLimit < 1 || commandLimit > HARD_MAX_COMMANDS || byteLimit < 1 || byteLimit > HARD_MAX_BYTES)
            throw new IllegalArgumentException("INVALID_TRANSACTION_LIMIT");
        this.commandLimit = commandLimit;
        this.byteLimit = byteLimit;
    }

    public Optional<Unit> accept(ReplicationCommand command) {
        if (failed)
            throw new AssemblyException("BLOCKED_TRANSACTION_ASSEMBLER_FAILED",
                    "source transaction assembler already failed");
        if (command.endOffset() < command.startOffset() || command.endOffset() <= lastOffset)
            return fail("BLOCKED_TRANSACTION_OFFSET_ORDER", "command=" + command.name()
                    + " startOffset=" + command.startOffset() + " endOffset=" + command.endOffset()
                    + " lastOffset=" + lastOffset);
        lastOffset = command.endOffset();
        String name = command.name();
        if (name.equals("MULTI")) {
            if (open || command.argumentCount() != 1)
                return fail("BLOCKED_TRANSACTION_STRUCTURE", "unexpected MULTI (open=" + open
                        + ", argCount=" + command.argumentCount() + ", offset=" + command.startOffset() + ")");
            open = true;
            startOffset = command.startOffset();
            bytes = command.encodedBytes();
            if (bytes > byteLimit)
                return fail("BLOCKED_TRANSACTION_LIMIT", "command=MULTI bytes=" + bytes
                        + " exceeds transactionMaxBytes=" + byteLimit + " (offset=" + command.startOffset() + ")");
            return Optional.empty();
        }
        if (name.equals("EXEC")) {
            if (!open || command.argumentCount() != 1)
                return fail("BLOCKED_TRANSACTION_STRUCTURE", "unexpected EXEC (open=" + open
                        + ", argCount=" + command.argumentCount() + ", offset=" + command.startOffset() + ")");
            long execBytes = command.encodedBytes();
            if (execBytes > byteLimit - bytes)
                return fail("BLOCKED_TRANSACTION_LIMIT", "command=EXEC bufferedCommands=" + pending.size()
                        + " bufferedBytes=" + bytes + " nextBytes=" + execBytes
                        + " exceeds transactionMaxBytes=" + byteLimit
                        + " (txStartOffset=" + startOffset + ", offset=" + command.startOffset() + ")");
            Unit unit = new Unit(true, pending, startOffset, command.endOffset());
            pending.clear();
            bytes = 0;
            open = false;
            return Optional.of(unit);
        }
        // DISCARD is not a committed replication effect. Reject unexpected control frames.
        if (name.equals("DISCARD") || name.equals("WATCH") || name.equals("UNWATCH"))
            return fail("BLOCKED_TRANSACTION_STRUCTURE", "unexpected transaction control command=" + name
                    + " (open=" + open + ", offset=" + command.startOffset() + ")");
        if (!open)
            return Optional.of(new Unit(false, List.of(command), command.startOffset(), command.endOffset()));
        long size = command.encodedBytes();
        if (pending.size() >= commandLimit)
            return fail("BLOCKED_TRANSACTION_LIMIT", "command=" + name + " bufferedCommands=" + pending.size()
                    + " exceeds transactionMaxCommands=" + commandLimit
                    + " (bufferedBytes=" + bytes + ", txStartOffset=" + startOffset
                    + ", offset=" + command.startOffset() + ")");
        if (size > byteLimit - bytes)
            return fail("BLOCKED_TRANSACTION_LIMIT", "command=" + name + " bufferedCommands=" + pending.size()
                    + " bufferedBytes=" + bytes + " nextBytes=" + size
                    + " exceeds transactionMaxBytes=" + byteLimit
                    + " (txStartOffset=" + startOffset + ", offset=" + command.startOffset() + ")");
        pending.add(command);
        bytes += size;
        return Optional.empty();
    }

    public boolean hasOpenTransaction() {
        return open;
    }
    public int bufferedCommands() {
        return pending.size();
    }
    public long bufferedBytes() {
        return bytes;
    }

    /** Terminal end, not a transient socket timeout or a resumable disconnect. */
    public void endOfInput() {
        if (open)
            fail("BLOCKED_TRANSACTION_INCOMPLETE", "incomplete source transaction at end of input (bufferedCommands="
                    + pending.size() + ", bufferedBytes=" + bytes + ", txStartOffset=" + startOffset + ")");
    }

    private Optional<Unit> fail(String reason, String detail) {
        pending.clear();
        bytes = 0;
        failed = true;
        throw new AssemblyException(reason, detail);
    }
}
