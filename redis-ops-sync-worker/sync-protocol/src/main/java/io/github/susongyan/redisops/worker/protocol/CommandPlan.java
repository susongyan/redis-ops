package io.github.susongyan.redisops.worker.protocol;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;

public record CommandPlan(Disposition disposition, List<PlannedCommand> commands, String reason) {
    /**
     * Reserved {@link PlannedCommand#slot()} value for a keyless command that must be applied to
     * every master of a Cluster target (ADR-044 §3, {@code FUNCTION LOAD}). Standalone targets
     * continue to use {@code -1}.
     */
    public static final int ALL_MASTERS_SLOT = -2;

    public enum Disposition {
        APPLY, SKIP, BLOCK
    }

    /**
     * {@code sourceEndOffset} is the replication offset at which the source command this one was
     * planned from ends (ADR-053): the key into the receive-time index, so a relative TTL can be
     * dated at the moment the worker received that very command. The pieces of a split command
     * share it; a command not derived from a replication command carries {@code -1}.
     */
    public record PlannedCommand(int slot, List<byte[]> arguments, long sourceEndOffset) {
        public PlannedCommand {
            arguments = arguments.stream().map(byte[]::clone).toList();
        }
        public PlannedCommand(int slot, List<byte[]> arguments) {
            this(slot, arguments, -1);
        }
        /** The same source command, planned differently: rewriters emit their results this way. */
        public PlannedCommand withArguments(int slot, List<byte[]> arguments) {
            return new PlannedCommand(slot, arguments, sourceEndOffset);
        }
        @Override
        public List<byte[]> arguments() {
            return arguments.stream().map(byte[]::clone).toList();
        }
        /** Read-only internal view for protocol-package rewriters; callers must never mutate any array. */
        List<byte[]> rawArguments() {
            return arguments;
        }
        public String commandName() {
            return arguments.isEmpty()
                    ? ""
                    : new String(arguments.get(0), StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT);
        }
        /** RESP wire size without cloning arguments. */
        public long encodedBytes() {
            long size = 3L + ReplicationCommand.asciiDigits(arguments.size());
            for (byte[] argument : arguments)
                size += 5L + ReplicationCommand.asciiDigits(argument.length) + argument.length;
            return size;
        }
        /** Streams the RESP2 array encoding directly to {@code out} without cloning arguments. */
        public void writeResp(OutputStream out) throws IOException {
            byte[] header = new byte[16];
            int length = ReplicationCommand.formatHeader((byte) '*', arguments.size(), header);
            out.write(header, 0, length);
            for (byte[] argument : arguments) {
                length = ReplicationCommand.formatHeader((byte) '$', argument.length, header);
                out.write(header, 0, length);
                out.write(argument);
                out.write(ReplicationCommand.CRLF);
            }
        }
    }
    public static CommandPlan skip() {
        return new CommandPlan(Disposition.SKIP, List.of(), null);
    }
    public static CommandPlan block(String reason) {
        return new CommandPlan(Disposition.BLOCK, List.of(), reason);
    }
}
