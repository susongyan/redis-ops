package io.github.susongyan.redisops.worker.protocol;

import java.util.List;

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
    public record PlannedCommand(int slot, List<byte[]> arguments) {
        public PlannedCommand {
            arguments = arguments.stream().map(byte[]::clone).toList();
        }
        @Override
        public List<byte[]> arguments() {
            return arguments.stream().map(byte[]::clone).toList();
        }
    }
    public static CommandPlan skip() {
        return new CommandPlan(Disposition.SKIP, List.of(), null);
    }
    public static CommandPlan block(String reason) {
        return new CommandPlan(Disposition.BLOCK, List.of(), reason);
    }
}
