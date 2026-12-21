package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandKeySemantics;
import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * A target Redis answered a command of an incremental batch with an error reply (ADR-040 §6).
 * {@link #errorClass()} decides between one resend and blocking the task. The raw error text is
 * not kept on purpose: the task event carries the key name and the error word only.
 */
final class TargetCommandRejectedException extends RuntimeException {
    private final int index;
    private final String key;
    private final String errorWord;
    private final TargetErrorClass errorClass;
    private final int rejected;
    private final boolean partial;
    /** Target Cluster node that answered (host:port); null for a standalone target. */
    private final String node;

    private TargetCommandRejectedException(int index, String key, String errorWord, int rejected,
            boolean partial, String node) {
        super("target rejected command at index " + index + " (" + errorWord + ", "
                + (partial ? "after other commands took effect" : "nothing applied") + ")");
        this.index = index;
        this.key = key;
        this.errorWord = errorWord;
        this.errorClass = TargetErrorClass.of(errorWord);
        this.rejected = rejected;
        this.partial = partial;
        this.node = node;
    }

    /** The target refused to queue the command; nothing of the batch was applied. */
    static TargetCommandRejectedException queueTime(int index, CommandPlan.PlannedCommand command,
            RespValue reply) {
        return new TargetCommandRejectedException(index, keyOf(command), errorWord(reply), 1, false, null);
    }

    /** The command failed at execution; the other commands of the batch took effect. */
    static TargetCommandRejectedException execTime(int index, CommandPlan.PlannedCommand command,
            RespValue reply) {
        return new TargetCommandRejectedException(index, keyOf(command), errorWord(reply), 1, true, null);
    }

    TargetCommandRejectedException withRejected(int count) {
        return new TargetCommandRejectedException(index, key, errorWord, count, partial, node);
    }

    /** The same rejection at another batch index: a Cluster node pipeline is only part of a batch. */
    TargetCommandRejectedException atIndex(int batchIndex) {
        return new TargetCommandRejectedException(batchIndex, key, errorWord, rejected, partial, node);
    }

    /** The same rejection attributed to the Cluster node that answered it. */
    TargetCommandRejectedException onNode(String address) {
        return new TargetCommandRejectedException(index, key, errorWord, rejected, partial, address);
    }

    /** Batch index of the first rejected command. */
    int index() {
        return index;
    }

    /** First key argument of the rejected command; empty for commands without a key. */
    String key() {
        return key;
    }

    String errorWord() {
        return errorWord;
    }

    TargetErrorClass errorClass() {
        return errorClass;
    }

    /** Number of commands of the batch the target rejected. */
    int rejected() {
        return rejected;
    }

    /** True when other commands of the same batch may have taken effect. */
    boolean partial() {
        return partial;
    }

    /** The task event line (ADR-039 allows the key name; no value, no server message). */
    String eventLine() {
        return "TARGET_COMMAND_REJECTED key=" + key + " error=" + errorWord + " index=" + index
                + " rejected=" + rejected + (node == null ? "" : " node=" + node);
    }

    private static String errorWord(RespValue reply) {
        return TargetErrorClass.errorWord(reply).orElse("");
    }

    private static String keyOf(CommandPlan.PlannedCommand command) {
        List<byte[]> arguments = command.arguments();
        String name = new String(arguments.get(0), StandardCharsets.US_ASCII);
        int index;
        try {
            // The first key of the command, so that multi-key commands report the written key.
            index = CommandKeySemantics.describe(name, arguments)
                    .flatMap(description -> description.keys().stream().findFirst())
                    .map(CommandKeySemantics.KeyArgument::index)
                    .orElse(arguments.size() > 1 ? 1 : -1);
        } catch (RuntimeException malformed) {
            // A command the key parser rejects (bad arity): the second argument is the best guess.
            index = arguments.size() > 1 ? 1 : -1;
        }
        if (index < 0 || index >= arguments.size())
            return "";
        String key = new String(arguments.get(index), StandardCharsets.UTF_8);
        return key.length() > 200 ? key.substring(0, 200) + "…" : key;
    }
}
