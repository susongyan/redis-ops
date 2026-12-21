package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandKeySemantics;
import io.github.susongyan.redisops.worker.protocol.DowngradeRefusals;
import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * A target Redis answered a command of an incremental batch with an error reply (ADR-040 §6).
 * {@link #errorClass()} decides between one resend and blocking the task. The raw error text is
 * not kept on purpose: the task event carries the key name, the command name and the error word
 * only. The message and the log line carry the command name too, but not the key: which command
 * was refused tells a newer source's form an older target does not know from a real poison pill.
 * An {@code ERR} of a command with such a form adds the releases its arguments arrived with
 * (ADR-042 §4): {@link #parameterVersions}.
 */
final class TargetCommandRejectedException extends RuntimeException {
    private static final int MAX_COMMAND_NAME = 32;

    private final int index;
    private final String key;
    private final String command;
    private final String errorWord;
    private final TargetErrorClass errorClass;
    private final int rejected;
    private final boolean partial;
    /** Target Cluster node that answered (host:port); null for a standalone target. */
    private final String node;

    private TargetCommandRejectedException(int index, String key, String command, String errorWord,
            int rejected, boolean partial, String node) {
        super(message(index, command, errorWord, partial, node));
        this.index = index;
        this.key = key;
        this.command = command;
        this.errorWord = errorWord;
        this.errorClass = TargetErrorClass.of(errorWord);
        this.rejected = rejected;
        this.partial = partial;
        this.node = node;
    }

    /** The target refused to queue the command; nothing of the batch was applied. */
    static TargetCommandRejectedException queueTime(int index, CommandPlan.PlannedCommand command,
            RespValue reply) {
        return new TargetCommandRejectedException(index, keyOf(command), commandOf(command), errorWord(reply),
                1, false, null);
    }

    /**
     * The command failed at execution. Whether the other commands of the batch took effect is for
     * the caller to say, which has read every reply: {@link #beside}.
     */
    static TargetCommandRejectedException execTime(int index, CommandPlan.PlannedCommand command,
            RespValue reply) {
        return new TargetCommandRejectedException(index, keyOf(command), commandOf(command), errorWord(reply),
                1, true, null);
    }

    TargetCommandRejectedException withRejected(int count) {
        return new TargetCommandRejectedException(index, key, command, errorWord, count, partial, node);
    }

    /**
     * The same rejection beside {@code applied} commands of its batch that went through: beside
     * any it is partial; alone, or in a batch where everything was refused, it left nothing
     * behind. A standalone target answers a syntax error at EXEC, not at queue time, so a
     * one-command batch of a form the target does not know is not partial.
     */
    TargetCommandRejectedException beside(int applied) {
        return new TargetCommandRejectedException(index, key, command, errorWord, rejected, applied > 0, node);
    }

    /** The same rejection at another batch index: a Cluster node pipeline is only part of a batch. */
    TargetCommandRejectedException atIndex(int batchIndex) {
        return new TargetCommandRejectedException(batchIndex, key, command, errorWord, rejected, partial,
                node);
    }

    /** The same rejection attributed to the Cluster node that answered it. */
    TargetCommandRejectedException onNode(String address) {
        return new TargetCommandRejectedException(index, key, command, errorWord, rejected, partial,
                address);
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

    /** Name of the refused command as the source propagated it; {@code ?} when it is not a plain word. */
    String command() {
        return command;
    }

    TargetErrorClass errorClass() {
        return errorClass;
    }

    /** Number of commands of the batch the target rejected. */
    int rejected() {
        return rejected;
    }

    /** True when other commands of the same batch took effect. */
    boolean partial() {
        return partial;
    }

    /** The task event line (ADR-039 allows the key name; no arguments, no value, no server message). */
    String eventLine() {
        return "TARGET_COMMAND_REJECTED key=" + key + " command=" + command + " error=" + errorWord
                + " index=" + index + " rejected=" + rejected + (node == null ? "" : " node=" + node)
                + hint(command, errorWord, " ");
    }

    private static String message(int index, String command, String errorWord, boolean partial, String node) {
        return "target rejected " + command + " at index " + index + " (" + errorWord + ", "
                + (partial ? "after other commands took effect" : "nothing applied")
                + (node == null ? ")" : ", node " + node + ")") + hint(command, errorWord, "；");
    }

    /** {@code separator + 参数版本：…} when there are versions to name; empty otherwise. */
    private static String hint(String command, String errorWord, String separator) {
        String versions = parameterVersions(command, errorWord);
        return versions.isEmpty() ? "" : separator + "参数版本：" + versions;
    }

    /**
     * The releases the arguments of a form of {@code command} that a target below them refuses
     * arrived with (ADR-042 §4): for an {@code ERR} — a syntax error, an unknown command, a bad
     * data format — of a command that has such a form. The reader of the record then need not look
     * up whether the application wrote {@code SETEX} or {@code SET … EX}. No other error class
     * gets one: {@code OOM}, {@code LOADING} and the like are not about the arguments.
     */
    static String parameterVersions(String command, String errorWord) {
        return "ERR".equals(errorWord) ? DowngradeRefusals.parameterVersions(command) : "";
    }

    /** The command name only when it is a plain word: never an argument, never an unreadable byte. */
    private static String commandOf(CommandPlan.PlannedCommand command) {
        List<byte[]> arguments = command.arguments();
        if (arguments.isEmpty() || arguments.get(0).length == 0 || arguments.get(0).length > MAX_COMMAND_NAME)
            return "?";
        for (byte b : arguments.get(0))
            if (b < 0x21 || b > 0x7E)
                return "?";
        return new String(arguments.get(0), StandardCharsets.US_ASCII);
    }

    private static String errorWord(RespValue reply) {
        return TargetErrorClass.errorWord(reply).orElse("");
    }

    private static String keyOf(CommandPlan.PlannedCommand command) {
        List<byte[]> arguments = command.arguments();
        String name = new String(arguments.get(0), StandardCharsets.US_ASCII);
        // ADR-039 / ADR-044 §3: FUNCTION carries script source and has no business key; PUBLISH
        // carries channel (index 1) and message body (index 2, never logged).
        if (name.equalsIgnoreCase("FUNCTION"))
            return "";
        if (name.equalsIgnoreCase("PUBLISH")) {
            if (arguments.size() <= 1)
                return "";
            String channel = new String(arguments.get(1), StandardCharsets.UTF_8);
            return channel.length() > 200 ? channel.substring(0, 200) + "…" : channel;
        }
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
