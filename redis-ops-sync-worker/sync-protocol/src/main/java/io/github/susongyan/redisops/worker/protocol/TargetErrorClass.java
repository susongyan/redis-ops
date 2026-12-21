package io.github.susongyan.redisops.worker.protocol;

import java.util.Locale;
import java.util.Optional;
import java.util.Set;

/**
 * Classification of an error reply a target Redis returned for a command of an incremental batch
 * (ADR-040 §6). The class decides whether the runner may resend the batch once or must block the
 * task with {@code BLOCKED_TARGET_COMMAND_REJECTED}. Anything not explicitly listed as transient
 * is permanent, so an error code this table has never seen fails closed.
 */
public enum TargetErrorClass {
    /** Resending the same command fails again; the task blocks for an operator. */
    PERMANENT,
    /**
     * The target refused the write for a reason that clears on its own (failover, memory, topology).
     * The command was not executed, so resending it creates no duplicate.
     */
    TRANSIENT;

    /** Error codes whose cause clears without anybody touching the data. */
    private static final Set<String> TRANSIENT_CODES = Set.of(
            "OOM", "READONLY", "CLUSTERDOWN", "MISCONF", "NOREPLICAS", "MASTERDOWN", "LOADING",
            "MOVED", "ASK", "TRYAGAIN", "BUSY");

    private TargetErrorClass() {
    }

    /**
     * The first word of an error reply ("WRONGTYPE" for "-WRONGTYPE Operation against ..."), or
     * empty when the reply is not an error. The word is returned as Redis sent it, for task events.
     */
    public static Optional<String> errorWord(RespValue reply) {
        if (!(reply instanceof RespValue.Error error))
            return Optional.empty();
        String text = error.value().trim();
        if (text.isEmpty())
            return Optional.empty();
        int end = text.indexOf(' ');
        return Optional.of(end < 0 ? text : text.substring(0, end));
    }

    /** Classifies an error reply by its first word; the argument may be the whole error text. */
    public static TargetErrorClass of(String errorText) {
        String word = errorText.trim().toUpperCase(Locale.ROOT);
        int end = word.indexOf(' ');
        return TRANSIENT_CODES.contains(end < 0 ? word : word.substring(0, end)) ? TRANSIENT : PERMANENT;
    }

    /** Classifies a reply; only error replies are classified. */
    public static TargetErrorClass of(RespValue reply) {
        return errorWord(reply).map(TargetErrorClass::of).orElse(PERMANENT);
    }
}
