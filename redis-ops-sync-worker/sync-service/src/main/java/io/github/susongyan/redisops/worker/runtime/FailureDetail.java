package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RdbTypes;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * The text a failure leaves in a record (ADR-041 §2). The outer message comes first; every cause
 * behind it follows as {@code Class: message} after {@code " <- "}, so a record reads
 * {@code target master remained unavailable <- IOException: Connection refused}. An exception of
 * this code base is its message; any other leads with its class, since the JVM's messages are
 * localized ({@code ConnectException: 拒绝连接}) and often only the class names the failure. Each
 * segment is one line — a control character becomes a space — and the whole is cut to the record's
 * length,
 * cutting only what stands behind the last {@code "; key="}: the key name goes last, and a long key
 * is shortened before the reason is. A cut record ends with {@code ...}. A value never enters a
 * record.
 */
final class FailureDetail {
    /** {@code sync_task.last_error} and {@code sync_task_event.message} hold 1024 characters. */
    static final int MAX_LENGTH = 1000;
    /** Room for a target's reply inside a record; a longer one is cut, the record keeps its parts. */
    static final int REPLY_LENGTH = 200;

    private static final String SEPARATOR = " <- ";
    /** Exceptions of this code base carry a message written for a record; the JVM's do not. */
    private static final String OWN_PACKAGE = "io.github.susongyan.";

    private FailureDetail() {
    }

    /** The cause chain of {@code error}, cut to {@link #MAX_LENGTH}. */
    static String describe(Throwable error) {
        return describe(error, MAX_LENGTH);
    }

    /** The cause chain of {@code error} in at most {@code maxLength} characters. */
    static String describe(Throwable error, int maxLength) {
        if (error == null)
            return "";
        StringBuilder out = new StringBuilder();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = error; cause != null && seen.add(cause); cause = cause.getCause()) {
            String name = cause.getClass().getSimpleName();
            String message = singleLine(cause.getMessage());
            boolean own = cause.getClass().getName().startsWith(OWN_PACKAGE);
            if (!out.isEmpty())
                out.append(SEPARATOR).append(name).append(message.isEmpty() ? "" : ": " + message);
            else if (message.isEmpty() || !own)
                out.append(name).append(message.isEmpty() ? "" : ": " + message);
            else
                out.append(message);
        }
        return cut(out.toString(), maxLength);
    }

    /** {@code last_error} for a failure that happened in {@code phase}: the phase, then its cause chain. */
    static String lastError(String phase, Throwable error) {
        return event(phase + ": ", error);
    }

    /** A task event's text: {@code prefix}, then the cause chain within the record's length. */
    static String event(String prefix, Throwable error) {
        return prefix + describe(error, MAX_LENGTH - prefix.length());
    }

    /** A target's reply for a record: one line of at most {@link #REPLY_LENGTH} characters. */
    static String reply(String text) {
        return cut(singleLine(text), REPLY_LENGTH);
    }

    /** {@code "; key=<name>"} for the end of a record; empty when there is no key. */
    static String keyLabel(byte[] key) {
        return RdbTypes.keyLabel(key);
    }

    /**
     * Cuts {@code text} to {@code maxLength} characters, ending in {@code ...}. When the text ends
     * in a {@code "; key="} label and everything before it fits, only the key name is shortened: a
     * record keeps its reason and says that it lost part of the name.
     */
    static String cut(String text, int maxLength) {
        if (text.length() <= maxLength)
            return text;
        return text.substring(0, safeCut(text, Math.max(0, maxLength - 3))) + "...";
    }

    /** The text on one line, trimmed, a run of control characters reading as one space; {@code null} is empty. */
    static String singleLine(String text) {
        if (text == null)
            return "";
        StringBuilder out = new StringBuilder(text.length());
        boolean space = false;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (Character.isISOControl(c) || c == ' ' || c == ' ') {
                if (!space)
                    out.append(' ');
                space = true;
            } else {
                space = false;
                out.append(c);
            }
        }
        return out.toString().trim();
    }

    /** Never leaves half a surrogate pair at the end of a cut. */
    private static int safeCut(String text, int end) {
        return end > 0 && Character.isHighSurrogate(text.charAt(end - 1)) ? end - 1 : end;
    }
}
