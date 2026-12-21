package io.github.susongyan.redisops.worker.protocol;

import java.util.List;

public record ReplicationCommand(String name, List<byte[]> arguments, long startOffset, long endOffset) {
    public ReplicationCommand {
        name = name.toUpperCase(java.util.Locale.ROOT);
        arguments = arguments.stream().map(byte[]::clone).toList();
    }
    @Override
    public List<byte[]> arguments() {
        return arguments.stream().map(byte[]::clone).toList();
    }
    /** RESP wire size without creating argument copies or an encoded buffer. */
    public long encodedBytes() {
        long size = 3L + Integer.toString(arguments.size()).length();
        for (byte[] argument : arguments)
            size += 5L + Integer.toString(argument.length).length() + argument.length;
        return size;
    }
    public int argumentCount() {
        return arguments.size();
    }
    /**
     * {@code (3 arguments)}, not counting the name: all a record says about the arguments of a
     * command the worker refused to plan (ADR-042 §4) — without a key table for that command,
     * which argument is the key cannot be told.
     */
    public String argumentCountLabel() {
        int count = arguments.size() - 1;
        return " (" + Math.max(count, 0) + (count == 1 ? " argument)" : " arguments)");
    }
}
