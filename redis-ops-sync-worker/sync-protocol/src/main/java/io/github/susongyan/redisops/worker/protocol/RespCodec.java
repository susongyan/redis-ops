package io.github.susongyan.redisops.worker.protocol;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public final class RespCodec {
    private static final byte[] CRLF = {'\r', '\n'};
    private final InputStream input;
    private final OutputStream output;

    public RespCodec(InputStream input, OutputStream output) {
        this.input = input;
        this.output = output;
    }

    public RespValue read() throws IOException {
        int marker = input.read();
        if (marker < 0)
            throw new EOFException("RESP stream ended");
        return readWithMarker(marker);
    }

    RespValue readWithMarker(int marker) throws IOException {
        return switch (marker) {
            case '+' -> new RespValue.Simple(line());
            case '-' -> new RespValue.Error(line());
            case ':' -> new RespValue.IntegerValue(parseLong(line(), "integer"));
            case '$' -> bulk();
            case '*' -> array();
            default -> throw new RespProtocolException("unsupported RESP marker: " + marker);
        };
    }

    /**
     * Bounded flat RESP2 command decoding returning raw argument arrays directly (skipping the
     * {@link RespValue.Bulk} double-clone). Checks declared counts and byte budgets before
     * allocating.
     */
    public List<byte[]> readCommandArguments(int maxBytes, int maxArguments) throws IOException {
        int marker = input.read();
        if (marker < 0)
            throw new EOFException("RESP stream ended");
        return readCommandArgumentsWithMarker(marker, maxBytes, maxArguments, -1L);
    }

    /** Decode a spool record without exposing or copying its freshly allocated argument arrays. */
    public ReplicationCommand readReplicationCommand(int maxBytes, int maxArguments, long start, long end)
            throws IOException {
        return ReplicationCommand.decoded(readCommandArguments(maxBytes, maxArguments), start, end);
    }

    /** Replication-only bounded flat RESP2 command decoding; check lengths before allocation. */
    RespValue readCommandWithMarker(int marker, int maxBytes, int maxArguments) throws IOException {
        List<byte[]> raw = readCommandArgumentsWithMarker(marker, maxBytes, maxArguments, -1L);
        List<RespValue> arguments = new ArrayList<>(raw.size());
        for (byte[] value : raw)
            arguments.add(new RespValue.Bulk(value));
        return new RespValue.Array(arguments);
    }

    /**
     * Bounded flat RESP2 command decoding with zero-leak diagnostics (ADR-041 §2 / ADR-051): error
     * messages include only sanitized command verb, counts, byte sizes, limits, and stream offset —
     * never any key or value bytes.
     */
    List<byte[]> readCommandArgumentsWithMarker(int marker, int maxBytes, int maxArguments, long streamOffset)
            throws IOException {
        if (maxBytes < 1 || maxArguments < 1)
            throw new IllegalArgumentException("INVALID_RESP_COMMAND_LIMIT");
        if (marker != '*')
            throw new RespProtocolException("INVALID_REPLICATION_FRAME" + offsetSuffix(streamOffset));
        var frame = new CommandFrame(maxBytes, maxBytes - 1, streamOffset);
        int count = frame.length("?", -1, 0);
        if (count < 1 || count > maxArguments)
            throw new RespProtocolException("REPLICATION_ARGUMENT_LIMIT: declared arguments=" + count
                    + " limit=" + maxArguments + offsetSuffix(streamOffset));
        List<byte[]> arguments = new ArrayList<>(Math.min(count, 64));
        String commandName = "?";
        for (int i = 0; i < count; i++) {
            if (frame.read(commandName, i, count) != '$')
                throw new RespProtocolException("INVALID_REPLICATION_ARGUMENT" + offsetSuffix(streamOffset));
            int length = frame.length(commandName, i, count);
            if (i == 0 && (length == 0 || length > 64))
                throw new RespProtocolException("REPLICATION_FRAME_LIMIT: command name length=" + length
                        + " out of range 1..64" + offsetSuffix(streamOffset));
            if (length > frame.remaining - 2)
                throw new RespProtocolException(formatFrameLimit(commandName, i, count, length,
                        Math.max(frame.remaining - 2, 0), maxBytes - frame.remaining, maxBytes, streamOffset));
            // The frame budget has already admitted the full argument. Read into its final buffer:
            // InputStream.readNBytes(length) would allocate chunks and join them into a second array.
            byte[] value = new byte[length];
            int read = input.readNBytes(value, 0, length);
            if (read != length)
                throw new EOFException("expected " + length + " bytes, received " + read);
            frame.remaining -= length;
            if (frame.read(commandName, i, count) != '\r' || frame.read(commandName, i, count) != '\n')
                throw new RespProtocolException("INVALID_REPLICATION_ARGUMENT" + offsetSuffix(streamOffset));
            if (i == 0)
                commandName = sanitizeCommandName(value);
            arguments.add(value);
        }
        return arguments;
    }

    private final class CommandFrame {
        private final int maxFrameBytes;
        private final long streamOffset;
        private int remaining;
        private CommandFrame(int maxFrameBytes, int remaining, long streamOffset) {
            this.maxFrameBytes = maxFrameBytes;
            this.remaining = remaining;
            this.streamOffset = streamOffset;
        }
        private int read(String commandName, int argIndex, int count) throws IOException {
            if (remaining <= 0)
                throw new RespProtocolException(formatFrameLimit(commandName, argIndex, count, -1L, 0,
                        maxFrameBytes - remaining, maxFrameBytes, streamOffset));
            int value = input.read();
            if (value < 0)
                throw new EOFException("replication frame ended");
            remaining--;
            return value;
        }
        private int length(String commandName, int argIndex, int count) throws IOException {
            long value = 0;
            int digits = 0;
            while (true) {
                int next = read(commandName, argIndex, count);
                if (next == '\r') {
                    if (digits == 0 || read(commandName, argIndex, count) != '\n')
                        throw new RespProtocolException("INVALID_REPLICATION_LENGTH" + offsetSuffix(streamOffset));
                    return (int) value;
                }
                if (next < '0' || next > '9' || ++digits > 10)
                    throw new RespProtocolException("INVALID_REPLICATION_LENGTH" + offsetSuffix(streamOffset));
                value = value * 10 + next - '0';
                if (value > Integer.MAX_VALUE)
                    throw new RespProtocolException(formatFrameLimit(commandName, argIndex, count, value,
                            Math.max(remaining, 0), maxFrameBytes - remaining, maxFrameBytes, streamOffset));
            }
        }
    }

    private static String sanitizeCommandName(byte[] raw) {
        if (raw == null || raw.length == 0)
            return "?";
        for (byte b : raw) {
            int c = b & 0xff;
            if (c < 0x21 || c > 0x7e)
                return "?";
        }
        int len = Math.min(raw.length, 32);
        char[] chars = new char[len];
        for (int i = 0; i < len; i++) {
            int c = raw[i] & 0xff;
            chars[i] = (c >= 'a' && c <= 'z') ? (char) (c - 32) : (char) c;
        }
        return new String(chars);
    }

    private static String formatFrameLimit(String commandName, int argIndex, int count, long bulkBytes,
            int remaining, int consumed, int maxFrameBytes, long streamOffset) {
        StringBuilder sb = new StringBuilder("REPLICATION_FRAME_LIMIT: command=").append(commandName);
        if (argIndex >= 0) {
            sb.append(" argIndex=").append(argIndex);
            if (count > 0)
                sb.append('/').append(count);
        }
        if (bulkBytes >= 0)
            sb.append(" bulkBytes=").append(bulkBytes).append(" exceeds remaining=").append(remaining);
        sb.append(" (consumedBytes=").append(consumed).append(", maxFrameBytes=").append(maxFrameBytes);
        if (streamOffset >= 0)
            sb.append(", offset=").append(streamOffset);
        return sb.append(')').toString();
    }

    private static String offsetSuffix(long streamOffset) {
        return streamOffset >= 0 ? " offset=" + streamOffset : "";
    }

    public void writeCommand(byte[]... arguments) throws IOException {
        writeCommandBuffered(arguments);
        output.flush();
    }

    public void writeCommandBuffered(byte[]... arguments) throws IOException {
        byte[] header = new byte[16];
        int length = ReplicationCommand.formatHeader((byte) '*', arguments.length, header);
        output.write(header, 0, length);
        for (byte[] argument : arguments) {
            length = ReplicationCommand.formatHeader((byte) '$', argument.length, header);
            output.write(header, 0, length);
            output.write(argument);
            output.write(CRLF);
        }
    }

    public void writeCommandBuffered(CommandPlan.PlannedCommand command) throws IOException {
        command.writeResp(output);
    }

    public void flush() throws IOException {
        output.flush();
    }

    public void writeCommand(String... arguments) throws IOException {
        byte[][] bytes = new byte[arguments.length][];
        for (int i = 0; i < arguments.length; i++)
            bytes[i] = arguments[i].getBytes(StandardCharsets.UTF_8);
        writeCommand(bytes);
    }

    public InputStream input() {
        return input;
    }

    private RespValue bulk() throws IOException {
        long length = parseLong(line(), "bulk length");
        if (length == -1)
            return RespValue.NullValue.INSTANCE;
        if (length < 0 || length > Integer.MAX_VALUE)
            throw new RespProtocolException("invalid bulk length: " + length);
        byte[] value = readExactly((int) length);
        expectCrlf();
        return new RespValue.Bulk(value);
    }

    private RespValue array() throws IOException {
        long length = parseLong(line(), "array length");
        if (length == -1)
            return RespValue.NullValue.INSTANCE;
        if (length < 0 || length > ReplicationCommandReader.HARD_MAX_ARGUMENTS)
            throw new RespProtocolException("invalid array length: " + length);
        List<RespValue> values = new ArrayList<>((int) Math.min(length, 64));
        for (int i = 0; i < length; i++)
            values.add(read());
        return new RespValue.Array(values);
    }

    private String line() throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int previous = -1;
        while (true) {
            int current = input.read();
            if (current < 0)
                throw new EOFException("RESP line ended");
            if (previous == '\r' && current == '\n') {
                byte[] bytes = buffer.toByteArray();
                return new String(bytes, 0, bytes.length - 1, StandardCharsets.UTF_8);
            }
            buffer.write(current);
            previous = current;
            if (buffer.size() > 1024 * 1024)
                throw new RespProtocolException("RESP line exceeds 1 MiB");
        }
    }

    private byte[] readExactly(int length) throws IOException {
        byte[] result = input.readNBytes(length);
        if (result.length != length)
            throw new EOFException("expected " + length + " bytes, received " + result.length);
        return result;
    }
    private void expectCrlf() throws IOException {
        if (input.read() != '\r' || input.read() != '\n')
            throw new RespProtocolException("bulk value is not terminated by CRLF");
    }
    private static long parseLong(String value, String field) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new RespProtocolException("invalid " + field + ": " + value, e);
        }
    }
}
