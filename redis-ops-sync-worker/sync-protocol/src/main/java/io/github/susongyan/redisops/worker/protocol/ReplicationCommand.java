package io.github.susongyan.redisops.worker.protocol;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.AbstractList;
import java.util.List;
import java.util.RandomAccess;
import java.util.zip.CRC32;

public record ReplicationCommand(String name, List<byte[]> arguments, long startOffset, long endOffset) {
    static final byte[] CRLF = {'\r', '\n'};

    public ReplicationCommand {
        name = name.toUpperCase(java.util.Locale.ROOT);
        arguments = own(arguments);
    }

    /** Only the codec and replication reader may hand off freshly decoded arrays. */
    static ReplicationCommand decoded(List<byte[]> arguments, long start, long end) {
        return new ReplicationCommand(new String(arguments.getFirst(), StandardCharsets.US_ASCII),
                new OwnedArguments(arguments), start, end);
    }

    /** Planners may share an unchanged frame. Caller-supplied and rewritten argument lists must be copied. */
    static List<byte[]> own(List<byte[]> arguments) {
        if (arguments instanceof OwnedArguments)
            return arguments;
        return new OwnedArguments(arguments.stream().map(byte[]::clone).toList());
    }

    private static final class OwnedArguments extends AbstractList<byte[]> implements RandomAccess {
        private final List<byte[]> values;

        private OwnedArguments(List<byte[]> values) {
            this.values = values;
        }
        @Override
        public byte[] get(int index) {
            return values.get(index);
        }
        @Override
        public int size() {
            return values.size();
        }
    }

    @Override
    public List<byte[]> arguments() {
        return arguments.stream().map(byte[]::clone).toList();
    }
    /** Read-only internal view for protocol-package planners; callers must never mutate any array. */
    List<byte[]> rawArguments() {
        return arguments;
    }
    /** RESP wire size without creating argument copies or an encoded buffer. */
    public long encodedBytes() {
        long size = 3L + asciiDigits(arguments.size());
        for (byte[] argument : arguments)
            size += 5L + asciiDigits(argument.length) + argument.length;
        return size;
    }
    /** Streams the RESP2 array encoding directly to {@code out} without cloning arguments. */
    public void writeResp(OutputStream out) throws IOException {
        byte[] header = new byte[16];
        int length = formatHeader((byte) '*', arguments.size(), header);
        out.write(header, 0, length);
        for (byte[] argument : arguments) {
            length = formatHeader((byte) '$', argument.length, header);
            out.write(header, 0, length);
            out.write(argument);
            out.write(CRLF);
        }
    }
    /** Computes the CRC32 of the RESP2 wire encoding without allocating an intermediate frame buffer. */
    public long respCrc32() {
        CRC32 crc = new CRC32();
        byte[] header = new byte[16];
        int length = formatHeader((byte) '*', arguments.size(), header);
        crc.update(header, 0, length);
        for (byte[] argument : arguments) {
            length = formatHeader((byte) '$', argument.length, header);
            crc.update(header, 0, length);
            crc.update(argument, 0, argument.length);
            crc.update(CRLF, 0, CRLF.length);
        }
        return crc.getValue();
    }
    public int argumentCount() {
        return arguments.size();
    }
    /** Sum of the argument lengths, the name not counted; creates no copies. */
    public long argumentBytes() {
        long bytes = 0;
        for (byte[] argument : arguments)
            bytes += argument.length;
        return bytes;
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

    static int asciiDigits(int value) {
        int digits = 1;
        for (int v = value; v >= 10; v /= 10)
            digits++;
        return digits;
    }

    static int formatHeader(byte prefix, int value, byte[] buf) {
        buf[0] = prefix;
        int pos = 1;
        if (value == 0) {
            buf[pos++] = '0';
        } else {
            int start = pos;
            int v = value;
            while (v > 0) {
                buf[pos++] = (byte) ('0' + (v % 10));
                v /= 10;
            }
            for (int left = start, right = pos - 1; left < right; left++, right--) {
                byte tmp = buf[left];
                buf[left] = buf[right];
                buf[right] = tmp;
            }
        }
        buf[pos++] = '\r';
        buf[pos++] = '\n';
        return pos;
    }
}
