package io.github.susongyan.redisops.worker.protocol;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public final class ReplicationCommandReader {
    public static final int DEFAULT_MAX_FRAME_BYTES = 128 * 1024 * 1024;
    public static final int DEFAULT_MAX_ARGUMENTS = 1_048_576;
    public static final int HARD_MAX_FRAME_BYTES = 512 * 1024 * 1024;
    public static final int HARD_MAX_ARGUMENTS = 10_000_000;

    private final RespCodec codec;
    private final CountingInputStream input;
    private long offset;
    private final int maxFrameBytes;
    private final int maxArguments;

    public ReplicationCommandReader(RespCodec codec, CountingInputStream input, long initialOffset) {
        this(codec, input, initialOffset, 0, 0);
    }

    public ReplicationCommandReader(RespCodec codec, CountingInputStream input, long initialOffset,
            int maxFrameBytes, int maxArguments) {
        if (maxFrameBytes < 0 || maxFrameBytes > HARD_MAX_FRAME_BYTES
                || maxFrameBytes > 0 && (maxArguments < 1 || maxArguments > HARD_MAX_ARGUMENTS))
            throw new IllegalArgumentException("INVALID_REPLICATION_READ_LIMIT");
        this.codec = codec;
        this.input = input;
        this.offset = initialOffset;
        this.maxFrameBytes = maxFrameBytes;
        this.maxArguments = maxArguments;
    }

    public ReplicationCommand read() throws IOException {
        return read(maxFrameBytes, maxArguments);
    }

    public ReplicationCommand readBounded() throws IOException {
        return read(maxFrameBytes > 0 ? maxFrameBytes : DEFAULT_MAX_FRAME_BYTES,
                maxFrameBytes > 0 ? maxArguments : DEFAULT_MAX_ARGUMENTS);
    }

    private ReplicationCommand read(int maxFrameBytes, int maxArguments) throws IOException {
        // A master answers a partial resync with "+CONTINUE <id>\r\n" and then the byte at the
        // requested offset again: the final newline of the last frame, which belongs to no frame.
        // With nothing written since, silence follows it until the next write. Separators are read
        // before the frame's byte count starts, so a timeout behind one is an idle link, not half a
        // frame.
        int marker;
        do {
            marker = input.read();
            if (marker < 0)
                throw new java.io.EOFException("replication stream ended");
        } while (marker == '\r' || marker == '\n');
        long before = input.count() - 1; // the marker is the frame's first byte
        long start = offset + 1;
        List<byte[]> arguments;
        try {
            if (maxFrameBytes == 0) {
                RespValue value = codec.readWithMarker(marker);
                if (!(value instanceof RespValue.Array array) || array.values().isEmpty())
                    throw new RespProtocolException("replication stream item must be a non-empty RESP array");
                arguments = new ArrayList<>(array.values().size());
                for (RespValue argument : array.values()) {
                    if (!(argument instanceof RespValue.Bulk bulk))
                        throw new RespProtocolException("replication command arguments must be bulk strings");
                    arguments.add(bulk.value());
                }
            } else {
                arguments = codec.readCommandArgumentsWithMarker(marker, maxFrameBytes, maxArguments, start);
            }
        } catch (java.net.SocketTimeoutException timeout) {
            // Part of the frame is consumed: the offset must not move past it.
            throw new java.io.EOFException("incomplete replication frame; reconnect from last complete offset");
        }
        long bytes = input.count() - before;
        offset += bytes;
        String name = new String(arguments.get(0), StandardCharsets.US_ASCII);
        return new ReplicationCommand(name, arguments, start, offset);
    }

    public long offset() {
        return offset;
    }
}
