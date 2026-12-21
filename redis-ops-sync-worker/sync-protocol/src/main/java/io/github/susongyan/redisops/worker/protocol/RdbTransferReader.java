package io.github.susongyan.redisops.worker.protocol;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.function.LongConsumer;

/**
 * Reads one full-sync RDB transfer off the replication stream and hands its payload to a sink chunk
 * by chunk. A fixed-length transfer stops after {@code length} bytes; a diskless transfer ends at
 * its 40-byte EOF marker, and whatever the source read past the marker is pushed back so the
 * command stream continues right behind it - the source of a diskless transfer must therefore be a
 * {@link PushbackInputStream}.
 */
public final class RdbTransferReader {
    /** Payload bytes handed to the sink at a time. */
    public static final int CHUNK_BYTES = 256 * 1024;

    /** Receives the payload; the buffer is reused between calls, so the sink must not keep it. */
    @FunctionalInterface
    public interface ChunkSink {
        void accept(byte[] chunk, int length) throws IOException;
    }

    /** Reads and drops the payload: for a transfer whose data the reader already holds. */
    public static final ChunkSink DISCARD = (chunk, length) -> {
    };

    private RdbTransferReader() {
    }

    /** Reads exactly {@code length} bytes; a short transfer is an error, never a silent success. */
    public static long readFixed(InputStream source, long length, LongConsumer progress, ChunkSink sink)
            throws IOException {
        byte[] chunk = new byte[CHUNK_BYTES];
        long remaining = length;
        while (remaining > 0) {
            int read = source.readNBytes(chunk, 0, (int) Math.min(chunk.length, remaining));
            if (read == 0)
                throw new EOFException("truncated fixed-length RDB transfer");
            sink.accept(chunk, read);
            remaining -= read;
            progress.accept(length - remaining);
        }
        return length;
    }

    /** Reads until the EOF marker; returns the payload length without the marker. */
    public static long readUntilMarker(InputStream source, String markerValue, LongConsumer progress,
            ChunkSink sink) throws IOException {
        if (!(source instanceof PushbackInputStream input))
            throw new IllegalArgumentException("diskless RDB source must support pushback");
        byte[] marker = markerValue.getBytes(StandardCharsets.US_ASCII);
        byte[] tail = new byte[0];
        byte[] buffer = new byte[CHUNK_BYTES];
        long written = 0;
        while (true) {
            int read = input.read(buffer);
            if (read < 0)
                throw new EOFException("diskless RDB EOF marker was not received");
            byte[] combined = new byte[tail.length + read];
            System.arraycopy(tail, 0, combined, 0, tail.length);
            System.arraycopy(buffer, 0, combined, tail.length, read);
            int markerAt = indexOf(combined, marker);
            if (markerAt >= 0) {
                if (markerAt > 0)
                    sink.accept(combined, markerAt);
                written += markerAt;
                progress.accept(written);
                int after = combined.length - markerAt - marker.length;
                if (after > 0)
                    input.unread(combined, markerAt + marker.length, after);
                return written;
            }
            int safe = Math.max(0, combined.length - marker.length + 1);
            if (safe > 0)
                sink.accept(combined, safe);
            written += safe;
            progress.accept(written);
            tail = Arrays.copyOfRange(combined, safe, combined.length);
        }
    }

    private static int indexOf(byte[] source, byte[] target) {
        outer : for (int i = 0; i <= source.length - target.length; i++) {
            for (int j = 0; j < target.length; j++)
                if (source[i + j] != target[j])
                    continue outer;
            return i;
        }
        return -1;
    }
}
