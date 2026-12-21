package io.github.susongyan.redisops.worker.protocol;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.nio.charset.StandardCharsets;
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
    /**
     * The most a single read takes off the source. What a read carries behind the EOF marker goes
     * back into the source's push back buffer, and the protocol does not bound what a master may
     * send there. Redis itself keeps the marker clean - it holds the writes buffered during a
     * diskless transfer back until the replica's first REPLCONF ACK, which the session sends only
     * once the marker is read - but the reader must not rely on that: a source is safe for any
     * master only with a push back buffer of at least this size
     * ({@code new PushbackInputStream(source, RdbTransferReader.READ_BYTES)}).
     */
    public static final int READ_BYTES = 64 * 1024;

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

    /**
     * Reads until the EOF marker; returns the payload length without the marker. The source is read
     * at most {@link #READ_BYTES} at a time, so the bytes behind the marker never exceed a push back
     * buffer of that size; the sink still gets up to {@link #CHUNK_BYTES} of payload at a time.
     */
    public static long readUntilMarker(InputStream source, String markerValue, LongConsumer progress,
            ChunkSink sink) throws IOException {
        if (!(source instanceof PushbackInputStream input))
            throw new IllegalArgumentException("diskless RDB source must support pushback");
        byte[] marker = markerValue.getBytes(StandardCharsets.US_ASCII);
        // Holds a chunk of payload plus what may be the head of the marker at its end.
        byte[] chunk = new byte[CHUNK_BYTES + marker.length - 1];
        int held = 0; // bytes of the chunk not handed to the sink yet
        long written = 0;
        while (true) {
            int count = input.read(chunk, held, Math.min(READ_BYTES, chunk.length - held));
            if (count < 0)
                throw new EOFException("diskless RDB EOF marker was not received");
            held += count;
            // Only what arrived can complete a marker whose head was held back before.
            int markerAt = indexOf(chunk, marker, held - count - marker.length + 1, held);
            if (markerAt >= 0) {
                if (markerAt > 0)
                    sink.accept(chunk, markerAt);
                written += markerAt;
                progress.accept(written);
                int after = held - markerAt - marker.length;
                if (after > 0)
                    input.unread(chunk, markerAt + marker.length, after);
                return written;
            }
            if (held >= CHUNK_BYTES) {
                // A chunk without the marker: all but a possible head of it is payload.
                int safe = held - marker.length + 1;
                sink.accept(chunk, safe);
                written += safe;
                progress.accept(written);
                held -= safe;
                System.arraycopy(chunk, safe, chunk, 0, held);
            }
        }
    }

    /** The first index at least {@code from} where {@code target} lies entirely before {@code to}. */
    private static int indexOf(byte[] source, byte[] target, int from, int to) {
        outer : for (int i = Math.max(0, from); i <= to - target.length; i++) {
            for (int j = 0; j < target.length; j++)
                if (source[i + j] != target[j])
                    continue outer;
            return i;
        }
        return -1;
    }
}
