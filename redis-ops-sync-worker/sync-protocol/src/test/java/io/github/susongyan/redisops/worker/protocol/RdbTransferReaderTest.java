package io.github.susongyan.redisops.worker.protocol;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.PushbackInputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class RdbTransferReaderTest {
    private static final String MARKER = "1234567890123456789012345678901234567890";

    private static byte[] payload(int length) {
        byte[] payload = new byte[length];
        for (int i = 0; i < length; i++)
            payload[i] = (byte) (i % 251);
        return payload;
    }

    @Test
    void fixedLengthHandsThePayloadToTheSinkAndReportsProgress() throws Exception {
        byte[] payload = payload(RdbTransferReader.CHUNK_BYTES + 1000);
        ByteArrayOutputStreamSink sink = new ByteArrayOutputStreamSink();
        var progress = new java.util.ArrayList<Long>();
        long read = RdbTransferReader.readFixed(new ByteArrayInputStream(payload), payload.length, progress::add,
                sink);
        assertEquals(payload.length, read);
        assertArrayEquals(payload, sink.bytes());
        assertEquals(payload.length, progress.get(progress.size() - 1).longValue());
        assertTrue(progress.size() >= 2, "payload spans more than one chunk");
    }

    @Test
    void fixedLengthRejectsATruncatedTransfer() {
        byte[] payload = payload(10_000);
        assertThrows(EOFException.class, () -> RdbTransferReader.readFixed(new ByteArrayInputStream(payload), 20_000,
                ignored -> {
                }, RdbTransferReader.DISCARD));
    }

    @Test
    void disklessStopsAtTheMarkerAndPushesBackWhatFollowsIt() throws Exception {
        byte[] rdb = payload(5000);
        byte[] stream = concat(rdb, MARKER.getBytes(StandardCharsets.US_ASCII),
                "\r\n*3\r\n$3\r\nSET\r\n".getBytes(StandardCharsets.US_ASCII));
        var input = new PushbackInputStream(new ByteArrayInputStream(stream), 64);
        ByteArrayOutputStreamSink sink = new ByteArrayOutputStreamSink();
        long read = RdbTransferReader.readUntilMarker(input, MARKER, ignored -> {
        }, sink);
        assertEquals(rdb.length, read);
        assertArrayEquals(rdb, sink.bytes());
        assertEquals("\r\n*3\r\n$3\r\nSET\r\n", new String(input.readAllBytes(), StandardCharsets.US_ASCII),
                "the command stream behind the marker stays on the source");
    }

    @Test
    void disklessFindsAMarkerSplitAcrossChunkBoundaries() throws Exception {
        // The marker starts 20 bytes before the first chunk ends: its head is carried in the tail.
        byte[] rdb = payload(RdbTransferReader.CHUNK_BYTES - 20);
        byte[] stream = concat(rdb, MARKER.getBytes(StandardCharsets.US_ASCII),
                "+PONG\r\n".getBytes(StandardCharsets.US_ASCII));
        var input = new PushbackInputStream(new ByteArrayInputStream(stream), 64);
        ByteArrayOutputStreamSink sink = new ByteArrayOutputStreamSink();
        long read = RdbTransferReader.readUntilMarker(input, MARKER, ignored -> {
        }, sink);
        assertEquals(rdb.length, read);
        assertArrayEquals(rdb, sink.bytes());
        assertEquals("+PONG\r\n", new String(input.readAllBytes(), StandardCharsets.US_ASCII));
    }

    /**
     * The protocol does not bound what a master may send behind the marker - Redis itself sends
     * nothing there before its first REPLCONF ACK, but the reader must not rely on it - so one read
     * is kept small enough to carry no more than a push back buffer holds. The source is read in
     * pieces of {@link RdbTransferReader#READ_BYTES}, the least a source's push back buffer has to
     * offer, while the sink still gets whole chunks and the command stream starts right behind the
     * marker.
     */
    @Test
    void disklessPushesBackNoMoreThanOneReadBehindTheMarker() throws Exception {
        byte[] rdb = payload(1024 * 1024 + 123);
        byte[] commands = payload(3 * RdbTransferReader.READ_BYTES);
        byte[] stream = concat(rdb, MARKER.getBytes(StandardCharsets.US_ASCII), commands);
        var input = new PushbackInputStream(new ByteArrayInputStream(stream), RdbTransferReader.READ_BYTES);
        ByteArrayOutputStreamSink sink = new ByteArrayOutputStreamSink();
        long read = RdbTransferReader.readUntilMarker(input, MARKER, ignored -> {
        }, sink);
        assertEquals(rdb.length, read);
        assertArrayEquals(rdb, sink.bytes());
        assertEquals(RdbTransferReader.CHUNK_BYTES, sink.largestChunk(), "a chunk handed to the sink");
        assertArrayEquals(commands, input.readAllBytes(), "the command stream behind the marker stays on the source");
    }

    @Test
    void disklessWithoutAMarkerIsAnError() {
        var input = new PushbackInputStream(new ByteArrayInputStream(payload(3000)), 64);
        assertThrows(EOFException.class, () -> RdbTransferReader.readUntilMarker(input, MARKER, ignored -> {
        }, RdbTransferReader.DISCARD));
    }

    @Test
    void disklessNeedsAPushbackSource() {
        assertThrows(IllegalArgumentException.class, () -> RdbTransferReader.readUntilMarker(
                new ByteArrayInputStream(payload(10)), MARKER, ignored -> {
                }, RdbTransferReader.DISCARD));
    }

    private static byte[] concat(byte[]... parts) {
        var all = new java.io.ByteArrayOutputStream();
        for (byte[] part : parts)
            all.writeBytes(part);
        return all.toByteArray();
    }

    /** Keeps a copy of every chunk: the sink must not hold on to the reused buffer. */
    private static final class ByteArrayOutputStreamSink implements RdbTransferReader.ChunkSink {
        private final java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        private int largestChunk;

        @Override
        public void accept(byte[] chunk, int length) {
            out.write(chunk, 0, length);
            largestChunk = Math.max(largestChunk, length);
        }

        byte[] bytes() {
            return out.toByteArray();
        }

        int largestChunk() {
            return largestChunk;
        }
    }
}
