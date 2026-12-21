package io.github.susongyan.redisops.worker.protocol;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ReplicationCommandReaderTest {
    /** Serves what it was fed, then times out like an idle socket until more is fed. */
    private static final class TricklingInputStream extends java.io.InputStream {
        private byte[] pending;
        private int position;

        TricklingInputStream(byte[] first) {
            pending = first;
        }

        void feed(byte[] more) {
            pending = more;
            position = 0;
        }

        @Override
        public int read() throws java.io.IOException {
            if (position < pending.length)
                return pending[position++];
            throw new java.net.SocketTimeoutException();
        }
    }

    @Test
    void calculatesOffsetsFromOriginalWireBytes() throws Exception {
        byte[] wire = "*2\r\n$4\r\nINCR\r\n$1\r\nx\r\n".getBytes(StandardCharsets.US_ASCII);
        CountingInputStream input = new CountingInputStream(new ByteArrayInputStream(wire));
        ReplicationCommand command = new ReplicationCommandReader(
                new RespCodec(input, OutputStream.nullOutputStream()), input, 41).read();
        assertEquals("INCR", command.name());
        assertEquals(42, command.startOffset());
        assertEquals(41 + wire.length, command.endOffset());
    }

    @Test
    void rejectsNonArrayItems() {
        byte[] wire = "+PONG\r\n".getBytes(StandardCharsets.US_ASCII);
        CountingInputStream input = new CountingInputStream(new ByteArrayInputStream(wire));
        var reader = new ReplicationCommandReader(new RespCodec(input, OutputStream.nullOutputStream()), input, 0);
        assertThrows(RespProtocolException.class, reader::read);
    }

    /**
     * A master answers a partial resync with "+CONTINUE <id>\r\n" and then the byte at the requested
     * offset again: the final newline of the last frame. Nothing follows until the next write, so the
     * timeout behind it is an idle link. The reader used to count that separator as a consumed byte and
     * report half a frame, so every idle channel reconnected (PSYNC) once a second.
     */
    @Test
    void aBareNewlineBehindContinueIsAnIdleLinkNotHalfAFrame() throws Exception {
        var stream = new TricklingInputStream(new byte[]{'\n'});
        CountingInputStream input = new CountingInputStream(stream);
        ReplicationCommandReader reader = new ReplicationCommandReader(
                new RespCodec(input, OutputStream.nullOutputStream()), input, 100);
        assertThrows(java.net.SocketTimeoutException.class, reader::read);
        assertEquals(100, reader.offset());

        byte[] command = "*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.US_ASCII);
        stream.feed(command);
        ReplicationCommand value = reader.read();
        assertEquals("PING", value.name());
        assertEquals(101, value.startOffset());
        assertEquals(100 + command.length, value.endOffset());
    }

    @Test
    void ignoresReplicationSeparatorsWithoutMovingOffset() throws Exception {
        byte[] command = "*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.US_ASCII);
        byte[] wire = new byte[command.length + 2];
        wire[0] = '\r';
        wire[1] = '\n';
        System.arraycopy(command, 0, wire, 2, command.length);
        CountingInputStream input = new CountingInputStream(new ByteArrayInputStream(wire));
        ReplicationCommand value = new ReplicationCommandReader(
                new RespCodec(input, OutputStream.nullOutputStream()), input, 100).read();
        assertEquals(101, value.startOffset());
        assertEquals(100 + command.length, value.endOffset());
    }
}
