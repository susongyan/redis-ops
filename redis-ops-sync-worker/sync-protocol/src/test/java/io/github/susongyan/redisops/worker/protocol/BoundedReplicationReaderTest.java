package io.github.susongyan.redisops.worker.protocol;

import java.io.*;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class BoundedReplicationReaderTest {
    @Test
    void timeoutInsideFrameRequiresReconnectButIdleTimeoutDoesNotAdvanceOffset() {
        for (boolean partial : new boolean[]{false, true}) {
            InputStream source = new InputStream() {
                final byte[] prefix = (partial ? "*2\r\n$3\r\nSET\r\n$5\r\nab" : "")
                        .getBytes(StandardCharsets.US_ASCII);
                int position;
                public int read() throws IOException {
                    if (position < prefix.length)
                        return prefix[position++];
                    throw new java.net.SocketTimeoutException();
                }
            };
            var counting = new CountingInputStream(source);
            var reader = new ReplicationCommandReader(new RespCodec(counting, OutputStream.nullOutputStream()),
                    counting, 10, 1024, 100);
            if (partial)
                assertThrows(EOFException.class, reader::read);
            else
                assertThrows(java.net.SocketTimeoutException.class, reader::read);
            assertEquals(10, reader.offset());
        }
    }

    @Test
    void rejectsHugeDeclaredBulkArrayNestedAndMalformedLengthsWithoutReadingPayload() {
        for (String frame : new String[]{"*2\r\n$3\r\nSET\r\n$2147483647\r\n", "*65537\r\n",
                "*1\r\n*1\r\n", "*1\r\n$-1\r\n", "*999999999999999999\r\n", "*-1\r\n"}) {
            var reader = reader(frame, 1024);
            assertThrows(RespProtocolException.class, reader::read);
            assertEquals(10, reader.offset());
        }
    }
    @Test
    void enforcesTotalEncodedBudgetAndPreservesOffsets() throws Exception {
        String frame = "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n";
        assertThrows(RespProtocolException.class, reader(frame, 26)::read);
        var reader = reader("\n" + frame, 27);
        var command = reader.read();
        assertEquals(11, command.startOffset());
        assertEquals(37, command.endOffset());
        assertEquals(27, command.encodedBytes());
    }

    @Test
    void decodesOver16MiBFrameAndOver65536ArgumentsWithDefaultLimits() throws Exception {
        byte[] payload = new byte[20 * 1024 * 1024];
        java.util.Arrays.fill(payload, (byte) 'x');
        ByteArrayOutputStream bigFrame = new ByteArrayOutputStream(payload.length + 64);
        new RespCodec(new ByteArrayInputStream(new byte[0]), bigFrame)
                .writeCommand("SET".getBytes(StandardCharsets.US_ASCII), "k".getBytes(StandardCharsets.US_ASCII),
                        payload);
        var bigIn = new CountingInputStream(new ByteArrayInputStream(bigFrame.toByteArray()));
        var bigReader = new ReplicationCommandReader(new RespCodec(bigIn, OutputStream.nullOutputStream()), bigIn, 0,
                ReplicationCommandReader.DEFAULT_MAX_FRAME_BYTES, ReplicationCommandReader.DEFAULT_MAX_ARGUMENTS);
        ReplicationCommand decodedBig = bigReader.read();
        assertEquals("SET", decodedBig.name());
        assertEquals(payload.length, decodedBig.arguments().get(2).length);
        assertEquals(bigFrame.size(), decodedBig.encodedBytes());

        int argCount = 100_001;
        ByteArrayOutputStream manyArgs = new ByteArrayOutputStream(argCount * 8);
        manyArgs.write(("*" + argCount + "\r\n$3\r\nDEL\r\n").getBytes(StandardCharsets.US_ASCII));
        byte[] oneKey = "$1\r\nk\r\n".getBytes(StandardCharsets.US_ASCII);
        for (int i = 1; i < argCount; i++)
            manyArgs.write(oneKey);
        var argsIn = new CountingInputStream(new ByteArrayInputStream(manyArgs.toByteArray()));
        var argsReader = new ReplicationCommandReader(new RespCodec(argsIn, OutputStream.nullOutputStream()), argsIn, 0,
                ReplicationCommandReader.DEFAULT_MAX_FRAME_BYTES, ReplicationCommandReader.DEFAULT_MAX_ARGUMENTS);
        ReplicationCommand decodedMany = argsReader.read();
        assertEquals("DEL", decodedMany.name());
        assertEquals(argCount, decodedMany.arguments().size());
    }

    @Test
    void limitDiagnosticsIncludeMetadataWithoutLeakingKeysOrValues() {
        String secretKey = "secret-key-xyz";
        String secretValue = "super-sensitive-payload-99999999999999999999999999";
        String frame = "*3\r\n$3\r\nSET\r\n$" + secretKey.length() + "\r\n" + secretKey + "\r\n$"
                + secretValue.length() + "\r\n" + secretValue + "\r\n";
        RespProtocolException frameError = assertThrows(RespProtocolException.class, reader(frame, 48)::read);
        String msg = frameError.getMessage();
        assertTrue(msg.startsWith("REPLICATION_FRAME_LIMIT:"), msg);
        assertTrue(msg.contains("command=SET"), msg);
        assertTrue(msg.contains("argIndex=2/3"), msg);
        assertTrue(msg.contains("bulkBytes=" + secretValue.length()), msg);
        assertTrue(msg.contains("maxFrameBytes=48"), msg);
        assertTrue(msg.contains("offset=11"), msg);
        assertFalse(msg.contains(secretKey), msg);
        assertFalse(msg.contains(secretValue), msg);

        RespProtocolException argError = assertThrows(RespProtocolException.class,
                reader("*70000\r\n$3\r\nDEL\r\n", 1024)::read);
        assertTrue(argError.getMessage().startsWith("REPLICATION_ARGUMENT_LIMIT:"), argError.getMessage());
        assertTrue(argError.getMessage().contains("declared arguments=70000"), argError.getMessage());
        assertTrue(argError.getMessage().contains("limit=65536"), argError.getMessage());
        assertTrue(argError.getMessage().contains("offset=11"), argError.getMessage());
    }

    @Test
    void truncatedHugeArrayDeclarationThrowsEofWithoutPreallocatingAndHardLimitsAreEnforced() {
        byte[] truncated = "*5000000\r\n".getBytes(StandardCharsets.US_ASCII);
        var codec = new RespCodec(new ByteArrayInputStream(truncated), OutputStream.nullOutputStream());
        assertThrows(EOFException.class, codec::read);

        var input = new CountingInputStream(new ByteArrayInputStream(new byte[0]));
        var emptyCodec = new RespCodec(input, OutputStream.nullOutputStream());
        assertThrows(IllegalArgumentException.class, () -> new ReplicationCommandReader(emptyCodec, input, 0,
                ReplicationCommandReader.HARD_MAX_FRAME_BYTES + 1, 100));
        assertThrows(IllegalArgumentException.class, () -> new ReplicationCommandReader(emptyCodec, input, 0,
                1024, ReplicationCommandReader.HARD_MAX_ARGUMENTS + 1));
    }

    private ReplicationCommandReader reader(String frame, int bytes) {
        var input = new CountingInputStream(new ByteArrayInputStream(frame.getBytes(StandardCharsets.US_ASCII)));
        return new ReplicationCommandReader(new RespCodec(input, OutputStream.nullOutputStream()), input, 10, bytes,
                65_536);
    }
}
