package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationReply.RdbTransfer;
import java.io.*;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

class RdbTransferInputTest {
    private static final String EOF = "0123456789abcdef0123456789abcdef01234567";
    private static final String RESP = "*1\r\n$4\r\nPING\r\n";

    @Test
    void boundedReadAheadPreservesFirstCommandAcrossEveryMarkerSplit() throws Exception {
        String payload = "REDIS" + EOF.substring(0, 39) + "other";
        for (String marker : new String[]{"", EOF}) {
            for (int chunk = 1; chunk <= payload.length() + EOF.length() + RESP.length(); chunk++) {
                int max = chunk;
                var wire = new ByteArrayInputStream((payload + marker + RESP).getBytes(US_ASCII)) {
                    @Override
                    public int read(byte[] buffer, int offset, int length) {
                        return super.read(buffer, offset, Math.min(length, max));
                    }
                };
                var source = new PushbackInputStream(wire, 65536);
                var progress = new AtomicLong();
                var input = new RdbTransferInput(source,
                        marker.isEmpty() ? new RdbTransfer(payload.length(), null) : new RdbTransfer(-1, marker),
                        progress::set);
                try (var parser = new BufferedInputStream(input)) {
                    assertEquals(payload, new String(parser.readNBytes(payload.length()), US_ASCII));
                    assertEquals(payload.length(), input.finish(payload.length()));
                    assertEquals(payload.length(), progress.get());
                }
                assertEquals(RESP, new String(source.readAllBytes(), US_ASCII));
            }
        }
    }

    @Test
    void rejectsTruncationAndUnparsedBytesEvenAfterParserPrefetch() throws Exception {
        for (var descriptor : new RdbTransfer[]{new RdbTransfer(6, null), new RdbTransfer(-1, EOF)}) {
            var input = new RdbTransferInput(new PushbackInputStream(new ByteArrayInputStream(new byte[5])), descriptor,
                    n -> {
                    });
            assertThrows(EOFException.class, input::readAllBytes);
        }
        var input = new RdbTransferInput(new PushbackInputStream(new ByteArrayInputStream(new byte[6])),
                new RdbTransfer(6, null), n -> {
                });
        assertEquals(6, input.readAllBytes().length);
        assertThrows(IOException.class, () -> input.finish(5));
    }
}
