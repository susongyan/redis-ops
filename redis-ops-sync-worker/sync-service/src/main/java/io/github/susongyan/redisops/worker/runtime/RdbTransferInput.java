package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationReply;
import io.github.susongyan.redisops.worker.protocol.RdbTransferReader;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.function.LongConsumer;

/** A non-owning RDB view of the PSYNC socket. Parser read-ahead must never consume RESP. */
final class RdbTransferInput extends InputStream {
    private final PushbackInputStream source;
    private final LongConsumer progress;
    private final byte[] marker;
    private final byte[] buffer;
    private long remaining;
    private long delivered;
    private int cursor;
    private int end;
    private int held;
    private boolean found;

    RdbTransferInput(PushbackInputStream source, ReplicationReply.RdbTransfer transfer, LongConsumer progress) {
        this.source = source;
        this.progress = progress;
        remaining = transfer.length();
        marker = transfer.diskless() ? transfer.eofMarker().getBytes(StandardCharsets.US_ASCII) : null;
        buffer = marker == null ? null : new byte[RdbTransferReader.READ_BYTES + marker.length - 1];
    }

    @Override
    public int read() throws IOException {
        byte[] one = new byte[1];
        return read(one, 0, 1) < 0 ? -1 : one[0] & 255;
    }

    @Override
    public int read(byte[] dest, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, dest.length);
        if (length == 0)
            return 0;
        int n;
        if (marker == null) {
            if (remaining == 0)
                return -1;
            n = source.read(dest, offset, (int) Math.min(length, remaining));
            if (n < 0)
                throw new EOFException("truncated fixed-length RDB transfer");
            remaining -= n;
        } else {
            while (cursor == end && !found)
                refill();
            if (cursor == end)
                return -1;
            n = Math.min(length, end - cursor);
            System.arraycopy(buffer, cursor, dest, offset, n);
            cursor += n;
        }
        delivered += n;
        progress.accept(delivered);
        return n;
    }

    private void refill() throws IOException {
        System.arraycopy(buffer, end, buffer, 0, held);
        int n = source.read(buffer, held, RdbTransferReader.READ_BYTES);
        if (n < 0)
            throw new EOFException("diskless RDB marker missing");
        int available = held + n;
        cursor = 0;
        for (int i = 0; i <= available - marker.length; i++) {
            if (buffer[i] == marker[0]
                    && java.util.Arrays.equals(buffer, i, i + marker.length, marker, 0, marker.length)) {
                int after = i + marker.length;
                if (after < available)
                    source.unread(buffer, after, available - after);
                end = i;
                found = true;
                return;
            }
        }
        held = Math.min(marker.length - 1, available);
        end = available - held;
    }

    long finish(long parsed) throws IOException {
        if (delivered != parsed || read() != -1)
            throw new IOException("RDB size does not match the replication transfer");
        return delivered;
    }
}
