package io.github.susongyan.redisops.worker.runtime;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * The record format of {@code receive-times.bin}, the sidecar through which a channel's receive-time
 * index survives a restart (ADR-053): {@code RDT1}, a count, and that many pairs of a replication
 * end offset and the source time noted there, rising in offset. The spool seals and stores the file
 * ({@link EncryptedSpool#writeSidecar}); this class only turns an index into bytes and back, and
 * judges what it reads. Anything that is not whole and in order is had as nothing: a restart that
 * cannot trust the index goes without one, as every restart did before the index was kept.
 */
final class ReceiveTimeJournal {
    private static final byte[] MAGIC = "RDT1".getBytes(StandardCharsets.US_ASCII);
    static final int HEADER_BYTES = MAGIC.length + Integer.BYTES;
    static final int ENTRY_BYTES = 2 * Long.BYTES;

    private ReceiveTimeJournal() {
    }

    /**
     * The {@code count} pairs of the ring from {@code head} on, in their order: offset and noted
     * time, both as the ring keeps them.
     */
    static byte[] encode(long[] offsets, long[] times, int head, int count) {
        ByteBuffer out = ByteBuffer.allocate(HEADER_BYTES + count * ENTRY_BYTES);
        out.put(MAGIC);
        out.putInt(count);
        for (int i = 0; i < count; i++) {
            int index = (head + i) % offsets.length;
            out.putLong(offsets[index]);
            out.putLong(times[index]);
        }
        return out.array();
    }

    /** Pairs already in file order — offset, time, offset, time … — as {@link #decode} hands them back. */
    static byte[] encode(long[] entries) {
        if (entries.length % 2 != 0)
            throw new IllegalArgumentException("a receive-time entry is an offset and a time");
        ByteBuffer out = ByteBuffer.allocate(HEADER_BYTES + entries.length * Long.BYTES);
        out.put(MAGIC);
        out.putInt(entries.length / 2);
        for (long entry : entries)
            out.putLong(entry);
        return out.array();
    }

    /**
     * The pairs read from {@code plain} — offset, time, offset, time … — or {@code null} when it is
     * no index this worker can trust: torn, of another format, holding more than {@code maxEntries}
     * pairs, out of offset order, or with a time that is no noted time ({@code -1}).
     */
    static long[] decode(byte[] plain, int maxEntries) {
        if (plain == null || plain.length < HEADER_BYTES)
            return null;
        ByteBuffer in = ByteBuffer.wrap(plain);
        byte[] magic = new byte[MAGIC.length];
        in.get(magic);
        if (!Arrays.equals(magic, MAGIC))
            return null;
        int count = in.getInt();
        if (count < 0 || count > maxEntries || plain.length != HEADER_BYTES + count * ENTRY_BYTES)
            return null;
        long[] entries = new long[count * 2];
        for (int i = 0; i < count; i++) {
            long offset = in.getLong();
            long time = in.getLong();
            if (i > 0 && offset <= entries[2 * i - 2])
                return null;
            if (time == -1)
                return null;
            entries[2 * i] = offset;
            entries[2 * i + 1] = time;
        }
        return entries;
    }
}
