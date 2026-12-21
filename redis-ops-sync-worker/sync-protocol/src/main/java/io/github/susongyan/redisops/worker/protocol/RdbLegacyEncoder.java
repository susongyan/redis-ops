package io.github.susongyan.redisops.worker.protocol;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Re-encodes a value the target cannot load into the plain element encodings every certified Redis
 * reads — RDB list, set, hash and zset_2 (ADR-041 §1). The target then builds its own compact
 * encoding under its own configuration, as it does when it loads an RDB of its own version, so no
 * ziplist or listpack is ever written here:
 *
 * <ul>
 * <li>16 hash listpack → 4: field and value strings, pair by pair.</li>
 * <li>17 zset listpack → 5: member string and binary little-endian double, member by member.</li>
 * <li>18 quicklist2 → 1: every element of every node in order (a listpack node is unpacked, a plain
 * node is one element, an LZF-compressed node is inflated first).</li>
 * <li>20 set listpack → 2: member strings.</li>
 * </ul>
 *
 * <p>
 * On the wire a hash, zset or set listpack value is its listpack alone, as one RDB string
 * ({@code rdbSaveRawString} of the whole listpack in {@code rdbSaveObject}; loaded back with
 * {@code rdbGenericLoadStringObject}); a quicklist2 value is a node count and then, per node, the
 * container byte and the node's data as one RDB string.
 *
 * <p>
 * The output has to be sound on its own, because a target does not answer a malformed payload with
 * an error: Redis 5.0's hash loader exits the process on a duplicate field, and its zset loader
 * ignores a failed {@code dictAdd} and keeps a skiplist and a dictionary that disagree. A duplicate
 * hash field, zset member or set member is therefore refused as corrupt source data (lists may
 * repeat), and so is a value without any element. Integer-encoded entries come out as their decimal
 * text, which is the string they stand for.
 */
final class RdbLegacyEncoder {
    private RdbLegacyEncoder() {
    }

    /**
     * The value {@code object} ({@code [type][body]} as the source wrote it) in a form {@code target}
     * loads, or {@link UnsupportedTargetEncodingException} when there is none. Any other failure
     * names the key and the type.
     */
    static byte[] convert(byte[] key, byte[] object, RdbTarget target) {
        int type = object[0] & 0xff;
        RdbPrefixReader reader = new RdbPrefixReader(object, "corrupt value");
        try {
            reader.readType(type);
            byte[] converted = switch (type) {
                case RdbStreamParser.TYPE_HASH_LISTPACK -> hash(reader);
                case RdbStreamParser.TYPE_ZSET_LISTPACK -> zset(reader);
                case RdbStreamParser.TYPE_LIST_QUICKLIST_2 -> list(reader);
                case RdbStreamParser.TYPE_SET_LISTPACK -> set(reader);
                default -> throw UnsupportedTargetEncodingException.value(key, type, target);
            };
            reader.requireConsumed();
            return converted;
        } catch (RespProtocolException error) {
            if (error instanceof UnsupportedTargetEncodingException)
                throw error;
            throw new RespProtocolException("cannot re-encode RDB type " + type + " (" + typeName(type)
                    + ") for target " + target + ": " + error.getMessage()
                    + UnsupportedTargetEncodingException.keyLabel(key), error);
        }
    }

    /**
     * Re-encodes a {@code RESTORE} dump payload ({@code [type][body][2B LE RDB version][8B LE CRC64]})
     * for {@code target} (ADR-045 Class A). Returns {@code payload} unchanged when the footer RDB
     * version is already at most {@code target.rdbVersion()} and {@code target.loads(type)}.
     * Otherwise verifies the input CRC64 first (failing closed on truncation or mismatch), converts
     * incompatible encodings via {@link #convert(byte[], byte[], RdbTarget)} when needed, and writes
     * a fresh footer carrying {@code target.rdbVersion()} and its CRC64.
     */
    static byte[] reencodeDumpPayload(byte[] key, byte[] payload, RdbTarget target) {
        if (payload == null || payload.length < 11)
            throw new RespProtocolException("corrupt RESTORE dump payload: truncated ("
                    + (payload == null ? 0 : payload.length) + " bytes)"
                    + UnsupportedTargetEncodingException.keyLabel(key));
        int footer = payload.length - 10;
        int payloadVersion = (payload[footer] & 0xff) | ((payload[footer + 1] & 0xff) << 8);
        int type = payload[0] & 0xff;
        if (payloadVersion <= target.rdbVersion() && target.loads(type))
            return payload;
        int crcOffset = payload.length - 8;
        long expectedCrc = RedisCrc64.update(0L, payload, 0, crcOffset);
        long actualCrc = 0L;
        for (int i = 0; i < 8; i++)
            actualCrc |= (payload[crcOffset + i] & 0xffL) << (8 * i);
        if (expectedCrc != actualCrc)
            throw new RespProtocolException("corrupt RESTORE dump payload: CRC64 mismatch"
                    + UnsupportedTargetEncodingException.keyLabel(key));
        byte[] object = Arrays.copyOf(payload, footer);
        if (!target.loads(type))
            object = convert(key, object, target);
        byte[] out = new byte[object.length + 10];
        System.arraycopy(object, 0, out, 0, object.length);
        int version = target.rdbVersion();
        out[object.length] = (byte) (version & 0xff);
        out[object.length + 1] = (byte) ((version >>> 8) & 0xff);
        long crc = RedisCrc64.update(0L, out, 0, object.length + 2);
        for (int i = 0; i < 8; i++)
            out[object.length + 2 + i] = (byte) ((crc >>> (8 * i)) & 0xff);
        return out;
    }

    /** The type's name for messages; the table is {@link RdbTypes#typeName}. */
    static String typeName(int type) {
        return RdbTypes.typeName(type);
    }

    private static byte[] hash(RdbPrefixReader reader) {
        List<byte[]> entries = entries(reader);
        if (entries.size() % 2 != 0)
            throw new RespProtocolException("hash listpack has " + entries.size()
                    + " entries where field and value pairs were expected");
        Set<ByteBuffer> fields = new HashSet<>(capacity(entries.size() / 2));
        PlainWriter out = new PlainWriter(RdbStreamParser.TYPE_HASH);
        for (int i = 0; i < entries.size(); i += 2) {
            if (!fields.add(ByteBuffer.wrap(entries.get(i))))
                throw new RespProtocolException("duplicate hash field");
            out.pair(entries.get(i), entries.get(i + 1));
        }
        return out.bytes();
    }

    private static byte[] zset(RdbPrefixReader reader) {
        List<byte[]> entries = entries(reader);
        if (entries.size() % 2 != 0)
            throw new RespProtocolException("zset listpack has " + entries.size()
                    + " entries where member and score pairs were expected");
        Set<ByteBuffer> seen = new HashSet<>(capacity(entries.size() / 2));
        PlainWriter out = new PlainWriter(RdbStreamParser.TYPE_ZSET_2);
        for (int i = 0; i < entries.size(); i += 2) {
            byte[] member = entries.get(i);
            double score = score(entries.get(i + 1));
            if (!seen.add(ByteBuffer.wrap(member)))
                throw new RespProtocolException("duplicate zset member");
            out.member(member, score);
        }
        return out.bytes();
    }

    /**
     * The entries of the listpack a hash, zset or set listpack value is saved as: the value's body
     * is that one listpack, as a single RDB string.
     */
    private static List<byte[]> entries(RdbPrefixReader reader) {
        return RdbValueDecoder.listpackEntries(reader.readString());
    }

    private static byte[] list(RdbPrefixReader reader) {
        long nodes = reader.readLength();
        PlainWriter out = new PlainWriter(RdbStreamParser.TYPE_LIST);
        for (long i = 0; i < nodes; i++) {
            int container = Math.toIntExact(reader.readLength());
            if (container != RdbPrefixReader.QuicklistNode.PLAIN && container != RdbPrefixReader.QuicklistNode.PACKED)
                throw new RespProtocolException("invalid quicklist node container: " + container);
            byte[] blob = reader.readString();
            if (container == RdbPrefixReader.QuicklistNode.PLAIN) { // the blob is the one element
                out.element(blob);
                continue;
            }
            for (byte[] element : RdbValueDecoder.listpackEntries(blob))
                out.element(element);
        }
        return out.bytes();
    }

    private static byte[] set(RdbPrefixReader reader) {
        List<byte[]> members = entries(reader);
        Set<ByteBuffer> seen = new HashSet<>(capacity(members.size()));
        PlainWriter out = new PlainWriter(RdbStreamParser.TYPE_SET);
        for (byte[] member : members) {
            if (!seen.add(ByteBuffer.wrap(member)))
                throw new RespProtocolException("duplicate set member");
            out.element(member);
        }
        return out.bytes();
    }

    /**
     * The score a zset listpack keeps as text. Redis 7 writes {@code inf} and {@code -inf} for the
     * infinities; anything else has to be a decimal number.
     */
    private static double score(byte[] text) {
        String value = new String(text, StandardCharsets.US_ASCII);
        if (value.equals("inf"))
            return Double.POSITIVE_INFINITY;
        if (value.equals("-inf"))
            return Double.NEGATIVE_INFINITY;
        double score;
        try {
            score = Double.parseDouble(value);
        } catch (NumberFormatException notANumber) {
            score = Double.NaN;
        }
        if (Double.isNaN(score))
            throw new RespProtocolException("zset member has a score that is not a number");
        return score;
    }

    private static int capacity(long count) {
        return (int) Math.min(Math.max(16, count), 1 << 20);
    }

    /**
     * Writes an element-wise value: the type byte, the element count and the elements as RDB
     * strings. Counts and strings take the shortest plain encoding each, as {@code rdbSaveLen} and
     * {@code rdbSaveRawString} pick them in an RDB of the target's own version.
     */
    private static final class PlainWriter {
        private final int type;
        private final ByteArrayOutputStream body = new ByteArrayOutputStream();
        private long count;

        PlainWriter(int type) {
            this.type = type;
        }

        /** One list element or set member. */
        void element(byte[] value) {
            string(body, value);
            count++;
        }

        /** One field and its value. */
        void pair(byte[] field, byte[] value) {
            string(body, field);
            string(body, value);
            count++;
        }

        /** One member and its score, as the binary double RDB zset_2 carries. */
        void member(byte[] member, double score) {
            string(body, member);
            long bits = Double.doubleToLongBits(score);
            for (int i = 0; i < 8; i++)
                body.write((int) (bits >>> (8 * i)) & 0xff);
            count++;
        }

        byte[] bytes() {
            if (count == 0)
                throw new RespProtocolException("value has no elements");
            if (count > 0xffffffffL)
                throw new RespProtocolException("value has too many elements: " + count);
            ByteArrayOutputStream out = new ByteArrayOutputStream(body.size() + 6);
            out.write(type);
            length(out, count);
            out.writeBytes(body.toByteArray());
            return out.toByteArray();
        }

        /** A plain RDB length in the shortest of its 6-bit, 14-bit and 32-bit forms. */
        private static void length(ByteArrayOutputStream out, long value) {
            if (value < 64) {
                out.write((int) value);
            } else if (value < 16384) {
                out.write(0x40 | (int) (value >> 8));
                out.write((int) (value & 0xff));
            } else {
                out.write(0x80);
                for (int i = 3; i >= 0; i--)
                    out.write((int) (value >>> (8 * i)) & 0xff);
            }
        }

        private static void string(ByteArrayOutputStream out, byte[] value) {
            length(out, value.length);
            out.writeBytes(value);
        }
    }
}
