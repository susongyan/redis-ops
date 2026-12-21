package io.github.susongyan.redisops.worker.protocol;

import java.util.ArrayList;
import java.util.List;

/**
 * Reads the wire bytes of one recorded RDB value — the type byte followed by the value's body — back
 * from an in-memory buffer. The split path re-parses with it the bytes recorded before a value crossed
 * the RESTORE threshold ({@link RdbStreamParser}); {@link RdbLegacyEncoder} reads with it a value it
 * re-encodes for an older target. Working from the recorded copy keeps the not-crossed common path
 * allocation-free. A buffer that disagrees with its own framing throws {@link RespProtocolException};
 * for the split path that means a corrupt stream or a decoder bug and falls back to RESTORE. Nothing
 * here reads from the stream or advances its CRC.
 */
final class RdbPrefixReader {
    record Length(long value, boolean encoded) {
    }

    /**
     * One node of a quicklist as RDB saves it: the container kind and the node's bytes. The
     * kinds are Redis's own ({@code QUICKLIST_NODE_CONTAINER_*}): a plain node is one element as
     * it is, a packed node is a ziplist (RDB up to 9) or a listpack (RDB 10+) of elements.
     */
    record QuicklistNode(int container, byte[] blob) {
        static final int PLAIN = 1;
        static final int PACKED = 2;
    }

    private final byte[] buf;
    /** Start of every error message: what the bytes being read are. */
    private final String context;
    private int pos;

    RdbPrefixReader(byte[] buf) {
        this(buf, "corrupt recorded prefix");
    }

    RdbPrefixReader(byte[] buf, String context) {
        this.buf = buf;
        this.context = context;
    }

    /**
     * The first {@code expectedElements} elements of a recorded list / set / zset / hash value, i.e.
     * one element past the threshold crossing. The bytes behind them belong to the caller.
     */
    static List<RdbEvent.KeyElement> readElements(byte[] prefix, int type, long expectedElements) {
        RdbPrefixReader r = new RdbPrefixReader(prefix);
        r.readType(type);
        long count = r.readLength();
        if (count < expectedElements)
            throw r.corrupt("element count smaller than recorded");
        int arity = arityOf(type);
        List<RdbEvent.KeyElement> out = new ArrayList<>(Math.toIntExact(expectedElements));
        for (long i = 0; i < expectedElements; i++) {
            byte[] member = r.readString();
            byte[] value = arity == 2 ? r.readString() : null;
            byte[] score = null;
            if (type == RdbStreamParser.TYPE_ZSET)
                score = r.readLegacyDoubleText();
            else if (type == RdbStreamParser.TYPE_ZSET_2)
                score = RdbStreamParser.scoreText(r.readLittleEndianLong());
            out.add(new RdbEvent.KeyElement(member, value, score));
        }
        return out;
    }

    /** The first {@code expectedNodes} nodes of a recorded quicklist value (type 14 or 18). */
    static List<QuicklistNode> readQuicklistNodes(byte[] prefix, int type, long expectedNodes) {
        RdbPrefixReader r = new RdbPrefixReader(prefix);
        r.readType(type);
        long count = r.readLength();
        if (count < expectedNodes)
            throw r.corrupt("node count smaller than recorded");
        List<QuicklistNode> out = new ArrayList<>(Math.toIntExact(expectedNodes));
        for (long i = 0; i < expectedNodes; i++) {
            // A quicklist of the kind before 7.0 has no container byte: every node is a ziplist.
            int container = type == RdbStreamParser.TYPE_LIST_QUICKLIST_2 ? (int) r.readLength() : QuicklistNode.PACKED;
            if (container != QuicklistNode.PLAIN && container != QuicklistNode.PACKED)
                throw r.corrupt("invalid quicklist node container: " + container);
            out.add(new QuicklistNode(container, r.readString()));
        }
        return out;
    }

    /**
     * 2 for the paired encodings — a hash's field and value, a compact zset's member and score text
     * — in whatever encoding the value is saved, 1 for lists and sets. The plain zsets (3, 5) keep
     * 1: their score is not a string.
     */
    static int arityOf(int type) {
        return switch (type) {
            case RdbStreamParser.TYPE_HASH, RdbStreamParser.TYPE_HASH_ZIPMAP, RdbStreamParser.TYPE_HASH_ZIPLIST,
                    RdbStreamParser.TYPE_HASH_LISTPACK, RdbStreamParser.TYPE_ZSET_ZIPLIST,
                    RdbStreamParser.TYPE_ZSET_LISTPACK ->
                2;
            default -> 1;
        };
    }

    /** The type byte that leads the buffer, which must be {@code type}. */
    void readType(int type) {
        if (readUnsignedByte() != type)
            throw corrupt("type mismatch");
    }

    /** A plain RDB length; one of the encoded-string forms is a framing error here. */
    long readLength() {
        Length length = readLengthValue();
        if (length.encoded)
            throw corrupt("encoded length where plain length expected");
        return length.value;
    }

    Length readLengthValue() {
        int first = readUnsignedByte(), kind = (first & 0xc0) >>> 6;
        return switch (kind) {
            case 0 -> new Length(first & 0x3f, false);
            case 1 -> new Length(((first & 0x3f) << 8) | readUnsignedByte(), false);
            case 2 -> {
                int selector = first & 0x3f;
                if (selector == 0)
                    yield new Length(readBigEndianInt() & 0xffffffffL, false);
                if (selector == 1)
                    yield new Length(readBigEndianLong(), false);
                throw corrupt("invalid RDB length selector: " + selector);
            }
            case 3 -> new Length(first & 0x3f, true);
            default -> throw new IllegalStateException();
        };
    }

    /** One RDB string: plain, integer-encoded, or LZF-compressed, returned as its plain bytes. */
    byte[] readString() {
        Length length = readLengthValue();
        if (!length.encoded)
            return slice(Math.toIntExact(length.value));
        return switch ((int) length.value) {
            case 0 -> integerBytes((byte) readUnsignedByte());
            case 1 -> integerBytes((short) readLittleEndian(2));
            case 2 -> integerBytes((int) readLittleEndian(4));
            case 3 -> {
                long compressed = readLength(), uncompressed = readLength();
                yield RdbStreamParser.Lzf.decompress(slice(Math.toIntExact(compressed)),
                        Math.toIntExact(uncompressed));
            }
            default -> throw corrupt("unknown encoded RDB string: " + length.value);
        };
    }

    /** A legacy (text) double as the score text the element events carry. */
    byte[] readLegacyDoubleText() {
        int len = readUnsignedByte();
        return switch (len) {
            case 253 -> RdbStreamParser.SCORE_NEG_INF.clone();
            case 254 -> RdbStreamParser.SCORE_POS_INF.clone();
            case 255 -> RdbStreamParser.SCORE_NAN.clone();
            default -> slice(len);
        };
    }

    /** Fails unless the value's body ended exactly at the buffer's end. */
    void requireConsumed() {
        if (pos != buf.length)
            throw corrupt(pos + " of " + buf.length + " bytes read");
    }

    private int readUnsignedByte() {
        if (pos >= buf.length)
            throw corrupt("underrun");
        return buf[pos++] & 255;
    }

    private byte[] slice(int len) {
        if (len < 0 || pos + len > buf.length)
            throw corrupt("string reaches past the end");
        byte[] value = new byte[len];
        System.arraycopy(buf, pos, value, 0, len);
        pos += len;
        return value;
    }

    private long readLittleEndian(int bytes) {
        if (pos + bytes > buf.length)
            throw corrupt("read reaches past the end");
        long value = 0;
        for (int i = bytes - 1; i >= 0; i--)
            value = (value << 8) | (buf[pos + i] & 255L);
        pos += bytes;
        return value;
    }

    private long readLittleEndianLong() {
        return readLittleEndian(8);
    }

    private int readBigEndianInt() {
        if (pos + 4 > buf.length)
            throw corrupt("read reaches past the end");
        int value = ((buf[pos] & 255) << 24) | ((buf[pos + 1] & 255) << 16) | ((buf[pos + 2] & 255) << 8)
                | (buf[pos + 3] & 255);
        pos += 4;
        return value;
    }

    private long readBigEndianLong() {
        if (pos + 8 > buf.length)
            throw corrupt("read reaches past the end");
        long value = 0;
        for (int i = 0; i < 8; i++)
            value = (value << 8) | (buf[pos + i] & 255L);
        pos += 8;
        return value;
    }

    private static byte[] integerBytes(long value) {
        return Long.toString(value).getBytes(java.nio.charset.StandardCharsets.US_ASCII);
    }

    private RespProtocolException corrupt(String detail) {
        return new RespProtocolException(context + ": " + detail);
    }
}
