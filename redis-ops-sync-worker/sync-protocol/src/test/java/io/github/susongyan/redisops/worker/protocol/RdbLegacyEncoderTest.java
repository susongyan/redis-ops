package io.github.susongyan.redisops.worker.protocol;

import static org.junit.jupiter.api.Assertions.*;
import static io.github.susongyan.redisops.worker.protocol.RdbTestInput.listpack;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

import io.github.susongyan.redisops.worker.protocol.RdbTestInput.Rdb;

/**
 * {@link RdbLegacyEncoder}: the re-encodings of ADR-041 §1, read back with the test's own decoder
 * of the plain value formats, and what the encoder refuses. The source values are written in the
 * wire layout of {@code rdbSaveObject}: a hash, zset or set listpack value is its listpack as one
 * RDB string; a quicklist2 value is a node count and, per node, the container byte (1 plain,
 * 2 packed, as Redis writes them) and the data.
 */
class RdbLegacyEncoderTest {
    private static final int TYPE_STRING = 0, TYPE_LIST = 1, TYPE_SET = 2, TYPE_HASH = 4, TYPE_ZSET_2 = 5,
            TYPE_MODULE = 6, TYPE_MODULE_2 = 7, TYPE_HASH_ZIPMAP = 9, TYPE_LIST_ZIPLIST = 10,
            TYPE_SET_INTSET = 11, TYPE_ZSET_ZIPLIST = 12, TYPE_HASH_ZIPLIST = 13, TYPE_LIST_QUICKLIST = 14,
            TYPE_STREAM_LISTPACKS = 15, TYPE_HASH_LISTPACK = 16, TYPE_ZSET_LISTPACK = 17,
            TYPE_LIST_QUICKLIST_2 = 18, TYPE_STREAM_LISTPACKS_2 = 19, TYPE_SET_LISTPACK = 20,
            TYPE_STREAM_LISTPACKS_3 = 21, TYPE_HASH_METADATA_PRE_GA = 22, TYPE_HASH_LISTPACK_EX_PRE_GA = 23,
            TYPE_HASH_METADATA = 24, TYPE_HASH_LISTPACK_EX = 25;

    private static final RdbTarget FIVE = RdbTarget.of("5.0.7");

    @Test
    void aHashListpackBecomesAHashOfFieldAndValueStrings() {
        Value value = Value.of(convert("h", TYPE_HASH_LISTPACK, listpackValue(str("f1"), str("v1"), str("f2"),
                str("v2"))));
        assertEquals(TYPE_HASH, value.type());
        assertEquals(2, value.count());
        assertEquals(List.of("f1", "v1", "f2", "v2"), value.items());
    }

    @Test
    void integerEncodedEntriesComeOutAsTheirDecimalText() {
        String[] numbers = {"0", "127", "-1", "4095", "-4096", "32767", "-32768", "8388607", "-8388608",
                "2147483647", "-2147483648", "9223372036854775807", "-9223372036854775808"};
        byte[][] entries = new byte[numbers.length * 2][];
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < numbers.length; i++) {
            entries[2 * i] = integerEntry(numbers[i]);
            entries[2 * i + 1] = str("v" + i);
            expected.add(numbers[i]);
            expected.add("v" + i);
        }
        Value value = Value.of(convert("h", TYPE_HASH_LISTPACK, listpackValue(entries)));
        assertEquals(numbers.length, value.count());
        assertEquals(expected, value.items());
    }

    @Test
    void aZsetListpackBecomesAZsetWithBinaryScores() {
        Value value = Value.of(convert("z", TYPE_ZSET_LISTPACK, listpackValue(str("a"), str("1.5"),
                str("b"), str("inf"), str("c"), str("-inf"), str("d"), str("1.7976931348623157e+308"),
                str("e"), str("-1.7976931348623157e+308"), str("f"), str("-0"), str("g"), str("0"))));
        assertEquals(TYPE_ZSET_2, value.type());
        assertEquals(7, value.count());
        assertEquals(List.of("a", "b", "c", "d", "e", "f", "g"), value.items());
        assertEquals(1.5, value.scores().get(0));
        assertEquals(Double.POSITIVE_INFINITY, value.scores().get(1));
        assertEquals(Double.NEGATIVE_INFINITY, value.scores().get(2));
        assertEquals(Double.MAX_VALUE, value.scores().get(3));
        assertEquals(-Double.MAX_VALUE, value.scores().get(4));
        assertEquals(Double.doubleToLongBits(-0.0), Double.doubleToLongBits(value.scores().get(5)),
                "the sign of a zero score survives");
        assertEquals(0.0, value.scores().get(6));
    }

    @Test
    void aZsetMemberMayBeIntegerEncodedAndItsScoreToo() {
        Value value = Value.of(convert("z", TYPE_ZSET_LISTPACK, listpackValue(int7(7), str("2.25"),
                integerEntry("1234567890123"), int7(3))));
        assertEquals(List.of("7", "1234567890123"), value.items());
        assertEquals(List.of(2.25, 3.0), value.scores());
    }

    @Test
    void aQuicklist2BecomesAListOfEveryNodesElementsInOrder() {
        Value value = Value.of(convert("l", TYPE_LIST_QUICKLIST_2, rdb -> {
            rdb.length(4);
            rdb.length(2); // listpack node
            rdb.string(listpack(str("a"), str("b"), int7(9)));
            rdb.length(1); // plain node: one element
            rdb.string("plain");
            rdb.length(2); // LZF-compressed listpack node
            rdb.writeLzfBlob(listpack(str("c"), integerEntry("-70000")));
            rdb.length(2); // LZF-compressed listpack node with several entries
            rdb.writeLzfBlob(listpack(str("d".repeat(40)), str("e".repeat(40)), str("f".repeat(40)),
                    str("g".repeat(40))));
        }));
        assertEquals(TYPE_LIST, value.type());
        assertEquals(10, value.count());
        assertEquals(List.of("a", "b", "9", "plain", "c", "-70000", "d".repeat(40), "e".repeat(40),
                "f".repeat(40), "g".repeat(40)), value.items());
    }

    @Test
    void aQuicklist2AsARealSevenZeroDumpsItBecomesItsElements() {
        // The value bytes of RPUSH l a b c on a real 7.0.10 server, verbatim: one node, container 2
        // (QUICKLIST_NODE_CONTAINER_PACKED), holding a listpack of three strings. Read with the two
        // container kinds swapped, the whole listpack came out as the one element of a plain node.
        Value value = Value.of(RdbLegacyEncoder.convert(bytes("l"),
                HexFormat.ofDelimiter(" ").parseHex("12 01 02 10 10 00 00 00 03 00 81 61 02 81 62 02 81 63 02 ff"),
                FIVE));
        assertEquals(TYPE_LIST, value.type());
        assertEquals(List.of("a", "b", "c"), value.items());
    }

    @Test
    void aCompressedPlainNodeIsOneElement() {
        Value value = Value.of(convert("l", TYPE_LIST_QUICKLIST_2, rdb -> {
            rdb.length(1);
            rdb.length(1);
            rdb.writeLzfBlob("x".repeat(100).getBytes(StandardCharsets.US_ASCII));
        }));
        assertEquals(List.of("x".repeat(100)), value.items());
    }

    @Test
    void aSetListpackBecomesASet() {
        Value value = Value.of(convert("s", TYPE_SET_LISTPACK, listpackValue(str("m1"), int7(1), str("m3"))));
        assertEquals(TYPE_SET, value.type());
        assertEquals(3, value.count());
        assertEquals(List.of("m1", "1", "m3"), value.items());
    }

    @Test
    void aCompressedListpackIsInflatedFirst() {
        // Redis saves the listpack as a plain string; the other string forms are still read as such
        Value value = Value.of(convert("h", TYPE_HASH_LISTPACK, rdb -> rdb.writeLzfBlob(listpack(
                str("a".repeat(20)), str("1"), str("b".repeat(20)), str("2")))));
        assertEquals(2, value.count());
        assertEquals(List.of("a".repeat(20), "1", "b".repeat(20), "2"), value.items());
    }

    @Test
    void theOutputUsesTheShortestPlainLengthEncodings() {
        // count 1 and a 1-byte field: 6-bit lengths; a 64-byte value: the 14-bit length
        byte[] converted = convert("h", TYPE_HASH_LISTPACK, listpackValue(str("f"), str("v".repeat(64))));
        byte[] expected = new byte[1 + 1 + 2 + 2 + 64];
        expected[0] = TYPE_HASH;
        expected[1] = 1;
        expected[2] = 1;
        expected[3] = 'f';
        expected[4] = 0x40 | (64 >> 8);
        expected[5] = 64 & 0xff;
        Arrays.fill(expected, 6, expected.length, (byte) 'v');
        assertArrayEquals(expected, converted);
        // a 14-bit count
        byte[][] hundred = new byte[100][];
        for (int i = 0; i < 100; i++)
            hundred[i] = str("m" + i);
        byte[] set = convert("s", TYPE_SET_LISTPACK, listpackValue(hundred));
        assertArrayEquals(new byte[]{TYPE_SET, 0x40 | (100 >> 8), 100 & 0xff, 2, 'm', '0'}, // "m0"
                Arrays.copyOfRange(set, 0, 6));
        assertEquals(100, Value.of(set).count());
        // a 32-bit count
        byte[][] many = new byte[20000][];
        for (int i = 0; i < 20000; i++)
            many[i] = str("m" + i);
        byte[] big = convert("s", TYPE_SET_LISTPACK, listpackValue(many));
        assertArrayEquals(new byte[]{TYPE_SET, (byte) 0x80, 0, 0, 0x4e, 0x20}, Arrays.copyOfRange(big, 0, 6));
        assertEquals(20000, Value.of(big).count());
    }

    @Test
    void duplicateFieldsAndMembersAreRefusedAsCorruptSourceData() {
        String hash = "RDB type 16 (hash (listpack))", zset = "RDB type 17 (zset (listpack))",
                set = "RDB type 20 (set (listpack))";
        assertRefused("h", TYPE_HASH_LISTPACK, listpackValue(str("f"), str("1"), str("f"), str("2")), hash,
                "duplicate hash field");
        assertRefused("h", TYPE_HASH_LISTPACK, listpackValue(str("102"), str("1"), int7(102), str("2")), hash,
                "duplicate hash field");
        assertRefused("z", TYPE_ZSET_LISTPACK, listpackValue(str("a"), str("1"), str("a"), str("2")), zset,
                "duplicate zset member");
        assertRefused("s", TYPE_SET_LISTPACK, listpackValue(str("97"), int7(97)), set, "duplicate set member");
    }

    @Test
    void aValueWithoutElementsIsRefused() {
        for (int type : new int[]{TYPE_HASH_LISTPACK, TYPE_ZSET_LISTPACK, TYPE_SET_LISTPACK})
            assertRefused("e", type, listpackValue(), "RDB type " + type + " ("
                    + RdbLegacyEncoder.typeName(type) + ")", "value has no elements");
        assertRefused("e", TYPE_LIST_QUICKLIST_2, rdb -> rdb.length(0), "RDB type 18 (list (quicklist2))",
                "value has no elements");
    }

    @Test
    void aScoreThatIsNotANumberIsRefused() {
        assertRefused("z", TYPE_ZSET_LISTPACK, listpackValue(str("a"), str("nan")),
                "RDB type 17 (zset (listpack))", "zset member has a score that is not a number");
        assertRefused("z", TYPE_ZSET_LISTPACK, listpackValue(str("a"), str("abc")),
                "RDB type 17 (zset (listpack))", "zset member has a score that is not a number");
    }

    @Test
    void aBodyThatIsNoListpackIsRefusedNamingTheKey() {
        assertRefused("h", TYPE_HASH_LISTPACK, rdb -> rdb.writeIntEncodedMember((byte) 5),
                "RDB type 16 (hash (listpack))", "corrupt compact encoding: listpack truncated header");
        assertRefused("s", TYPE_SET_LISTPACK, rdb -> rdb.string("not a listpack at all"),
                "RDB type 20 (set (listpack))", "corrupt compact encoding: listpack total bytes mismatch");
        assertRefused("h", TYPE_HASH_LISTPACK, listpackValue(str("f"), str("v"), str("orphan")),
                "RDB type 16 (hash (listpack))",
                "hash listpack has 3 entries where field and value pairs were expected");
        assertRefused("z", TYPE_ZSET_LISTPACK, listpackValue(str("a"), str("1"), str("b")),
                "RDB type 17 (zset (listpack))",
                "zset listpack has 3 entries where member and score pairs were expected");
    }

    @Test
    void bytesBehindTheValueAreRefusedNamingTheKey() {
        byte[] value = object(TYPE_HASH_LISTPACK, listpackValue(str("f"), str("v")));
        byte[] withTrailing = Arrays.copyOf(value, value.length + 1);
        RespProtocolException error = assertThrows(RespProtocolException.class,
                () -> RdbLegacyEncoder.convert(bytes("h"), withTrailing, FIVE));
        assertTrue(error.getMessage().startsWith("cannot re-encode RDB type 16 (hash (listpack)) for target "
                + "Redis 5.0: corrupt value: "), error.getMessage());
        assertTrue(error.getMessage().endsWith(" of " + withTrailing.length + " bytes read; key=h"),
                error.getMessage());
    }

    @Test
    void aNodeThatCannotBeReadIsRefusedNamingTheKey() {
        String quicklist = "RDB type 18 (list (quicklist2))";
        // LZF data whose first byte is a back reference into nothing
        assertRefused("q", TYPE_LIST_QUICKLIST_2, rdb -> {
            rdb.length(1);
            rdb.length(2);
            rdb.write(0xc0 | 3);
            rdb.length(3);
            rdb.length(20);
            rdb.write(0xff);
            rdb.write(0);
            rdb.write(0);
        }, quicklist, "invalid LZF back reference");
        // an integer-encoded node is no listpack
        assertRefused("q", TYPE_LIST_QUICKLIST_2, rdb -> {
            rdb.length(1);
            rdb.length(2);
            rdb.writeIntEncodedMember((byte) 5);
        }, quicklist, "corrupt compact encoding: listpack truncated header");
        // a container that does not exist
        assertRefused("q", TYPE_LIST_QUICKLIST_2, rdb -> {
            rdb.length(1);
            rdb.length(3);
            rdb.string(listpack(str("a")));
        }, quicklist, "invalid quicklist node container: 3");
        // a value that ends behind its node count
        assertRefused("q", TYPE_LIST_QUICKLIST_2, rdb -> {
            rdb.length(2);
            rdb.length(2);
            rdb.string(listpack(str("a")));
        }, quicklist, "corrupt value: underrun");
    }

    @Test
    void aTypeWithNoReEncodingFailsWithTheKeyAndTheTarget() {
        UnsupportedTargetEncodingException error = assertThrows(UnsupportedTargetEncodingException.class,
                () -> RdbLegacyEncoder.convert(bytes("events"), object(TYPE_STREAM_LISTPACKS_2, rdb -> {
                }),
                        FIVE));
        assertEquals("cannot deliver RDB type 19 (stream) to target Redis 5.0 (RDB version 9): "
                + "the worker cannot re-encode it; key=events", error.getMessage());
        assertEquals("events", new String(error.key(), StandardCharsets.UTF_8));
        assertEquals(19, error.rdbType());
        assertEquals("5.0.7", error.targetVersion());
        error.key()[0] = 'E';
        assertEquals("events", new String(error.key(), StandardCharsets.UTF_8), "a copy each time");
    }

    @Test
    void everyTypeHasANameForMessages() {
        assertEquals("string", RdbLegacyEncoder.typeName(TYPE_STRING));
        assertEquals("list", RdbLegacyEncoder.typeName(TYPE_LIST));
        assertEquals("set", RdbLegacyEncoder.typeName(TYPE_SET));
        assertEquals("zset", RdbLegacyEncoder.typeName(3));
        assertEquals("hash", RdbLegacyEncoder.typeName(TYPE_HASH));
        assertEquals("zset", RdbLegacyEncoder.typeName(TYPE_ZSET_2));
        assertEquals("module", RdbLegacyEncoder.typeName(TYPE_MODULE));
        assertEquals("module", RdbLegacyEncoder.typeName(TYPE_MODULE_2));
        assertEquals("hash (zipmap)", RdbLegacyEncoder.typeName(TYPE_HASH_ZIPMAP));
        assertEquals("list (ziplist)", RdbLegacyEncoder.typeName(TYPE_LIST_ZIPLIST));
        assertEquals("set (intset)", RdbLegacyEncoder.typeName(TYPE_SET_INTSET));
        assertEquals("zset (ziplist)", RdbLegacyEncoder.typeName(TYPE_ZSET_ZIPLIST));
        assertEquals("hash (ziplist)", RdbLegacyEncoder.typeName(TYPE_HASH_ZIPLIST));
        assertEquals("list (quicklist)", RdbLegacyEncoder.typeName(TYPE_LIST_QUICKLIST));
        assertEquals("stream", RdbLegacyEncoder.typeName(TYPE_STREAM_LISTPACKS));
        assertEquals("hash (listpack)", RdbLegacyEncoder.typeName(TYPE_HASH_LISTPACK));
        assertEquals("zset (listpack)", RdbLegacyEncoder.typeName(TYPE_ZSET_LISTPACK));
        assertEquals("list (quicklist2)", RdbLegacyEncoder.typeName(TYPE_LIST_QUICKLIST_2));
        assertEquals("stream", RdbLegacyEncoder.typeName(TYPE_STREAM_LISTPACKS_2));
        assertEquals("set (listpack)", RdbLegacyEncoder.typeName(TYPE_SET_LISTPACK));
        assertEquals("stream", RdbLegacyEncoder.typeName(TYPE_STREAM_LISTPACKS_3));
        assertEquals("hash with field TTL (pre-GA)", RdbLegacyEncoder.typeName(TYPE_HASH_METADATA_PRE_GA));
        assertEquals("hash with field TTL (pre-GA)", RdbLegacyEncoder.typeName(TYPE_HASH_LISTPACK_EX_PRE_GA));
        assertEquals("hash with field TTL", RdbLegacyEncoder.typeName(TYPE_HASH_METADATA));
        assertEquals("hash with field TTL", RdbLegacyEncoder.typeName(TYPE_HASH_LISTPACK_EX));
        assertEquals("unknown", RdbLegacyEncoder.typeName(26));
        assertEquals("unknown", RdbLegacyEncoder.typeName(250));
    }

    @Test
    void aFunctionLibraryFailsNamingTheTargetButNoKey() {
        UnsupportedTargetEncodingException error = UnsupportedTargetEncodingException.functionLibrary(FIVE);
        assertEquals("the source carries a Redis Function library, which target Redis 5.0 (RDB version 9) "
                + "does not support: Functions need Redis 7.0", error.getMessage());
        assertNull(error.key());
        assertEquals(UnsupportedTargetEncodingException.NO_KEY_TYPE, error.rdbType());
        assertEquals("5.0.7", error.targetVersion());
    }

    @Test
    void aKeyLabelKeepsControlCharactersOnOneLine() {
        assertEquals("; key=plain", UnsupportedTargetEncodingException.keyLabel(bytes("plain")));
        assertEquals("; key=a\\r\\nb\\t\\x01\\x7f",
                UnsupportedTargetEncodingException.keyLabel("a\r\nb\t\u0001\u007f".getBytes(StandardCharsets.UTF_8)));
        assertEquals("", UnsupportedTargetEncodingException.keyLabel(null));
        assertEquals("; key=", UnsupportedTargetEncodingException.keyLabel(new byte[0]));
        assertEquals("; key=中文", UnsupportedTargetEncodingException.keyLabel(bytes("中文")));
        String label = UnsupportedTargetEncodingException.keyLabel(bytes("k".repeat(1500)));
        assertEquals(1003, label.length());
        assertTrue(label.startsWith("; key=kkkk"));
        assertTrue(label.endsWith("..."));
    }

    // ---------------------------------------------------------------------------------------------

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] convert(String key, int type, Rdb.Value body) {
        return RdbLegacyEncoder.convert(bytes(key), object(type, body), FIVE);
    }

    /** {@code [type][body]} exactly as a source records it. */
    private static byte[] object(int type, Rdb.Value body) {
        Rdb rdb = new Rdb();
        rdb.write(type);
        body.write(rdb);
        return rdb.raw();
    }

    private static void assertRefused(String key, int type, Rdb.Value body, String namedType,
            String reason) {
        RespProtocolException error = assertThrows(RespProtocolException.class,
                () -> RdbLegacyEncoder.convert(bytes(key), object(type, body), FIVE));
        assertFalse(error instanceof UnsupportedTargetEncodingException, error.getMessage());
        assertEquals("cannot re-encode " + namedType + " for target Redis 5.0: " + reason + "; key=" + key,
                error.getMessage());
    }

    /** A hash, zset or set listpack value: its listpack as one RDB string, nothing in front. */
    private static Rdb.Value listpackValue(byte[]... entries) {
        byte[] blob = listpack(entries);
        return rdb -> rdb.string(blob);
    }

    // --- listpack builders (Redis listpack.c encodings) ------------------------------------------

    private static byte[] listpack(byte[]... entries) {
        var body = new ByteArrayOutputStream();
        for (byte[] entry : entries) {
            body.writeBytes(entry);
            if (entry.length <= 127) {
                body.write(entry.length); // backlen
            } else {
                body.write(0x80 | (entry.length >> 8));
                body.write(entry.length & 0xff);
            }
        }
        body.write(0xff);
        var lp = new ByteArrayOutputStream();
        writeLe(lp, 6 + body.size(), 4); // tot-bytes
        writeLe(lp, entries.length, 2); // num-elements
        lp.writeBytes(body.toByteArray());
        return lp.toByteArray();
    }

    /** A string entry in the narrowest of the 6-bit, 12-bit and 32-bit length forms. */
    private static byte[] str(String value) {
        return str(value.getBytes(StandardCharsets.US_ASCII));
    }

    private static byte[] str(byte[] value) {
        var out = new ByteArrayOutputStream();
        if (value.length < 64) {
            out.write(0x80 | value.length);
        } else if (value.length < 4096) {
            out.write(0xe0 | (value.length >> 8));
            out.write(value.length & 0xff);
        } else {
            out.write(0xf0);
            writeLe(out, value.length, 4);
        }
        out.writeBytes(value);
        return out.toByteArray();
    }

    /** An integer entry in whichever encoding a listpack would pick for it. */
    private static byte[] integerEntry(String number) {
        long value = Long.parseLong(number);
        if (value >= 0 && value <= 127)
            return int7((int) value);
        if (value >= -4096 && value <= 4095)
            return int13((int) value);
        if (value >= Short.MIN_VALUE && value <= Short.MAX_VALUE)
            return int16((int) value);
        if (value >= -8388608 && value <= 8388607)
            return int24((int) value);
        if (value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE)
            return int32((int) value);
        return int64(value);
    }

    private static byte[] int7(int value) {
        return new byte[]{(byte) value};
    }

    private static byte[] int13(int value) {
        return new byte[]{(byte) (0xc0 | ((value >> 8) & 0x1f)), (byte) value};
    }

    private static byte[] int16(int value) {
        return le(0xf1, value, 2);
    }

    private static byte[] int24(int value) {
        return le(0xf2, value, 3);
    }

    private static byte[] int32(int value) {
        return le(0xf3, value, 4);
    }

    private static byte[] int64(long value) {
        return le(0xf4, value, 8);
    }

    private static byte[] le(int encoding, long value, int bytes) {
        var out = new ByteArrayOutputStream();
        out.write(encoding);
        writeLe(out, value, bytes);
        return out.toByteArray();
    }

    private static void writeLe(ByteArrayOutputStream out, long value, int bytes) {
        for (int i = 0; i < bytes; i++)
            out.write((int) (value >>> (8 * i)) & 0xff);
    }

    // --- the test's own reader of the plain value formats (Redis rdb.c, 5.0's loader) ----------

    /**
     * A plain RDB value as Redis 5.0's loader reads it: the type byte, the element count and the
     * elements. Strings are read from their length only — an integer or LZF encoding would be a
     * framing bug here.
     */
    private record Value(int type, long count, List<String> items, List<Double> scores) {
        static Value of(byte[] object) {
            var reader = new Reader(object);
            int type = reader.u8();
            List<String> items = new ArrayList<>();
            List<Double> scores = new ArrayList<>();
            long count = 1;
            if (type == TYPE_STRING) {
                items.add(reader.string());
            } else if (type == TYPE_LIST || type == TYPE_SET) {
                count = reader.length();
                for (long i = 0; i < count; i++)
                    items.add(reader.string());
            } else if (type == TYPE_HASH) {
                count = reader.length();
                for (long i = 0; i < 2 * count; i++)
                    items.add(reader.string());
            } else if (type == TYPE_ZSET_2) {
                count = reader.length();
                for (long i = 0; i < count; i++) {
                    items.add(reader.string());
                    scores.add(reader.doubleLe());
                }
            } else {
                fail("not a plain value type: " + type);
            }
            assertEquals(object.length, reader.pos, "bytes behind the value");
            return new Value(type, count, items, scores);
        }
    }

    private static final class Reader {
        private final byte[] buf;
        int pos;

        Reader(byte[] buf) {
            this.buf = buf;
        }

        int u8() {
            return buf[pos++] & 0xff;
        }

        long length() {
            int first = u8();
            if ((first & 0xc0) == 0)
                return first & 0x3f;
            if ((first & 0xc0) == 0x40)
                return ((first & 0x3f) << 8) | u8();
            if (first == 0x80) {
                long value = 0;
                for (int i = 0; i < 4; i++)
                    value = (value << 8) | u8();
                return value;
            }
            return fail("not a plain length: 0x" + Integer.toHexString(first) + " at " + (pos - 1));
        }

        String string() {
            assertTrue((buf[pos] & 0xc0) != 0xc0, "integer or LZF encoded string at " + pos);
            long len = length();
            String value = new String(buf, pos, (int) len, StandardCharsets.ISO_8859_1);
            pos += (int) len;
            return value;
        }

        double doubleLe() {
            long bits = 0;
            for (int i = 0; i < 8; i++)
                bits |= (long) u8() << (8 * i);
            return Double.longBitsToDouble(bits);
        }
    }
}
