package io.github.susongyan.redisops.worker.protocol;

import static org.junit.jupiter.api.Assertions.*;
import static io.github.susongyan.redisops.worker.protocol.RdbTestInput.listpack;
import static io.github.susongyan.redisops.worker.protocol.RdbTestInput.ziplist;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

import io.github.susongyan.redisops.worker.protocol.RdbTestInput.Rdb;

/**
 * {@code RdbStreamParser.parse(consumer, options, lookup)}: payloads are encoded for the target the
 * lookup names (ADR-041 §1) — the footer version, re-encoded values, and what fails instead of being
 * handed to the target as is.
 */
class RdbStreamParserTargetTest {
    private static final int TYPE_STRING = 0, TYPE_LIST = 1, TYPE_SET = 2, TYPE_HASH = 4, TYPE_ZSET_2 = 5,
            TYPE_HASH_ZIPLIST = 13, TYPE_HASH_LISTPACK = 16, TYPE_ZSET_LISTPACK = 17,
            TYPE_LIST_QUICKLIST_2 = 18, TYPE_STREAM_LISTPACKS_2 = 19, TYPE_SET_LISTPACK = 20,
            OPCODE_FUNCTION2 = 245;

    private static final RdbTarget FIVE = RdbTarget.of("5.0.7"), SEVEN = RdbTarget.of("7.0.10");

    @Test
    void aSourceUpToRdb9NeverAsksForATargetAndIsByteIdentical() throws Exception {
        Rdb rdb = new Rdb(9);
        everyOldType(rdb);
        List<RdbEvent> legacy = parse(rdb.bytes(), null, null);
        RdbStreamParser.TargetLookup neverAsked = version -> fail("asked for a target for RDB version " + version);
        assertSameEvents(legacy, parse(rdb.bytesWithCrc(), null, neverAsked));
    }

    @Test
    void theTargetIsAskedOnceWithTheSourceVersionRightBehindTheHeader() throws Exception {
        Rdb rdb = new Rdb(10);
        everyNewType(rdb);
        List<Integer> asked = new ArrayList<>();
        List<RdbEvent> events = parse(rdb.bytesWithCrc(), null, version -> {
            asked.add(version);
            return SEVEN;
        });
        assertEquals(List.of(10), asked);
        assertSameEvents(parse(rdb.bytes(), null, null), events);
    }

    @Test
    void theFooterCarriesTheOlderVersionsNumberAndItsCrc() throws Exception {
        Rdb rdb = new Rdb(10);
        rdb.key("k", TYPE_STRING, v -> v.string("v1"));
        RdbEvent.KeyValue value = onlyValue(parse(rdb.bytesWithCrc(), null, version -> FIVE));
        assertEquals(14, value.dumpPayload().length);
        assertArrayEquals(new byte[]{TYPE_STRING, 2, 'v', '1'}, body(value), "the value itself is untouched");
        assertFooter(value, 9);
    }

    @Test
    void aTargetOnTheSourcesOwnRdbVersionChangesNothing() throws Exception {
        Rdb rdb = new Rdb(10);
        everyNewType(rdb);
        assertSameEvents(parse(rdb.bytes(), null, null), parse(rdb.bytesWithCrc(), null, version -> SEVEN));
    }

    @Test
    void aTargetThatLoadsEveryValueKeepsItAndOnlyLowersTheFooter() throws Exception {
        // 7.2 writes RDB 11; a 7.0 target loads each of these values as it is, under its own footer
        Rdb rdb = new Rdb(11);
        rdb.key("h", TYPE_HASH_LISTPACK, v -> v.string(listpack("f", "1")));
        rdb.key("l", TYPE_LIST_QUICKLIST_2, v -> {
            v.length(1);
            v.length(2);
            v.string(listpack("a", "b"));
        });
        stream(rdb, "events");
        List<RdbEvent> legacy = parse(rdb.bytes(), null, null);
        List<RdbEvent> events = parse(rdb.bytesWithCrc(), null, version -> SEVEN);
        assertEquals(legacy.size(), events.size());
        for (int i = 0; i < events.size(); i++) {
            if (!(events.get(i) instanceof RdbEvent.KeyValue after))
                continue;
            var before = (RdbEvent.KeyValue) legacy.get(i);
            assertArrayEquals(body(before), body(after), "event " + i);
            assertFooter(after, 10);
        }
    }

    @Test
    void aSetListpackIsReEncodedForASevenTargetToo() throws Exception {
        // a set listpack (7.2) on a 7.0 target: the one value type of RDB 11 that RDB 10 lacks
        Rdb rdb = new Rdb(11);
        rdb.key("s", TYPE_SET_LISTPACK, v -> v.string(listpack("x", "y")));
        RdbEvent.KeyValue value = onlyValue(parse(rdb.bytesWithCrc(), null, version -> SEVEN));
        assertArrayEquals(new byte[]{TYPE_SET, 2, 1, 'x', 1, 'y'}, body(value));
        assertFooter(value, 10);
    }

    @Test
    void aQuicklist2AsARealSevenZeroDumpsItIsReEncodedToItsElements() throws Exception {
        // The value bytes of RPUSH l a b c on a real 7.0.10 server, verbatim: one node, container 2
        // (QUICKLIST_NODE_CONTAINER_PACKED), holding a listpack of three strings. Read with the two
        // container kinds swapped, the whole listpack came out as the one element of a plain node.
        byte[] dumped = HexFormat.ofDelimiter(" ").parseHex(
                "12 01 02 10 10 00 00 00 03 00 81 61 02 81 62 02 81 63 02 ff");
        Rdb rdb = new Rdb(10);
        rdb.key("l", TYPE_LIST_QUICKLIST_2, v -> {
            for (byte b : Arrays.copyOfRange(dumped, 1, dumped.length)) // behind the type byte
                v.write(b);
        });
        RdbEvent.KeyValue value = onlyValue(parse(rdb.bytesWithCrc(), null, version -> FIVE));
        assertArrayEquals(new byte[]{TYPE_LIST, 3, 1, 'a', 1, 'b', 1, 'c'}, body(value));
        assertFooter(value, 9);
    }

    @Test
    void anExpireTimeSurvivesReEncoding() throws Exception {
        Rdb rdb = new Rdb(10);
        rdb.expire(1_700_000_000_000L);
        rdb.key("h", TYPE_HASH_LISTPACK, v -> v.string(listpack("f", "v")));
        RdbEvent.KeyValue value = onlyValue(parse(rdb.bytesWithCrc(), null, version -> FIVE));
        assertEquals(1_700_000_000_000L, value.absoluteExpireMillis());
        assertEquals(0, value.database());
        assertArrayEquals("h".getBytes(StandardCharsets.US_ASCII), value.key());
    }

    @Test
    void valuesTheTargetCannotLoadAreReEncoded() throws Exception {
        Rdb rdb = new Rdb(10);
        rdb.key("h", TYPE_HASH_LISTPACK, v -> v.string(listpack("f1", "v1", "f2", "v2")));
        rdb.key("z", TYPE_ZSET_LISTPACK, v -> v.string(listpack("a", "1.5", "b", "inf")));
        rdb.key("l", TYPE_LIST_QUICKLIST_2, v -> {
            v.length(2);
            v.length(2);
            v.string(listpack("a", "b"));
            v.length(1);
            v.string("c");
        });
        List<RdbEvent> legacy = parse(rdb.bytes(), null, null);
        List<RdbEvent> events = parse(rdb.bytesWithCrc(), null, version -> FIVE);
        assertEquals(legacy.size(), events.size());
        int[] expectedTypes = {TYPE_HASH, TYPE_ZSET_2, TYPE_LIST};
        int index = 0;
        for (int i = 0; i < events.size(); i++) {
            if (!(events.get(i) instanceof RdbEvent.KeyValue value))
                continue;
            assertEquals(expectedTypes[index], value.dumpPayload()[0] & 0xff, "event " + i);
            var source = (RdbEvent.KeyValue) legacy.get(i);
            assertArrayEquals(RdbLegacyEncoder.convert(source.key(), body(source), FIVE), body(value),
                    "event " + i);
            assertFooter(value, 9);
            index++;
        }
        assertEquals(3, index);
    }

    @Test
    void aSetListpackOfARdb11SourceIsReEncodedForAnRdb9Target() throws Exception {
        Rdb rdb = new Rdb(11);
        rdb.key("s", TYPE_SET_LISTPACK, v -> v.string(listpack("m1", "m2")));
        RdbEvent.KeyValue value = onlyValue(parse(rdb.bytesWithCrc(), null, version -> FIVE));
        assertArrayEquals(new byte[]{TYPE_SET, 2, 2, 'm', '1', 2, 'm', '2'}, body(value));
        assertFooter(value, 9);
    }

    @Test
    void aStreamOnAnOlderTargetFailsNamingTheKey() throws Exception {
        Rdb rdb = new Rdb(10);
        stream(rdb, "events");
        UnsupportedTargetEncodingException error = assertThrows(UnsupportedTargetEncodingException.class,
                () -> parse(rdb.bytesWithCrc(), null, version -> FIVE));
        assertEquals("cannot deliver RDB type 19 (stream) to target Redis 5.0 (RDB version 9): "
                + "the worker cannot re-encode it; key=events", error.getMessage());
    }

    @Test
    void aFunctionLibraryOnATargetBelowSevenFailsNamingTheVersion() throws Exception {
        Rdb rdb = new Rdb(10);
        rdb.key("k", TYPE_STRING, v -> v.string("v1"));
        rdb.write(OPCODE_FUNCTION2);
        rdb.string("#!lua name=mylib\n");
        UnsupportedTargetEncodingException error = assertThrows(UnsupportedTargetEncodingException.class,
                () -> parse(rdb.bytesWithCrc(), null, version -> FIVE));
        assertEquals("the source carries a Redis Function library, which target Redis 5.0 (RDB version 9) "
                + "does not support: Functions need Redis 7.0", error.getMessage());
        // the key ahead of it was handed on already
        List<RdbEvent> events = new ArrayList<>();
        assertThrows(UnsupportedTargetEncodingException.class, () -> new RdbStreamParser(
                new ByteArrayInputStream(rdb.bytesWithCrc())).parse(events::add, null, version -> FIVE));
        assertEquals(2, events.size(), "SelectDb and the string key");
    }

    @Test
    void aFunctionLibraryOnASevenTargetIsDelivered() throws Exception {
        Rdb rdb = new Rdb(10);
        rdb.write(OPCODE_FUNCTION2);
        rdb.string("#!lua name=mylib\n");
        List<RdbEvent> events = parse(rdb.bytesWithCrc(), null, version -> SEVEN);
        var library = (RdbEvent.FunctionLibrary) events.get(1);
        assertEquals("#!lua name=mylib\n", new String(library.payload(), StandardCharsets.US_ASCII));
    }

    @Test
    void aTargetThatCannotBeReadFailsTheParseBeforeAnythingIsHandedOn() throws Exception {
        Rdb rdb = new Rdb(10);
        rdb.key("k", TYPE_STRING, v -> v.string("v1"));
        IOException probe = new IOException("cannot read INFO from 10.0.0.1:6379: connection refused");
        List<RdbEvent> events = new ArrayList<>();
        IOException error = assertThrows(IOException.class,
                () -> new RdbStreamParser(new ByteArrayInputStream(rdb.bytesWithCrc())).parse(events::add, null,
                        version -> {
                            throw probe;
                        }));
        assertSame(probe, error);
        assertTrue(events.isEmpty());
    }

    @Test
    void splitModeRestoresSmallValuesReEncodedAndStreamsBigOnesAsElements() throws Exception {
        Rdb rdb = new Rdb(10);
        rdb.key("small", TYPE_HASH_LISTPACK, v -> v.string(listpack("f1", "v1", "f2", "v2")));
        rdb.key("big", TYPE_HASH_LISTPACK, v -> v.string(bigListpack(10)));
        List<RdbEvent> events = parse(rdb.bytesWithCrc(), new SplitOptions(150, 4096, false), version -> FIVE);
        // under the threshold: one RESTORE payload, in the target's encoding
        RdbEvent.KeyValue small = (RdbEvent.KeyValue) events.get(1);
        assertEquals(TYPE_HASH, small.dumpPayload()[0] & 0xff);
        assertArrayEquals(new byte[]{TYPE_HASH, 2, 2, 'f', '1', 2, 'v', '1', 2, 'f', '2', 2, 'v', '2'},
                body(small));
        assertFooter(small, 9);
        // over the threshold: element commands built from the source encoding, no payload at all
        var begin = (RdbEvent.BigKeyValueBegin) events.get(2);
        assertEquals(TYPE_HASH_LISTPACK, begin.rdbType());
        assertEquals(10, begin.estimatedElements());
        assertEquals(10, events.stream().filter(e -> e instanceof RdbEvent.KeyElement).count());
        assertEquals(10, ((RdbEvent.BigKeyValueEnd) events.get(13)).elementCount());
        assertEquals(RdbEvent.End.INSTANCE, events.get(14));
    }

    @Test
    void splitModeStreamsABigQuicklist2AsElementsNotAsARestorePayload() throws Exception {
        Rdb rdb = new Rdb(10);
        rdb.key("big", TYPE_LIST_QUICKLIST_2, v -> {
            v.length(4);
            for (int i = 0; i < 4; i++) {
                v.length(2);
                v.string(listpack("a" + i + " ".repeat(98)));
            }
        });
        List<RdbEvent> events = parse(rdb.bytesWithCrc(), new SplitOptions(150, 4096, false), version -> FIVE);
        var begin = (RdbEvent.BigKeyValueBegin) events.get(1);
        assertEquals(TYPE_LIST_QUICKLIST_2, begin.rdbType());
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 4; i++)
            expected.add("a" + i + " ".repeat(98));
        assertEquals(expected, elements(events));
        assertEquals(4, ((RdbEvent.BigKeyValueEnd) events.get(6)).elementCount());
        assertTrue(events.stream().noneMatch(e -> e instanceof RdbEvent.KeyValue));
    }

    @Test
    void aWireFormFallbackOfTheSplitPathIsReEncodedOrRefusedWithTheKey() throws Exception {
        // an LZF listpack blob that cannot be inflated: small enough to be handed on as it is
        Rdb rdb = new Rdb(10);
        rdb.key("broken", TYPE_HASH_LISTPACK, v -> brokenLzf(v));
        assertEquals("cannot re-encode RDB type 16 (hash (listpack)) for target Redis 5.0: "
                + "invalid LZF back reference; key=broken",
                assertThrows(RespProtocolException.class,
                        () -> parse(rdb.bytesWithCrc(), new SplitOptions(1024, 4096, false), version -> FIVE))
                        .getMessage());
    }

    @Test
    void aCorruptSourceValueFailsNamingTheKeyTypeAndOffset() throws Exception {
        // the source RDB itself is broken: a read failure, also without any target in play
        Rdb rdb = new Rdb(10);
        rdb.key("k", TYPE_STRING, v -> v.string("first"));
        rdb.key("broken", TYPE_HASH_LISTPACK, v -> brokenLzf(v));
        RespProtocolException error = assertThrows(RespProtocolException.class,
                () -> parse(rdb.bytesWithCrc(), null, version -> SEVEN));
        assertEquals("while reading RDB type 16 (hash (listpack)) at RDB offset 28: "
                + "invalid LZF back reference; key=broken", error.getMessage());
        assertEquals("invalid LZF back reference", error.getCause().getMessage());
        Rdb nine = new Rdb(9);
        nine.key("broken", 14, v -> { // a quicklist of the 4.x/5.x kind with one broken node
            v.length(1);
            brokenLzf(v);
        });
        assertEquals("while reading RDB type 14 (list (quicklist)) at RDB offset 19: "
                + "invalid LZF back reference; key=broken",
                assertThrows(RespProtocolException.class, () -> parse(nine.bytes(), null, null)).getMessage());
    }

    // ---------------------------------------------------------------------------------------------

    private static List<RdbEvent> parse(byte[] rdb, SplitOptions options, RdbStreamParser.TargetLookup lookup)
            throws IOException {
        List<RdbEvent> events = new ArrayList<>();
        new RdbStreamParser(new ByteArrayInputStream(rdb)).parse(events::add, options, lookup);
        return events;
    }

    private static RdbEvent.KeyValue onlyValue(List<RdbEvent> events) {
        List<RdbEvent.KeyValue> values = new ArrayList<>();
        for (RdbEvent event : events)
            if (event instanceof RdbEvent.KeyValue value)
                values.add(value);
        assertEquals(1, values.size());
        return values.get(0);
    }

    /** {@code [type][body]} as the source wrote it: the payload without its footer and CRC. */
    private static byte[] body(RdbEvent.KeyValue value) {
        return Arrays.copyOf(value.dumpPayload(), value.dumpPayload().length - 10);
    }

    private static void assertFooter(RdbEvent.KeyValue value, int rdbVersion) {
        byte[] payload = value.dumpPayload();
        int at = payload.length - 10;
        assertEquals(rdbVersion, (payload[at] & 0xff) | (payload[at + 1] & 0xff) << 8, "footer RDB version");
        long crc = RedisCrc64.calculate(Arrays.copyOf(payload, payload.length - 8));
        for (int i = 0; i < 8; i++)
            assertEquals((crc >>> (8 * i)) & 0xff, payload[payload.length - 8 + i] & 0xff, "crc byte " + i);
    }

    private static void assertSameEvents(List<RdbEvent> expected, List<RdbEvent> actual) {
        assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            assertEquals(expected.get(i).getClass(), actual.get(i).getClass(), "event " + i);
            if (expected.get(i) instanceof RdbEvent.KeyValue before) {
                var after = (RdbEvent.KeyValue) actual.get(i);
                assertEquals(before.database(), after.database());
                assertArrayEquals(before.key(), after.key(), "event " + i);
                assertEquals(before.absoluteExpireMillis(), after.absoluteExpireMillis());
                assertArrayEquals(before.dumpPayload(), after.dumpPayload(), "event " + i);
            } else {
                assertEquals(expected.get(i), actual.get(i), "event " + i);
            }
        }
    }

    private static List<String> elements(List<RdbEvent> events) {
        List<String> out = new ArrayList<>();
        for (RdbEvent event : events)
            if (event instanceof RdbEvent.KeyElement element)
                out.add(new String(element.member(), StandardCharsets.ISO_8859_1));
        return out;
    }

    /** The value types every certified Redis loads, in the encodings a 5.0 writes. */
    private static void everyOldType(Rdb rdb) {
        rdb.key("s", TYPE_STRING, v -> v.string("v"));
        rdb.key("l", TYPE_LIST, v -> {
            v.length(2);
            v.string("a");
            v.string("b");
        });
        rdb.key("S", TYPE_SET, v -> {
            v.length(1);
            v.string("a");
        });
        rdb.key("z", TYPE_ZSET_2, v -> {
            v.length(1);
            v.string("a");
            v.writeDoubleLe(Double.doubleToLongBits(1.5));
        });
        rdb.key("h", TYPE_HASH, v -> {
            v.length(1);
            v.string("f");
            v.string("v");
        });
        rdb.key("hz", TYPE_HASH_ZIPLIST, v -> v.string(ziplist("f", "v")));
    }

    /** The value types that arrived with RDB 10 and 11, as a 7.x source writes them. */
    private static void everyNewType(Rdb rdb) {
        rdb.key("h", TYPE_HASH_LISTPACK, v -> v.string(listpack("f", "1")));
        rdb.key("z", TYPE_ZSET_LISTPACK, v -> v.string(listpack("a", "1.5")));
        rdb.key("l", TYPE_LIST_QUICKLIST_2, v -> {
            v.length(1);
            v.length(2);
            v.string(listpack("a", "b"));
        });
        stream(rdb, "events");
    }

    /** A listpack of {@code pairs} field/value pairs with values long enough to cross a threshold. */
    private static byte[] bigListpack(int pairs) {
        String[] entries = new String[2 * pairs];
        for (int i = 0; i < pairs; i++) {
            entries[2 * i] = "field-" + i;
            entries[2 * i + 1] = "v".repeat(100);
        }
        return listpack(entries);
    }

    /** An LZF-compressed string whose data is not LZF: a back reference into nothing. */
    private static void brokenLzf(Rdb v) {
        v.write(0xc0 | 3);
        v.length(3);
        v.length(20);
        v.write(0xff);
        v.write(0);
        v.write(0);
    }

    /** A stream v2 value with no listpack node, no entry and no group. */
    private static void stream(Rdb rdb, String key) {
        rdb.key(key, TYPE_STREAM_LISTPACKS_2, v -> {
            v.length(0);
            for (int i = 0; i < 9; i++)
                v.length(0);
        });
    }
}
