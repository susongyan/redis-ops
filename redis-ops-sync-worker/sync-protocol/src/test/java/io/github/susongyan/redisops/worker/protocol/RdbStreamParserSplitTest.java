package io.github.susongyan.redisops.worker.protocol;

import org.junit.jupiter.api.Test;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import io.github.susongyan.redisops.worker.protocol.RdbTestInput.Rdb;
import static org.junit.jupiter.api.Assertions.*;
import static io.github.susongyan.redisops.worker.protocol.RdbTestInput.listpack;
import static io.github.susongyan.redisops.worker.protocol.RdbTestInput.ziplist;
import static io.github.susongyan.redisops.worker.protocol.RdbTestInput.zipmap;

/** Route coverage for {@code RdbStreamParser.parse(consumer, SplitOptions)}. */
class RdbStreamParserSplitTest {
    private static final int TYPE_STRING = 0, TYPE_LIST = 1, TYPE_SET = 2, TYPE_ZSET = 3, TYPE_HASH = 4,
            TYPE_ZSET_2 = 5, TYPE_MODULE_2 = 7, TYPE_HASH_ZIPMAP = 9, TYPE_LIST_ZIPLIST = 10,
            TYPE_SET_INTSET = 11, TYPE_ZSET_ZIPLIST = 12, TYPE_HASH_ZIPLIST = 13, TYPE_LIST_QUICKLIST = 14,
            TYPE_HASH_LISTPACK = 16, TYPE_ZSET_LISTPACK = 17, TYPE_LIST_QUICKLIST_2 = 18,
            TYPE_SET_LISTPACK = 20;

    @Test
    void smallKeysStayOnRestorePathIdenticalToLegacy() throws Exception {
        Rdb rdb = new Rdb();
        rdb.key("k1", TYPE_STRING, s -> rdb.string("v1"));
        rdb.key("k2", TYPE_LIST, s -> {
            rdb.length(2);
            rdb.string("a");
            rdb.string("b");
        });
        rdb.key("k3", TYPE_HASH_ZIPLIST, s -> rdb.string(ziplist("f1", "v1")));
        List<RdbEvent> legacy = new ArrayList<>();
        new RdbStreamParser(new ByteArrayInputStream(rdb.bytes())).parse(legacy::add);
        List<RdbEvent> split = new ArrayList<>();
        new RdbStreamParser(new ByteArrayInputStream(rdb.bytes()))
                .parse(split::add, new SplitOptions(1024, 4096, false));
        assertEquals(legacy.size(), split.size());
        assertInstanceOf(RdbEvent.SelectDb.class, split.get(0));
        for (int i = 1; i < legacy.size() - 1; i++) { // index 0 is SelectDb, last is End
            assertInstanceOf(RdbEvent.KeyValue.class, split.get(i), "event " + i);
            var a = (RdbEvent.KeyValue) legacy.get(i);
            var b = (RdbEvent.KeyValue) split.get(i);
            assertArrayEquals(a.key(), b.key(), "event " + i);
            assertArrayEquals(a.dumpPayload(), b.dumpPayload(), "event " + i);
        }
    }

    @Test
    void oversizeListStreamsElementsWithPrefixReparse() throws Exception {
        // 4 members of 100 bytes; threshold 150 crosses after the second element
        Rdb rdb = bigList("big-list", 4, 100);
        List<RdbEvent> events = parse(rdb, new SplitOptions(150, 4096, false));
        var begin = (RdbEvent.BigKeyValueBegin) events.get(1);
        assertEquals(TYPE_LIST, begin.rdbType());
        assertEquals(4, begin.estimatedElements());
        List<String> members = elements(events);
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 4; i++)
            expected.add("a" + i + " ".repeat(98));
        assertEquals(expected, members);
        var end = (RdbEvent.BigKeyValueEnd) last(events, RdbEvent.BigKeyValueEnd.class);
        assertEquals(4, end.elementCount());
        // count byte + 4 x (2-byte 14-bit length + 100-byte payload); 100 >= 64 needs the wide form
        assertEquals(1 + 4 * 102, end.payloadBytes());
    }

    @Test
    void hashAndSetSplitByPairsAndSingles() throws Exception {
        Rdb rdb = new Rdb();
        rdb.key("big-hash", TYPE_HASH, s -> {
            rdb.length(3);
            for (int i = 0; i < 3; i++) {
                rdb.string("field-" + i);
                rdb.string("v".repeat(100));
            }
        });
        rdb.key("big-set", TYPE_SET, s -> {
            rdb.length(3);
            for (int i = 0; i < 3; i++)
                rdb.string("s".repeat(100) + i);
        });
        List<RdbEvent> events = parse(rdb, new SplitOptions(150, 8192, false));
        var hashBegin = (RdbEvent.BigKeyValueBegin) events.get(1);
        assertEquals(TYPE_HASH, hashBegin.rdbType());
        var f0 = element(events, 2);
        assertEquals("field-0", new String(f0.member()));
        assertEquals("v", new String(f0.value()).substring(0, 1));
        assertNull(f0.score());
        var setBegin = (RdbEvent.BigKeyValueBegin) events.get(6);
        assertEquals(TYPE_SET, setBegin.rdbType());
        var member = element(events, 7);
        assertEquals("s", new String(member.member()).substring(0, 1));
        assertNull(member.value());
    }

    @Test
    void zsetStreamsLegacyAndBinaryScores() throws Exception {
        Rdb rdb = new Rdb();
        rdb.key("z-legacy", TYPE_ZSET, s -> {
            rdb.length(3);
            rdb.string(member("m1"));
            rdb.string("1.5");
            rdb.string(member("m2"));
            rdb.write(253); // -inf
            rdb.string(member("m3"));
            rdb.write(254); // +inf
        });
        rdb.key("z-binary", TYPE_ZSET_2, s -> {
            rdb.length(3);
            rdb.string(member("m1"));
            rdb.writeDoubleLe(Double.doubleToLongBits(2.5));
            rdb.string(member("m2"));
            rdb.writeDoubleLe(Double.doubleToLongBits(Double.POSITIVE_INFINITY));
            rdb.string(member("m3"));
            rdb.writeDoubleLe(Double.doubleToLongBits(-0.5));
        });
        List<RdbEvent> events = parse(rdb, new SplitOptions(40, 8192, false));
        assertEquals("1.5", new String(element(events, 2).score()));
        assertEquals("-inf", new String(element(events, 3).score()));
        assertEquals("+inf", new String(element(events, 4).score()));
        assertEquals("2.5", new String(element(events, 7).score()));
        assertEquals("+inf", new String(element(events, 8).score()));
        assertEquals("-0.5", new String(element(events, 9).score()));
    }

    /** 20-byte member so a (member, score) pair crosses the small test thresholds. */
    private static String member(String label) {
        return label + " ".repeat(20 - label.length());
    }

    @Test
    void prefixReparseHandlesEncodedElements() throws Exception {
        // int-encoded member and an LZF-compressed member inside the recorded prefix
        Rdb rdb = new Rdb();
        rdb.key("enc", TYPE_SET, s -> {
            rdb.length(3);
            rdb.writeIntEncodedMember((byte) 100); // 0xC0|0 + one byte, in int8 range
            rdb.writeLzfMember("l".repeat(20));
            rdb.string("p".repeat(50));
        });
        List<RdbEvent> events = parse(rdb, new SplitOptions(60, 4096, false));
        List<String> members = elements(events);
        assertEquals(List.of("100", "l".repeat(20), "p".repeat(50)), members);
    }

    @Test
    void aQuicklist2AsARealSevenZeroDumpsItStreamsItsElements() throws Exception {
        // The value bytes of RPUSH l a b c on a real 7.0.10 server, verbatim: one node, container 2
        // (QUICKLIST_NODE_CONTAINER_PACKED), holding a listpack of three strings. Read with the two
        // container kinds swapped, the whole listpack came out as the one element of a plain node.
        byte[] dumped = HexFormat.ofDelimiter(" ").parseHex(
                "12 01 02 10 10 00 00 00 03 00 81 61 02 81 62 02 81 63 02 ff");
        Rdb rdb = new Rdb();
        rdb.key("l", TYPE_LIST_QUICKLIST_2, s -> {
            for (byte b : Arrays.copyOfRange(dumped, 1, dumped.length)) // behind the type byte
                s.write(b);
        });
        assertEquals(List.of("a", "b", "c"), elements(parse(rdb, new SplitOptions(1, 4096, false))));
    }

    @Test
    void quicklistSplitsAcrossZiplistAndListpackNodes() throws Exception {
        Rdb rdb = new Rdb();
        rdb.key("ql1", TYPE_LIST_QUICKLIST, s -> {
            rdb.length(2);
            rdb.string(ziplist("n1a", "n1b"));
            rdb.string(ziplist("n2a"));
        });
        rdb.key("ql2", TYPE_LIST_QUICKLIST_2, s -> {
            rdb.length(2);
            rdb.length(2); // packed listpack node
            rdb.string(listpack("p1", "p2"));
            rdb.length(1); // plain node holding one element
            rdb.string("plain-element");
        });
        List<RdbEvent> events = parse(rdb, new SplitOptions(20, 4096, false));
        List<String> first = elementsUntil(events, 1, "ql2");
        assertEquals(List.of("n1a", "n1b", "n2a"), first);
        int secondBegin = -1;
        for (int i = 1; i < events.size(); i++)
            if (events.get(i) instanceof RdbEvent.BigKeyValueBegin b && new String(b.key()).equals("ql2"))
                secondBegin = i;
        List<String> second = elementsUntil(events, secondBegin, null);
        assertEquals(List.of("p1", "p2", "plain-element"), second);
    }

    @Test
    void compactBlobOverThresholdDecodesAndFallsBackOnCorruption() throws Exception {
        Rdb rdb = new Rdb();
        rdb.key("lp-set", TYPE_SET_LISTPACK, s -> rdb.string(listpack("m1", "m2")));
        List<RdbEvent> events = parse(rdb, new SplitOptions(4, 4096, false));
        assertEquals(List.of("m1", "m2"), elements(events));

        Rdb corrupt = new Rdb();
        corrupt.key("bad", TYPE_SET_LISTPACK, s -> corrupt.string(new byte[]{7, 0, 0, 0, 9, 9, (byte) 0x84}));
        List<RdbEvent> fallback = parse(corrupt, new SplitOptions(4, 4096, false));
        var kv = (RdbEvent.KeyValue) fallback.get(1);
        assertEquals(1, count(fallback, RdbEvent.KeyValue.class));
        assertArrayEquals("bad".getBytes(StandardCharsets.US_ASCII), kv.key());
    }

    @Test
    void compactHashesAndZsetsSplitByPairsLikeTheirPlainForms() throws Exception {
        // design §5.2: whatever encoding the source saved, a hash goes out as (field, value) and a
        // zset as (member, score) — the writer's HSET and ZADD need the pair in one element
        String pad = "v".repeat(60);
        Rdb rdb = new Rdb();
        rdb.key("h-zipmap", TYPE_HASH_ZIPMAP, s -> rdb.string(zipmap("f1", pad, "f2", pad)));
        rdb.key("h-ziplist", TYPE_HASH_ZIPLIST, s -> rdb.string(ziplist("f1", pad, "f2", pad)));
        rdb.key("h-listpack", TYPE_HASH_LISTPACK, s -> rdb.string(listpack("f1", pad, "f2", pad)));
        rdb.key("z-ziplist", TYPE_ZSET_ZIPLIST, s -> rdb.string(ziplist("m1", "1.5", "m2", "-inf")));
        rdb.key("z-listpack", TYPE_ZSET_LISTPACK, s -> rdb.string(listpack("m1", "1.5", "m2", "-inf")));
        List<RdbEvent> events = parse(rdb, new SplitOptions(16, 4096, false));
        assertEquals(0, count(events, RdbEvent.KeyValue.class), "every value crossed the threshold");
        assertEquals(22, events.size(), "SelectDb, 5 x (begin, 2 pairs, end), End");
        int i = 1;
        for (int type : new int[]{TYPE_HASH_ZIPMAP, TYPE_HASH_ZIPLIST, TYPE_HASH_LISTPACK}) {
            var begin = (RdbEvent.BigKeyValueBegin) events.get(i);
            assertEquals(type, begin.rdbType());
            assertEquals(2, begin.estimatedElements(), "pairs, not list entries: event " + i);
            var first = element(events, i + 1);
            assertEquals("f1", new String(first.member()));
            assertEquals(pad, new String(first.value()));
            assertNull(first.score());
            var second = element(events, i + 2);
            assertEquals("f2", new String(second.member()));
            assertEquals(pad, new String(second.value()));
            assertEquals(2, ((RdbEvent.BigKeyValueEnd) events.get(i + 3)).elementCount());
            i += 4;
        }
        for (int type : new int[]{TYPE_ZSET_ZIPLIST, TYPE_ZSET_LISTPACK}) {
            var begin = (RdbEvent.BigKeyValueBegin) events.get(i);
            assertEquals(type, begin.rdbType());
            assertEquals(2, begin.estimatedElements(), "members, not list entries: event " + i);
            var first = element(events, i + 1);
            assertEquals("m1", new String(first.member()));
            assertNull(first.value());
            assertEquals("1.5", new String(first.score()));
            var second = element(events, i + 2);
            assertEquals("m2", new String(second.member()));
            assertEquals("-inf", new String(second.score()));
            assertEquals(2, ((RdbEvent.BigKeyValueEnd) events.get(i + 3)).elementCount());
            i += 4;
        }
        assertEquals(RdbEvent.End.INSTANCE, events.get(i));
    }

    @Test
    void oversizeValuesAreSkippedAndParsingContinues() throws Exception {
        Rdb rdb = new Rdb();
        rdb.key("huge-string", TYPE_STRING, s -> rdb.string("x".repeat(300)));
        rdb.key("huge-list", TYPE_LIST, s -> {
            rdb.length(3);
            for (int i = 0; i < 3; i++)
                rdb.string("y".repeat(100));
        });
        rdb.key("next-key", TYPE_STRING, s -> rdb.string("ok"));
        List<RdbEvent> events = parse(rdb, new SplitOptions(150, 200, false));
        var skippedString = (RdbEvent.SkippedKey) events.get(1);
        assertEquals(RdbEvent.SkipReason.OVER_HARD_CAP, skippedString.reason());
        assertEquals(302, skippedString.payloadBytes()); // 2-byte length header + 300 bytes
        // list of ~304 bytes trips the 200-byte hard cap during recording (before the
        // 150-byte threshold split would engage) and is skipped without a Begin event
        var skippedList = (RdbEvent.SkippedKey) events.get(2);
        assertEquals(RdbEvent.SkipReason.OVER_HARD_CAP, skippedList.reason());
        assertEquals(0, skippedString.estimatedElements()); // string blob: count unknowable
        assertEquals(3, skippedList.estimatedElements()); // declared list length survives the skip
        var next = (RdbEvent.KeyValue) events.get(3);
        assertArrayEquals("next-key".getBytes(StandardCharsets.US_ASCII), next.key());
    }

    @Test
    void hardCapMidStreamAbortsOpenSplit() throws Exception {
        // threshold 150 crosses after element 2; the stream cap 300 trips while streaming element 3
        Rdb rdb = bigList("mid-abort", 4, 100);
        List<RdbEvent> events = parse(rdb, new SplitOptions(150, 300, false, 300));
        var begin = (RdbEvent.BigKeyValueBegin) events.get(1);
        assertEquals("mid-abort", new String(begin.key()));
        assertEquals(2, count(events, RdbEvent.KeyElement.class)); // elements 1-2 emitted before the abort
        var skipped = (RdbEvent.SkippedKey) last(events, RdbEvent.SkippedKey.class);
        assertEquals(RdbEvent.SkipReason.OVER_HARD_CAP, skipped.reason());
        assertEquals(4, skipped.estimatedElements()); // mid-stream abort still reports the declared count
        // the whole value was still consumed: 1 count byte + 4 x (2-byte length + 100 bytes)
        assertEquals(1 + 4 * 102, skipped.payloadBytes());
        assertEquals(RdbEvent.End.INSTANCE, events.get(events.size() - 1));
    }

    @Test
    void oversizeTotalListSplitsFullyWhenStreamUnbounded() throws Exception {
        // total wire size (~409 bytes) exceeds the 300-byte hard cap; with no stream cap the
        // whole list still splits — the hard cap governs whole-value paths, not streaming
        Rdb rdb = bigList("oversize-total", 4, 100);
        List<RdbEvent> events = parse(rdb, new SplitOptions(150, 300, false));
        assertEquals(1, count(events, RdbEvent.BigKeyValueBegin.class));
        assertEquals(4, count(events, RdbEvent.KeyElement.class));
        assertEquals(0, count(events, RdbEvent.SkippedKey.class));
        var end = (RdbEvent.BigKeyValueEnd) last(events, RdbEvent.BigKeyValueEnd.class);
        assertEquals("oversize-total", new String(end.key()));
        assertEquals(4, end.elementCount());
        assertEquals(1 + 4 * 102, end.payloadBytes());
    }

    @Test
    void oversizeTotalQuicklistSplitsFullyWhenStreamUnbounded() throws Exception {
        Rdb rdb = new Rdb();
        rdb.key("big-ql", TYPE_LIST_QUICKLIST, s -> {
            rdb.length(3);
            rdb.string(ziplist("a".repeat(40)));
            rdb.string(ziplist("b".repeat(40)));
            rdb.string(ziplist("c".repeat(40)));
        });
        List<RdbEvent> events = parse(rdb, new SplitOptions(20, 60, false));
        assertEquals(3, count(events, RdbEvent.KeyElement.class));
        assertEquals(0, count(events, RdbEvent.SkippedKey.class));
        var end = (RdbEvent.BigKeyValueEnd) last(events, RdbEvent.BigKeyValueEnd.class);
        assertEquals("big-ql", new String(end.key()));
        assertEquals(3, end.elementCount());
    }

    @Test
    void quicklistSkipSumsDeclaredElementsFromNodeHeaders() throws Exception {
        Rdb rdb = new Rdb();
        rdb.key("big-ql", TYPE_LIST_QUICKLIST, s -> {
            rdb.length(3);
            rdb.string(ziplist("a".repeat(40)));
            rdb.string(ziplist("b".repeat(40)));
            rdb.string(ziplist("c".repeat(40)));
        });
        List<RdbEvent> events = parse(rdb, new SplitOptions(20, 60, false, 60));
        var skipped = (RdbEvent.SkippedKey) last(events, RdbEvent.SkippedKey.class);
        assertEquals(RdbEvent.SkipReason.OVER_HARD_CAP, skipped.reason());
        // no whole-list total exists in the wire; the count is the sum of node headers
        assertEquals(3, skipped.estimatedElements());
    }

    @Test
    void quicklistV2SkipCountsPlainNodeAsOneElement() throws Exception {
        Rdb rdb = new Rdb();
        rdb.key("big-ql2", TYPE_LIST_QUICKLIST_2, s -> {
            rdb.length(3);
            rdb.length(2);
            rdb.string(listpack("x".repeat(40), "y".repeat(40)));
            rdb.length(1); // plain node: one element whatever its bytes
            rdb.string("plain-element");
            rdb.length(2);
            rdb.string(listpack("z".repeat(40)));
        });
        List<RdbEvent> events = parse(rdb, new SplitOptions(20, 90, false, 90));
        var skipped = (RdbEvent.SkippedKey) last(events, RdbEvent.SkippedKey.class);
        assertEquals(RdbEvent.SkipReason.OVER_HARD_CAP, skipped.reason());
        assertEquals(4, skipped.estimatedElements()); // 2 (listpack) + 1 (plain) + 1 (listpack)
    }

    @Test
    void quicklistSkipCountsLzfCompressedNodesExactly() throws Exception {
        Rdb rdb = new Rdb();
        rdb.key("lzf-ql", TYPE_LIST_QUICKLIST_2, s -> {
            rdb.length(3);
            for (int i = 0; i < 3; i++) {
                rdb.length(2); // packed container
                rdb.writeLzfBlob(listpack("x".repeat(40), "y".repeat(40)));
            }
        });
        rdb.key("after", TYPE_STRING, s -> rdb.string("tail"));
        // real trailer CRC: proves the discard consumed every LZF node byte and fed the running crc
        List<RdbEvent> events = parseCrc(rdb, new SplitOptions(5, 5, false, 5));
        var skipped = (RdbEvent.SkippedKey) last(events, RdbEvent.SkippedKey.class);
        assertEquals(RdbEvent.SkipReason.OVER_HARD_CAP, skipped.reason());
        assertEquals(6, skipped.estimatedElements()); // header sum: 3 nodes x 2 listpack entries
        var after = (RdbEvent.KeyValue) events.get(events.size() - 2);
        assertEquals("after", new String(after.key(), StandardCharsets.US_ASCII));
        assertEquals(RdbEvent.End.INSTANCE, events.get(events.size() - 1));
    }

    @Test
    void quicklistMidStreamSkipConsumesLzfNodesAfterTheAbort() throws Exception {
        Rdb rdb = new Rdb();
        rdb.key("mid-ql", TYPE_LIST_QUICKLIST_2, s -> {
            rdb.length(4);
            for (int i = 0; i < 3; i++) { // nodes 1-3: raw listpacks of two entries each
                rdb.length(2);
                rdb.string(listpack("x".repeat(40), "y".repeat(40)));
            }
            rdb.length(2);
            rdb.writeLzfBlob(listpack("z".repeat(40))); // node 4: discarded after the cap trip
        });
        rdb.key("after", TYPE_STRING, s -> rdb.string("tail"));
        List<RdbEvent> events = parseCrc(rdb, new SplitOptions(5, 200, false, 200));
        var skipped = (RdbEvent.SkippedKey) last(events, RdbEvent.SkippedKey.class);
        assertEquals(RdbEvent.SkipReason.OVER_HARD_CAP, skipped.reason());
        // 2 (node 1, prefix) + 2 (node 2, streamed) + 2 (node 3, decoded at the abort) + 1 (LZF node 4)
        assertEquals(7, skipped.estimatedElements());
        var after = (RdbEvent.KeyValue) events.get(events.size() - 2);
        assertEquals("after", new String(after.key(), StandardCharsets.US_ASCII));
        assertEquals(RdbEvent.End.INSTANCE, events.get(events.size() - 1));
    }

    @Test
    void module2IsSkippedOnlyWhenOptedIn() throws Exception {
        Rdb module2 = new Rdb();
        module2.key("mod", TYPE_MODULE_2, s -> {
            s.length(0x1234); // module id
            s.length(5); // STRING opcode
            s.string("payload");
            s.length(4); // DOUBLE opcode
            s.writeLongLe(0);
            s.length(0); // EOF opcode
        });
        List<RdbEvent> skipped = parse(module2, new SplitOptions(100, 4096, true));
        var event = (RdbEvent.SkippedKey) skipped.get(1);
        assertEquals(RdbEvent.SkipReason.UNSUPPORTED_TYPE, event.reason());
        assertEquals(0, event.estimatedElements());
        assertArrayEquals("mod".getBytes(StandardCharsets.US_ASCII), event.key());
        assertEquals(RdbEvent.End.INSTANCE, skipped.get(2));
        assertThrows(UnsupportedRdbTypeException.class,
                () -> parse(module2, new SplitOptions(100, 4096, false)));
    }

    @Test
    void expireAtFlowsIntoBeginEventAndResetsAfter() throws Exception {
        Rdb rdb = new Rdb();
        rdb.expire(1_700_000_000_000L);
        rdb.key("t", TYPE_SET, s -> {
            rdb.length(2);
            rdb.string("a".repeat(100));
            rdb.string("b".repeat(100));
        });
        rdb.key("plain", TYPE_STRING, s -> rdb.string("x"));
        List<RdbEvent> events = parse(rdb, new SplitOptions(100, 4096, false));
        var begin = (RdbEvent.BigKeyValueBegin) events.get(1);
        assertEquals(1_700_000_000_000L, begin.absoluteExpireMillis());
        var plain = (RdbEvent.KeyValue) events.get(events.size() - 2);
        assertEquals(-1, plain.absoluteExpireMillis());
    }

    // ---------------------------------------------------------------------------------------------

    private static List<RdbEvent> parse(Rdb rdb, SplitOptions options) throws Exception {
        List<RdbEvent> events = new ArrayList<>();
        new RdbStreamParser(new ByteArrayInputStream(rdb.bytes())).parse(events::add, options);
        return events;
    }

    /** Parse with a real trailer CRC so any stream misalignment (skip/discard desync) fails. */
    private static List<RdbEvent> parseCrc(Rdb rdb, SplitOptions options) throws Exception {
        List<RdbEvent> events = new ArrayList<>();
        new RdbStreamParser(new ByteArrayInputStream(rdb.bytesWithCrc())).parse(events::add, options);
        return events;
    }

    private static Rdb bigList(String key, int count, int memberBytes) {
        Rdb rdb = new Rdb();
        rdb.key(key, TYPE_LIST, s -> {
            rdb.length(count);
            for (int i = 0; i < count; i++)
                rdb.string("a" + i + " ".repeat(memberBytes - ("a" + i).length()));
        });
        return rdb;
    }

    private static List<String> elements(List<RdbEvent> events) {
        List<String> out = new ArrayList<>();
        for (RdbEvent event : events)
            if (event instanceof RdbEvent.KeyElement e)
                out.add(new String(e.member()));
        return out;
    }

    private static RdbEvent.KeyElement element(List<RdbEvent> events, int index) {
        return (RdbEvent.KeyElement) events.get(index);
    }

    private static List<String> elementsUntil(List<RdbEvent> events, int from, String stopKey) {
        List<String> out = new ArrayList<>();
        for (int i = from; i < events.size(); i++) {
            RdbEvent event = events.get(i);
            if (event instanceof RdbEvent.KeyElement e)
                out.add(new String(e.member()));
            else if (event instanceof RdbEvent.BigKeyValueBegin b
                    && stopKey != null && new String(b.key()).equals(stopKey))
                return out;
            else if (event instanceof RdbEvent.BigKeyValueEnd)
                return out;
        }
        return out;
    }

    private static <T> T last(List<RdbEvent> events, Class<T> type) {
        T found = null;
        for (RdbEvent event : events)
            if (type.isInstance(event))
                found = type.cast(event);
        assertNotNull(found);
        return found;
    }

    private static long count(List<RdbEvent> events, Class<?> type) {
        return events.stream().filter(type::isInstance).count();
    }
}
