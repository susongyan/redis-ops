package io.github.susongyan.redisops.worker.protocol;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

import io.github.susongyan.redisops.worker.protocol.RdbTestInput.Rdb;

/** What the service's failure records read out of a DUMP payload (ADR-041 §2). */
class RdbTypesTest {
    private static final int TYPE_STRING = 0, TYPE_LIST_QUICKLIST_2 = 18;

    @Test
    void typeAndFooterVersionComeFromAPayloadsEnds() {
        byte[] payload = new byte[24];
        payload[0] = TYPE_LIST_QUICKLIST_2;
        payload[14] = 10; // two little-endian bytes in front of the eight-byte checksum
        payload[15] = 0;
        assertEquals(TYPE_LIST_QUICKLIST_2, RdbTypes.typeOf(payload));
        assertEquals(10, RdbTypes.footerVersion(payload));
        assertEquals("list (quicklist2)", RdbTypes.typeName(RdbTypes.typeOf(payload)));
    }

    @Test
    void aPayloadWithoutTrailerOrTypeReadsAsUnknown() {
        assertEquals(-1, RdbTypes.footerVersion(new byte[9]));
        assertEquals(-1, RdbTypes.footerVersion(null));
        assertEquals(-1, RdbTypes.typeOf(new byte[0]));
        assertEquals(-1, RdbTypes.typeOf(null));
        assertEquals("unknown", RdbTypes.typeName(26));
    }

    @Test
    void theFooterVersionIsTheOneTheParserWritesForTheTarget() throws IOException {
        Rdb rdb = new Rdb(10);
        rdb.key("k", TYPE_STRING, v -> v.string("v1"));
        assertEquals(10, footer(parse(rdb.bytesWithCrc(), null)));
        assertEquals(9, footer(parse(rdb.bytesWithCrc(), RdbTarget.of("5.0.7"))));
    }

    @Test
    void theKeyLabelPutsAnEscapedKeyLastAndLabelsNoKeyWithNothing() {
        assertEquals("; key=orders:42", RdbTypes.keyLabel("orders:42".getBytes(StandardCharsets.UTF_8)));
        assertEquals("; key=a\\r\\nb", RdbTypes.keyLabel("a\r\nb".getBytes(StandardCharsets.UTF_8)));
        assertEquals("", RdbTypes.keyLabel(null));
        assertEquals("; key=", RdbTypes.keyLabel(new byte[0]));
    }

    private static int footer(List<RdbEvent> events) {
        RdbEvent.KeyValue value = (RdbEvent.KeyValue) events.stream()
                .filter(RdbEvent.KeyValue.class::isInstance).findFirst().orElseThrow();
        return RdbTypes.footerVersion(value.dumpPayload());
    }

    private static List<RdbEvent> parse(byte[] rdb, RdbTarget target) throws IOException {
        List<RdbEvent> events = new java.util.ArrayList<>();
        new RdbStreamParser(new ByteArrayInputStream(rdb)).parse(events::add, null, version -> target);
        return events;
    }
}
