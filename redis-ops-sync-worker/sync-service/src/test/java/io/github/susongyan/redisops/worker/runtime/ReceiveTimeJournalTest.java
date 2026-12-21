package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

/** The record format of the receive-time index's sidecar (ADR-053): whole and in order, or no index. */
class ReceiveTimeJournalTest {
    private static final long T0 = 1_700_000_000_000L;

    @Test
    void roundTripsThePairsOfTheRingInTheirOrderFromTheHead() {
        // A ring that wrapped: the oldest note is at index 1, the newest at 0.
        long[] offsets = {30, 10, 20};
        long[] times = {T0 + 2, T0, T0 + 1};
        byte[] encoded = ReceiveTimeJournal.encode(offsets, times, 1, 3);

        assertEquals(ReceiveTimeJournal.HEADER_BYTES + 3 * ReceiveTimeJournal.ENTRY_BYTES, encoded.length);
        assertEquals("RDT1", new String(encoded, 0, 4, java.nio.charset.StandardCharsets.US_ASCII));
        assertArrayEquals(new long[]{10, T0, 20, T0 + 1, 30, T0 + 2}, ReceiveTimeJournal.decode(encoded, 3));
    }

    @Test
    void anEmptyRingIsAHeaderAlone() {
        byte[] encoded = ReceiveTimeJournal.encode(new long[4], new long[4], 0, 0);
        assertEquals(ReceiveTimeJournal.HEADER_BYTES, encoded.length);
        assertArrayEquals(new long[0], ReceiveTimeJournal.decode(encoded, 4));
        assertArrayEquals(new long[0], ReceiveTimeJournal.decode(encoded, 0));
    }

    @Test
    void keepsANoteTakenBeforeAnyReadingAsItIs() {
        // Negative, and never -1: what dates it is the reading at hand, not the file.
        long sentinel = -(T0 + 2);
        byte[] encoded = ReceiveTimeJournal.encode(new long[]{5, sentinel, 6, T0 + 9});
        assertArrayEquals(new long[]{5, sentinel, 6, T0 + 9}, ReceiveTimeJournal.decode(encoded, 2));
    }

    @Test
    void anythingNotWholeAndInOrderIsNoIndex() {
        byte[] whole = ReceiveTimeJournal.encode(new long[]{1, T0, 2, T0 + 1});
        assertNull(ReceiveTimeJournal.decode(null, 2));
        assertNull(ReceiveTimeJournal.decode(new byte[0], 2));
        assertNull(ReceiveTimeJournal.decode(Arrays.copyOf(whole, 3), 2), "short of a header");

        byte[] otherMagic = whole.clone();
        otherMagic[3] = '0';
        assertNull(ReceiveTimeJournal.decode(otherMagic, 2), "another format");
        byte[] negativeCount = whole.clone();
        negativeCount[7] = (byte) 0xFF;
        assertNull(ReceiveTimeJournal.decode(negativeCount, 2), "a negative count");

        // Torn: a count the bytes do not carry, and bytes beyond the count.
        assertNull(ReceiveTimeJournal.decode(Arrays.copyOf(whole, whole.length - 1), 2));
        assertNull(ReceiveTimeJournal.decode(Arrays.copyOf(whole, whole.length + 8), 2));
        // More pairs than the ring holds.
        assertNull(ReceiveTimeJournal.decode(whole, 1));

        // Out of offset order, the same offset twice, and a time that is no noted time.
        assertNull(ReceiveTimeJournal.decode(ReceiveTimeJournal.encode(new long[]{2, T0, 1, T0}), 2));
        assertNull(ReceiveTimeJournal.decode(ReceiveTimeJournal.encode(new long[]{1, T0, 1, T0}), 2));
        assertNull(ReceiveTimeJournal.decode(ReceiveTimeJournal.encode(new long[]{1, -1}), 1));
        assertNull(ReceiveTimeJournal.decode(ReceiveTimeJournal.encode(new long[]{1, T0, 2, -1}), 2));
    }
}
