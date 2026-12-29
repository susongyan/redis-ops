package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RedisErrorException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.SocketException;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** The offset watermark of ADR-043 §2–3: read once a second, never thrown, proved on the sampler's terms. */
class SourceOffsetWatermarkTest {
    private static final long SECOND = 1_000_000_000L;
    private static final Instant START = Instant.ofEpochSecond(1_700_000_000L);
    private static final String REPLICATION_ID = "a".repeat(40);
    private static final SourceOffsetWatermark.MasterOffset READING = new SourceOffsetWatermark.MasterOffset(
            REPLICATION_ID, 500);

    private final SourceOffsetWatermark.Session session = mock(SourceOffsetWatermark.Session.class);
    private final SourceOffsetWatermark.Session reopened = mock(SourceOffsetWatermark.Session.class);
    private final AtomicInteger opens = new AtomicInteger();
    /** Both clocks: the monotonic one the throttle and the backoff use, and the wall clock of a reading. */
    private final AtomicLong nanos = new AtomicLong();
    private final Clock wall = new Clock() {
        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return START.plusNanos(nanos.get());
        }
    };
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final List<Throwable> reported = new ArrayList<>();
    private IOException openerFailure;

    /** {@code TIME} goes unanswered unless a test says how (ADR-053). */
    @BeforeEach
    void theClockGoesUnanswered() throws IOException {
        when(session.sourceTimeMillis()).thenReturn(OptionalLong.empty());
        when(reopened.sourceTimeMillis()).thenReturn(OptionalLong.empty());
    }

    /** The first connection comes from the opener, the one after a failure or a reset gets the other. */
    private SourceOffsetWatermark newWatermark() {
        return new SourceOffsetWatermark(() -> {
            if (openerFailure != null)
                throw openerFailure;
            return opens.getAndIncrement() == 0 ? session : reopened;
        }, meters.counter("failed"), reported::add, meters.counter("clockFailed"), nanos::get, wall);
    }

    private static RedisErrorException reply(String text) {
        return new RedisErrorException("INFO replication", text);
    }

    @Test
    void aReplacementInputMustProveItsOwnOffsetAndClockImmediately() throws Exception {
        when(session.replicationOffset()).thenReturn(Optional.of(READING));
        when(session.sourceTimeMillis()).thenReturn(OptionalLong.of(START.toEpochMilli()));
        when(reopened.replicationOffset()).thenReturn(Optional.of(
                new SourceOffsetWatermark.MasterOffset(REPLICATION_ID, 900)));
        var watermark = newWatermark();
        watermark.read();
        assertNotNull(watermark.watermark());
        assertEquals(0, watermark.clockOffsetMillis());
        watermark.retireInput();
        assertNull(watermark.watermark());
        assertEquals(SourceOffsetWatermark.NO_READING, watermark.clockOffsetMillis());
        watermark.read();
        assertEquals(900, watermark.watermark().offset().offset());
        verify(session).close();
    }

    @Test
    void readsAtMostOnceASecondAndKeepsTheLatestAnswer() throws Exception {
        when(session.replicationOffset()).thenReturn(Optional.of(READING),
                Optional.of(new SourceOffsetWatermark.MasterOffset(REPLICATION_ID, 700)));
        SourceOffsetWatermark watermark = newWatermark();

        watermark.read();
        nanos.set(SECOND - 1);
        watermark.read();
        assertEquals(500, watermark.watermark().offset().offset());
        nanos.set(SECOND);
        watermark.read();

        verify(session, times(2)).replicationOffset();
        assertEquals(700, watermark.watermark().offset().offset());
        assertEquals(START.plusSeconds(1), watermark.watermark().readAt());
        assertEquals(0.0, failed());
    }

    @Test
    void aNodeThatIsNoMasterLeavesNoWatermark() throws Exception {
        when(session.replicationOffset()).thenReturn(Optional.of(READING), Optional.empty());
        SourceOffsetWatermark watermark = newWatermark();
        watermark.read();
        assertNotNull(watermark.watermark());

        nanos.set(SECOND);
        watermark.read();

        assertNull(watermark.watermark());
    }

    @Test
    void aRefusedInfoIsCountedReportedOnceAMinuteAndBackedOffForFiveSeconds() throws Exception {
        when(session.replicationOffset()).thenThrow(reply("CLUSTERDOWN The cluster is down"));
        when(reopened.replicationOffset()).thenReturn(Optional.of(READING));
        SourceOffsetWatermark watermark = newWatermark();

        assertDoesNotThrow(watermark::read);
        // The backoff: no attempt at one, two, three or four seconds.
        for (long second = 1; second < 5; second++) {
            nanos.set(second * SECOND);
            watermark.read();
        }
        assertEquals(1, opens.get());
        assertEquals(1.0, failed());
        assertEquals(1, reported.size());
        assertEquals("CLUSTERDOWN", SourceOffsetWatermark.describe(reported.get(0)));
        verify(session).close();

        nanos.set(5 * SECOND);
        watermark.read();

        assertEquals(2, opens.get());
        assertNotNull(watermark.watermark());
        verify(reopened).replicationOffset();
    }

    @Test
    void anUnreachableSourceIsCountedNotThrown() {
        openerFailure = new SocketException("Connection refused");
        SourceOffsetWatermark watermark = newWatermark();

        assertDoesNotThrow(watermark::read);

        assertEquals(1.0, failed());
        assertEquals("SocketException", SourceOffsetWatermark.describe(reported.get(0)));
    }

    @Test
    void failuresAreAlwaysCountedButReportedAtMostOnceAMinute() {
        openerFailure = new SocketException("Connection refused");
        SourceOffsetWatermark watermark = newWatermark();

        for (int second = 0; second < 70; second++) {
            nanos.set(second * SECOND);
            watermark.read();
        }

        // An attempt every five seconds: at 0, 5, …, 65.
        assertEquals(14.0, failed());
        assertEquals(2, reported.size());
    }

    @Test
    void aFailedReadingLeavesThePreviousOneWhichGoesStaleByItself() throws Exception {
        when(session.replicationOffset()).thenReturn(Optional.of(READING)).thenThrow(new IOException("reset"));
        SourceOffsetWatermark watermark = newWatermark();
        watermark.read();

        nanos.set(SECOND);
        watermark.read();

        assertNotNull(watermark.watermark());
        assertTrue(SourceOffsetWatermark.provesZero(watermark.watermark(), REPLICATION_ID, 500,
                START.plusSeconds(2)));
        assertFalse(SourceOffsetWatermark.provesZero(watermark.watermark(), REPLICATION_ID, 500,
                START.plusSeconds(4)));
    }

    @Test
    void aClosedWatermarkReadsNothingAndDoesNotReportItsOwnClosing() throws Exception {
        SourceOffsetWatermark[] holder = new SourceOffsetWatermark[1];
        // The runner closes the watermark while the reader is waiting for the reply.
        doAnswer(invocation -> {
            holder[0].close();
            throw new IOException("socket closed");
        }).when(session).replicationOffset();
        holder[0] = newWatermark();

        holder[0].read();
        nanos.set(SECOND);
        holder[0].read();

        assertEquals(1, opens.get());
        assertEquals(0.0, failed());
        assertTrue(reported.isEmpty());
        verify(session).close();
    }

    @Test
    void aConnectionDroppedByAResetWhileReadingIsNotTheSourcesFailure() throws Exception {
        SourceOffsetWatermark[] holder = new SourceOffsetWatermark[1];
        // The applier moves the channel to another source node while the reader waits for the reply.
        doAnswer(invocation -> {
            holder[0].reset();
            throw new IOException("socket closed");
        }).when(session).replicationOffset();
        when(reopened.replicationOffset()).thenReturn(Optional.of(READING));
        holder[0] = newWatermark();

        holder[0].read();

        assertEquals(0.0, failed());
        assertTrue(reported.isEmpty());
        verify(session).close();
        // No backoff either: the next reading goes to the node that is the source by then.
        nanos.set(SECOND);
        holder[0].read();
        assertEquals(2, opens.get());
        assertEquals(500, holder[0].watermark().offset().offset());
    }

    @Test
    void resetDropsTheConnectionSoTheNextReadOpensAnother() throws Exception {
        when(session.replicationOffset()).thenReturn(Optional.of(READING));
        SourceOffsetWatermark watermark = newWatermark();
        watermark.read();

        watermark.reset();
        nanos.set(SECOND);
        watermark.read();

        verify(session).close();
        verify(reopened).replicationOffset();
    }

    @Test
    void zeroIsProvenOnlyByAFreshReadingOfTheSameReplicationIdThatTheAppliedOffsetCovers() {
        SourceOffsetWatermark.Watermark reading = new SourceOffsetWatermark.Watermark(READING, START);

        assertTrue(SourceOffsetWatermark.provesZero(reading, REPLICATION_ID, 500, START));
        assertTrue(SourceOffsetWatermark.provesZero(reading, REPLICATION_ID, 900, START.plusMillis(999)));
        assertTrue(SourceOffsetWatermark.provesZero(reading, REPLICATION_ID, 500,
                START.plus(SourceOffsetWatermark.FRESH_FOR)));
        // Older than the reader's own cadence allows for: the source may have propagated since.
        assertFalse(SourceOffsetWatermark.provesZero(reading, REPLICATION_ID, 500,
                START.plus(SourceOffsetWatermark.FRESH_FOR).plusMillis(1)));
        // Bytes the source had propagated at the reading are not applied yet.
        assertFalse(SourceOffsetWatermark.provesZero(reading, REPLICATION_ID, 499, START));
        assertFalse(SourceOffsetWatermark.provesZero(reading, REPLICATION_ID, -1, START));
        // Another replication id: there was a full resync in between, the offsets are not comparable.
        assertFalse(SourceOffsetWatermark.provesZero(reading, "b".repeat(40), 500, START));
        assertFalse(SourceOffsetWatermark.provesZero(null, REPLICATION_ID, 500, START));
    }

    @Test
    void outstandingCountsWhatTheSourceHadPropagatedAndTheTargetHasNotApplied() {
        SourceOffsetWatermark.Watermark reading = new SourceOffsetWatermark.Watermark(READING, START);

        assertEquals(100, SourceOffsetWatermark.outstanding(reading, REPLICATION_ID, 400));
        assertEquals(0, SourceOffsetWatermark.outstanding(reading, REPLICATION_ID, 600));
        assertEquals(0, SourceOffsetWatermark.outstanding(reading, "b".repeat(40), 400));
        assertEquals(0, SourceOffsetWatermark.outstanding(null, REPLICATION_ID, 400));
    }

    @Test
    void describeNamesTheErrorWordOrTheIoFailure() {
        assertEquals("CLUSTERDOWN", SourceOffsetWatermark.describe(reply("CLUSTERDOWN The cluster is down")));
        assertEquals("NOPERM", SourceOffsetWatermark.describe(reply("NOPERM INFO is not allowed")));
        assertEquals("SocketException", SourceOffsetWatermark.describe(new SocketException("Connection reset")));
    }

    // ADR-053: the source's clock, read right after its offset on the same connection — once, again
    // after a reconnect, and then once a minute.

    @Test
    void theClockIsAskedAfterTheOffsetOnceAndServeForAMinute() throws Exception {
        // In step with the local clock, 40 ms of round trip: the source had got 20 ms further on when
        // its answer arrived here.
        when(session.replicationOffset()).thenReturn(Optional.of(READING));
        when(session.sourceTimeMillis()).thenAnswer(invocation -> {
            nanos.addAndGet(40_000_000L);
            return OptionalLong.of(START.toEpochMilli() + nanos.get() / 1_000_000);
        });
        SourceOffsetWatermark watermark = newWatermark();
        assertEquals(SourceOffsetWatermark.NO_READING, watermark.clockOffsetMillis());

        watermark.read();

        var order = inOrder(session);
        order.verify(session).replicationOffset();
        order.verify(session).sourceTimeMillis();
        assertEquals(20, watermark.clockOffsetMillis());
        assertEquals(0.0, clockFailed());
        assertEquals(0.0, failed());

        // The reading serves: the offsets go on being read every second, the clock is not asked for
        // again until the reading is a minute old.
        for (long second : new long[]{1, 30, 59}) {
            nanos.set(second * SECOND);
            watermark.read();
        }
        verify(session, times(1)).sourceTimeMillis();
        assertEquals(20, watermark.clockOffsetMillis());

        // A source five seconds ahead of the local clock, read a second past the minute.
        when(session.sourceTimeMillis()).thenAnswer(invocation -> {
            nanos.addAndGet(40_000_000L);
            return OptionalLong.of(START.toEpochMilli() + nanos.get() / 1_000_000 + 5_000);
        });
        nanos.set(61 * SECOND);
        watermark.read();

        assertEquals(5_020, watermark.clockOffsetMillis());
        assertEquals(500, watermark.watermark().offset().offset());
    }

    @Test
    void aRefusedClockKeepsThePreviousReadingIsOnlyCountedAndIsAskedAgainASecondLater() throws Exception {
        when(session.replicationOffset()).thenReturn(Optional.of(READING),
                Optional.of(new SourceOffsetWatermark.MasterOffset(REPLICATION_ID, 700)),
                Optional.of(new SourceOffsetWatermark.MasterOffset(REPLICATION_ID, 900)));
        when(session.sourceTimeMillis())
                .thenAnswer(invocation -> OptionalLong.of(START.toEpochMilli() + 20))
                .thenThrow(new RedisErrorException("TIME", "NOPERM TIME is not allowed"))
                .thenReturn(OptionalLong.empty());
        SourceOffsetWatermark watermark = newWatermark();
        watermark.read();

        // The reading is a minute old: asked again, and refused.
        nanos.set(61 * SECOND);
        watermark.read();

        assertEquals(20, watermark.clockOffsetMillis());
        assertEquals(1.0, clockFailed());
        // The offset reading is untouched by it: not counted, not reported, no backoff, connection kept.
        assertEquals(0.0, failed());
        assertTrue(reported.isEmpty());
        assertEquals(700, watermark.watermark().offset().offset());
        verify(session, never()).close();

        // A refusal does not make the next ask wait another minute: the next read asks again, and a
        // reply that is no time at all counts the same.
        nanos.set(62 * SECOND);
        watermark.read();

        assertEquals(2.0, clockFailed());
        assertEquals(20, watermark.clockOffsetMillis());
        assertEquals(900, watermark.watermark().offset().offset());
        verify(session, times(3)).sourceTimeMillis();
    }

    @Test
    void aConnectionDroppedWhileReadingTheClockIsDroppedSoTheNextReadOpensAnother() throws Exception {
        when(session.replicationOffset()).thenReturn(Optional.of(READING));
        when(session.sourceTimeMillis())
                .thenAnswer(invocation -> OptionalLong.of(START.toEpochMilli() + 20))
                .thenThrow(new IOException("Connection reset"));
        when(reopened.replicationOffset()).thenReturn(Optional.of(READING));
        when(reopened.sourceTimeMillis())
                .thenAnswer(invocation -> OptionalLong.of(START.toEpochMilli() + nanos.get() / 1_000_000 + 30));
        SourceOffsetWatermark watermark = newWatermark();
        watermark.read();

        nanos.set(61 * SECOND);
        watermark.read();

        assertEquals(20, watermark.clockOffsetMillis());
        assertEquals(1.0, clockFailed());
        assertEquals(0.0, failed());
        assertTrue(reported.isEmpty());
        verify(session).close();

        // No backoff for the clock: a second later the reading comes from a fresh connection.
        nanos.set(62 * SECOND);
        watermark.read();

        assertEquals(2, opens.get());
        assertEquals(30, watermark.clockOffsetMillis());
    }

    @Test
    void aResetAsksForTheClockAgainOnTheNextConnectionThoughTheReadingIsFresh() throws Exception {
        // The new node has a clock of its own: a failover moved the source to one three seconds behind.
        when(session.replicationOffset()).thenReturn(Optional.of(READING));
        when(reopened.replicationOffset()).thenReturn(Optional.of(READING));
        when(session.sourceTimeMillis()).thenReturn(OptionalLong.of(START.toEpochMilli() + 20));
        when(reopened.sourceTimeMillis())
                .thenAnswer(invocation -> OptionalLong.of(START.toEpochMilli() + nanos.get() / 1_000_000 - 3_000));
        SourceOffsetWatermark watermark = newWatermark();
        watermark.read();
        assertEquals(20, watermark.clockOffsetMillis());

        watermark.reset();
        nanos.set(SECOND);
        watermark.read();

        assertEquals(2, opens.get());
        assertEquals(-3_000, watermark.clockOffsetMillis());
        assertEquals(0.0, clockFailed());
    }

    @Test
    void anOffsetThatCannotBeReadIsNotFollowedByAClockReading() throws Exception {
        when(session.replicationOffset()).thenThrow(reply("CLUSTERDOWN The cluster is down"));
        SourceOffsetWatermark watermark = newWatermark();

        assertDoesNotThrow(watermark::read);

        verify(session, never()).sourceTimeMillis();
        assertEquals(SourceOffsetWatermark.NO_READING, watermark.clockOffsetMillis());
    }

    @Test
    void aClockAnswerThatArrivesAfterTheClosingIsPublishedToNoOne() throws Exception {
        SourceOffsetWatermark[] holder = new SourceOffsetWatermark[1];
        when(session.replicationOffset()).thenReturn(Optional.of(READING));
        doAnswer(invocation -> {
            holder[0].close();
            return OptionalLong.of(START.toEpochMilli() + 20);
        }).when(session).sourceTimeMillis();
        holder[0] = newWatermark();

        holder[0].read();

        assertEquals(SourceOffsetWatermark.NO_READING, holder[0].clockOffsetMillis());
        assertEquals(0.0, clockFailed());
    }

    private double failed() {
        return meters.counter("failed").count();
    }

    private double clockFailed() {
        return meters.counter("clockFailed").count();
    }
}
