package io.github.susongyan.redisops.worker.runtime;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SpoolPressureTest {
    private static final long HIGH = SyncApplyLimits.highWaterBytes(1000);
    private static final String HISTORY = "private-history";
    private static final SpoolPressure.Sample START = sample(0, 500, 500, 1000, 900, 900, 1200);

    @Test
    void projectsQuotaFromConfirmedCursorAndRecordCostAcrossSegmentReclamation() {
        // Used space fell after a whole segment was reclaimed. The unconfirmed stream nevertheless
        // grew 100 bytes in 2s, at 250/200 bytes on disk per replication byte.
        var next = sample(2, 220, 750, 1200, 1200, 1000, 1300);
        assertEquals(new SpoolPressure.Estimate(680, 780, 11L, 1L), SpoolPressure.estimate(HIGH, START, next));
        assertNull(SpoolPressure.estimate(1200, START, next).highWaterSeconds()); // hard limit first
        var recovered = sample(4, 470, 1000, 1400, 1400, 1400, 1400);
        assertEquals(new SpoolPressure.Estimate(430, 530, null, 0L),
                SpoolPressure.estimate(HIGH, next, recovered));
    }

    @Test
    void distinguishesHeadroomFromProgressWhenTheReaderStops() {
        var full = sample(1, 910, 910, 1300, 900, 900, 1600);
        assertEquals(new SpoolPressure.Estimate(0, 90, 0L, null), SpoolPressure.estimate(HIGH, null, full));
        var stopped = sample(2, 910, 910, 1300, 1300, 1300, 2100);
        assertNull(SpoolPressure.estimate(HIGH, full, stopped).catchUpSeconds());
        assertEquals(800, stopped.backlog()); // the local queue is empty, the source is ahead
    }

    @Test
    void declinesToExtrapolateAcrossRepeatedStaleOrUnrelatedWatermarks() {
        var current = sample(1, 300, 625, 1100, 1100, 1100, 1200);
        assertNull(SpoolPressure.estimate(HIGH, null, current).catchUpSeconds());
        for (var reading : List.of(START.source(), watermark(1, 1200, "other"), watermark(1, 1150, HISTORY))) {
            var uncertain = new SpoolPressure.Sample(current.nanos(), current.now(), current.usage(),
                    1100, 1100, 1100, HISTORY, reading);
            assertNull(SpoolPressure.estimate(HIGH, START, uncertain).catchUpSeconds());
        }
        var stale = new SpoolPressure.Sample(TimeUnit.SECONDS.toNanos(6), Instant.ofEpochSecond(6),
                current.usage(), 1100, 1100, 1100, HISTORY, current.source());
        assertNull(SpoolPressure.estimate(HIGH, START, stale).catchUpSeconds());
        var changed = new SpoolPressure.Sample(current.nanos(), current.now(), current.usage(),
                1100, 950, 950, "other", watermark(1, 1200, "other"));
        assertEquals(new SpoolPressure.Estimate(600, 700, null, null), SpoolPressure.estimate(HIGH, START, changed));
    }

    @Test
    void samplesActualRecordAccountingWithoutChangingIt(@TempDir Path directory) throws Exception {
        try (var spool = new EncryptedSpool(directory, 42, null, SpoolEncryption.NONE, 1024, 8192)) {
            spool.prepare();
            var ping = new ReplicationCommand("PING", List.of("PING".getBytes(StandardCharsets.US_ASCII)), 1, 14);
            spool.append(ping);
            long bytes = spool.bytes();
            assertTrue(bytes > ping.encodedBytes());
            assertEquals(new EncryptedSpool.Usage(bytes, 8192, bytes, 14), spool.usage());
            spool.sealActiveSegment();
            spool.flushDurable();
            spool.pruneCommandsThrough(14);
            assertEquals(new EncryptedSpool.Usage(0, 8192, bytes, 14), spool.usage());
        }
    }

    @Test
    void reportsInitialTrendAndWatermarkTransitionsWithoutPerSampleInfoLogs() {
        Logger logger = (Logger) LoggerFactory.getLogger(SpoolPressure.class);
        var messages = new ListAppender<ILoggingEvent>();
        messages.start();
        logger.addAppender(messages);
        try {
            var pressure = new SpoolPressure();
            pressure.observe(42, "slot-0", HIGH, START);
            pressure.observe(42, "slot-0", HIGH, sample(2, 220, 750, 1200, 1200, 1000, 1300));
            pressure.observe(42, "slot-0", HIGH, sample(3, 470, 1000, 1400, 1200, 1000, 1500));
            pressure.observe(42, "slot-0", HIGH, sample(4, 970, 1500, 1800, 1200, 1000, 1900));
            pressure.observe(42, "slot-0", HIGH, sample(5, 100, 1500, 1800, 1800, 1800, 1800));
            assertEquals(1, messages.list.stream().filter(event -> event.getLevel() == Level.WARN).count());
            var lines = messages.list.stream().filter(event -> event.getLevel().isGreaterOrEqual(Level.INFO))
                    .map(ILoggingEvent::getFormattedMessage).toList();
            assertEquals(4, lines.size());
            assertTrue(lines.getFirst().contains("estimatedHighWaterSeconds=UNKNOWN estimatedCatchUpSeconds=UNKNOWN"));
            assertEquals("SYNC_SPOOL taskId=42 channel=slot-0 usedBytes=220 highWaterBytes=900 "
                    + "highWaterRemainingBytes=680 hardRemainingBytes=780 backlogBytes=100 "
                    + "estimatedHighWaterSeconds=11 estimatedCatchUpSeconds=1", lines.get(1));
            assertTrue(lines.get(2).contains("estimatedHighWaterSeconds=0"));
            assertTrue(lines.getLast().contains("highWaterRemainingBytes=800"));
            assertFalse(lines.toString().contains(HISTORY));
        } finally {
            logger.detachAppender(messages);
            messages.stop();
        }
    }

    private static SpoolPressure.Sample sample(long second, long used, long appended, long received, long applied,
            long persisted, long source) {
        return new SpoolPressure.Sample(TimeUnit.SECONDS.toNanos(second), Instant.ofEpochSecond(second),
                new EncryptedSpool.Usage(used, 1000, appended, received), received, applied, persisted, HISTORY,
                watermark(second, source, HISTORY));
    }

    private static SourceOffsetWatermark.Watermark watermark(long second, long source, String history) {
        return new SourceOffsetWatermark.Watermark(new SourceOffsetWatermark.MasterOffset(history, source),
                Instant.ofEpochSecond(second));
    }
}
