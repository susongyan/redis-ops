package io.github.susongyan.redisops.worker.runtime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

/** One incremental channel, sampled by its applier. These estimates never drive the reader. */
final class SpoolPressure {
    private static final Logger log = LoggerFactory.getLogger(SpoolPressure.class);
    private static final long REPORT_NANOS = TimeUnit.MINUTES.toNanos(1);
    private Sample previous;
    private long lastReport;
    private boolean atHighWater;

    record Sample(long nanos, Instant now, EncryptedSpool.Usage usage, long received, long applied, long persisted,
            String replicationId, SourceOffsetWatermark.Watermark source) {
        // The reader publishes received just after append. Match appendedBytes even in that gap.
        long tail() {
            return Math.max(received, usage.appendedEndOffset());
        }

        long backlog() {
            return Math.max(Math.max(0, tail() - applied),
                    SourceOffsetWatermark.outstanding(source, replicationId, applied));
        }

        boolean freshSource() {
            return source != null && source.offset().replicationId().equals(replicationId)
                    && !source.readAt().isAfter(now)
                    && !source.readAt().isBefore(now.minus(SourceOffsetWatermark.FRESH_FOR));
        }
    }

    record Estimate(long highWaterRemainingBytes, long hardRemainingBytes, Long highWaterSeconds, Long catchUpSeconds) {
    }

    static Estimate estimate(long highWaterBytes, Sample before, Sample current) {
        long room = Math.max(0, highWaterBytes - current.usage.usedBytes());
        long hardRoom = Math.max(0, current.usage.limitBytes() - current.usage.usedBytes());
        Long highWater = room == 0 ? 0L : null;
        Long catchUp = current.freshSource() && current.backlog() == 0 ? 0L : null;
        if (before != null && before.replicationId != null && before.replicationId.equals(current.replicationId)
                && current.nanos - before.nanos > 0 && current.tail() >= before.tail()
                && current.applied >= before.applied && current.persisted >= before.persisted) {
            double elapsed = (current.nanos - before.nanos) / 1e9;
            long received = current.tail() - before.tail();
            long appended = current.usage.appendedBytes() - before.usage.appendedBytes();
            // Space is freed in whole segments. Use the cursor that permits pruning, and scale
            // replication bytes by the actual framing/encryption overhead of this interval.
            long growth = received - (current.persisted - before.persisted);
            if (room > 0 && room <= hardRoom && growth > 0 && appended > 0 && before.persisted >= 0)
                highWater = (long) Math.ceil(room * elapsed * received / appended / growth);
            // A blocked reader can fall behind the source. Never extrapolate from a repeated
            // watermark or treat a falling local queue alone as proof of end-to-end progress.
            if (current.backlog() > 0 && before.freshSource() && current.freshSource()
                    && current.source.readAt().isAfter(before.source.readAt())
                    && current.source.offset().offset() >= before.source.offset().offset()
                    && current.backlog() < before.backlog())
                catchUp = (long) Math.ceil(current.backlog() * elapsed / (before.backlog() - current.backlog()));
        }
        return new Estimate(room, hardRoom, highWater, catchUp);
    }

    void observe(long taskId, String channel, long highWaterBytes, Sample current) {
        Estimate estimate = estimate(highWaterBytes, previous, current);
        boolean reached = estimate.highWaterRemainingBytes == 0;
        boolean first = previous == null;
        boolean warn = reached && !atHighWater;
        boolean report = first || reached != atHighWater
                || current.backlog() > 0 && current.nanos - lastReport >= REPORT_NANOS;
        previous = current;
        atHighWater = reached;
        if (report)
            lastReport = first ? current.nanos - REPORT_NANOS : current.nanos;
        else if (!log.isDebugEnabled())
            return;
        (warn ? log.atWarn() : report ? log.atInfo() : log.atDebug()).log(
                "SYNC_SPOOL taskId={} channel={} usedBytes={} highWaterBytes={} highWaterRemainingBytes={} "
                        + "hardRemainingBytes={} backlogBytes={} estimatedHighWaterSeconds={} estimatedCatchUpSeconds={}",
                taskId, channel, current.usage.usedBytes(), highWaterBytes, estimate.highWaterRemainingBytes,
                estimate.hardRemainingBytes, current.backlog(),
                estimate.highWaterSeconds == null ? "UNKNOWN" : estimate.highWaterSeconds,
                estimate.catchUpSeconds == null ? "UNKNOWN" : estimate.catchUpSeconds);
    }
}
