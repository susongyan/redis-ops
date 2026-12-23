package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.concurrent.TimeUnit;

/** Worker-wide meters. No per-command tag lookup or references to task identities or payloads. */
final class SyncFlowMetrics {
    final Timer lockedForce;
    final Timer thresholdForce;
    final Timer timerForce;
    final Counter forceFailures;
    final Timer ackSend;
    final Counter ackFailures;
    private final DistributionSummary received;
    private final Timer publish;

    SyncFlowMetrics(MeterRegistry registry) {
        ackSend = registry.timer("sync_source_ack_send");
        ackFailures = registry.counter("sync_source_ack_failures");
        lockedForce = registry.timer("sync_spool_force", "path", "locked");
        thresholdForce = registry.timer("sync_spool_force", "path", "threshold");
        timerForce = registry.timer("sync_spool_force", "path", "timer");
        forceFailures = registry.counter("sync_spool_force_failures");
        received = registry.summary("sync_source_received_bytes");
        publish = registry.timer("sync_inbox_publish");
    }

    void published(ReplicationCommand command, long started) {
        publish.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
        received.record(command.endOffset() - command.startOffset() + 1);
    }

    /** Read only atomics and volatile fields. An uninitialized position contributes no bytes. */
    enum Reading {
        SPOOL("sync_spool_used_bytes"), UNFLUSHED("sync_spool_unflushed_bytes"), APPLY_GAP(
                "sync_received_apply_gap_bytes"), ACK_GAP("sync_received_ack_gap_bytes"), ACK_PENDING(
                        "sync_source_ack_pending_bytes"), PENDING_SEGMENTS("sync_spool_flush_pending_segments");

        final String name;

        Reading(String name) {
            this.name = name;
        }

        long value(EncryptedSpool spool, SourceReplicationSession source, long received, long applied) {
            if (this == ACK_PENDING)
                return source == null ? 0 : source.pendingAckBytes();
            return value(spool, source == null ? -1 : source.lastAckOffset(), received, applied);
        }

        long value(EncryptedSpool spool, long ack, long received, long applied) {
            return switch (this) {
                case SPOOL -> spool == null ? 0 : spool.observedBytes();
                case UNFLUSHED -> spool == null ? 0 : spool.unflushedBytes();
                case APPLY_GAP -> gap(received, applied);
                case ACK_GAP -> gap(received, ack);
                case ACK_PENDING ->
                    gap(Math.min(received, Math.max(applied, spool == null ? -1 : spool.durableEndOffset())), ack);
                case PENDING_SEGMENTS -> spool == null ? 0 : spool.pendingSegments();
            };
        }

        private static long gap(long received, long offset) {
            return offset < 0 ? 0 : Math.max(0, received - offset);
        }
    }
}
