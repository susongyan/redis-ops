package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class SyncFlowMetricsTest {
    @Test
    void prometheusScrapeIncludesBoundedMetricsAndNoPayload(@TempDir Path dir) throws Exception {
        var meters = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try (var spool = new EncryptedSpool(dir, 42, new byte[32], 4096, 1048576)) {
            var manager = new NativeSyncRunnerManager(null, null, 1);
            manager.bindMetrics(meters);
            var flow = new SyncFlowMetrics(meters);
            spool.metrics(flow);
            spool.fsyncPolicy(60000, 1048576);
            spool.prepare();
            var command = new ReplicationCommand("SET",
                    List.of("SET".getBytes(), "hidden-test-key".getBytes(), "hidden-test-value".getBytes()), 100, 154);
            long start = System.nanoTime();
            spool.append(command);
            flow.published(command, start);
            assertTrue(spool.unflushedBytes() > 0);
            assertEquals(spool.bytes(), spool.observedBytes());
            spool.flushOnTimer();
            assertEquals(0, spool.unflushedBytes());
            String scrape = meters.scrape();
            assertTrue(scrape.contains("sync_spool_force_seconds_count{path=\"timer\"} 1"));
            assertTrue(scrape.contains("sync_source_received_bytes_sum 55"));
            assertTrue(scrape.contains("sync_inbox_publish_seconds_count 1"));
            assertTrue(scrape.contains("sync_received_ack_gap_bytes 0"));
            assertTrue(scrape.contains("sync_source_ack_pending_bytes 0"));
            assertTrue(scrape.contains("sync_source_ack_send_seconds_count 0"));
            assertTrue(scrape.contains("sync_spool_flush_pending_segments 0"));
            assertFalse(scrape.contains("hidden-test-"));
        } finally {
            meters.close();
        }
    }

    @Test
    void sourceAckAndTargetApplicationAreIndependent() {
        assertEquals(25, SyncFlowMetrics.Reading.ACK_GAP.value(null, 175, 200, 110));
        assertEquals(90, SyncFlowMetrics.Reading.APPLY_GAP.value(null, 175, 200, 110));
        assertEquals(0, SyncFlowMetrics.Reading.ACK_GAP.value(null, Long.MIN_VALUE, 200, 110));
    }
}
