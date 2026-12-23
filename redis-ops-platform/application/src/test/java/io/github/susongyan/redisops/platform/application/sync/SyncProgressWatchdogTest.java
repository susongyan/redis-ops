package io.github.susongyan.redisops.platform.application.sync;

import io.github.susongyan.redisops.platform.domain.sync.SyncProgressSample;
import io.github.susongyan.redisops.platform.domain.sync.SyncTaskStatus;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class SyncProgressWatchdogTest {
    private final SyncProgressWatchdog watchdog = new SyncProgressWatchdog();
    static SyncProgressSample sample(String channel, long time, long received, long applied, long backlog,
            long metric) {
        return new SyncProgressSample(1, SyncTaskStatus.INCR_SYNCING, 2, "epoch", channel, "history",
                received, applied, metric, received - applied, backlog, 22, null, null, 0, 0,
                Instant.ofEpochSecond(time));
    }

    private SyncProgressSample full(String channel, long time, long parsed, String status) {
        return new SyncProgressSample(1, SyncTaskStatus.FULL_SYNCING, 2, "epoch", channel, null, 100, 0, null, 0, 0, 0,
                "RESTORING", status, parsed, 0, Instant.ofEpochSecond(time));
    }

    @Test
    void distinguishesIdleMissingMetricsBacklogAndBothSidesOfThePipeline() {
        for (int tick = 0; tick <= 5; tick++) {
            long t = tick * 60;
            var problems = watchdog.scan(List.of(
                    sample("idle", t, 10, 10, 0, t),
                    sample("missing", t, 10, 10, 0, 1),
                    sample("receive", t, 10, 10, t, t),
                    sample("apply", t, 10 + t, 10, t, t),
                    sample("overload", t, 10 + 2 * t, 10 + t, t, t),
                    sample("healthy", t, 10 + t, 10 + t, 0, t)), 300);
            if (t < 300) {
                assertTrue(problems.isEmpty());
            } else {
                assertEquals(4, problems.size());
                assertTrue(problems.get(0).evidence().contains("missing reason=NO_PROGRESS_REPORT"));
                assertTrue(problems.get(1).evidence().contains("receive reason=RECEIVE_STALLED"));
                assertTrue(problems.get(2).evidence().contains("apply reason=APPLY_STALLED"));
                assertTrue(problems.get(3).evidence().contains("overload reason=BACKLOG_GROWING"));
            }
        }
    }

    @Test
    void samplesFullChannelsIndependentlyWithoutFlaggingCompletedPeers() {
        for (int t : List.of(0, 300)) {
            var findings = watchdog.scan(List.of(full("ready", t, 100, "COMPLETED"),
                    full("slow", t, 1, "RUNNING"), full("working", t, t / 10, "RUNNING")), 300);
            assertEquals(t == 0 ? 0 : 1, findings.size());
            if (t > 0)
                assertTrue(findings.getFirst().evidence().contains("slow reason=FULL_NO_PROGRESS"));
        }
    }

    @Test
    void movementNewGenerationAndLeavingTheScanResetTheWindow() {
        watchdog.scan(List.of(sample("x", 0, 50, 1, 49, 0)), 300);
        watchdog.scan(List.of(sample("x", 240, 50, 1, 49, 1)), 300);
        assertTrue(watchdog.scan(List.of(sample("x", 300, 50, 2, 48, 2)), 300).isEmpty());
        assertTrue(watchdog.scan(List.of(sample("x", 540, 50, 2, 48, 3)), 300).isEmpty());
        var takeover = new SyncProgressSample(1, SyncTaskStatus.INCR_SYNCING, 3, "epoch", "x", "history",
                50, 2, 4L, 48, 48, 22, null, null, 0, 0, Instant.ofEpochSecond(600));
        assertTrue(watchdog.scan(List.of(takeover), 300).isEmpty());
        watchdog.scan(List.of(), 300);
        assertTrue(watchdog.scan(List.of(sample("x", 900, 50, 2, 48, 5)), 300).isEmpty());
    }
}
