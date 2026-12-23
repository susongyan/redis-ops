package io.github.susongyan.redisops.platform.scheduling;

import io.github.susongyan.redisops.platform.application.sync.SyncStuckTaskWatchdogService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Checks running progress and intermediate states ({@code CHECKING}, {@code STARTING}/{@code RESUMING}/
 * {@code PAUSING}/{@code STOPPING}) and raises {@code SYNC_TASK_STUCK} diagnostic events and
 * alerts. Multi-instance safe via {@code SELECT ... FOR UPDATE} on timeline writes and
 * {@code uk_alert_event_dedup} on alerts (see {@link SyncStuckTaskWatchdogService}).
 */
@Component
@ConditionalOnProperty(name = "platform.jobs.enabled", havingValue = "true", matchIfMissing = true)
public class SyncStuckTaskWatchdogWorker {
    private static final Logger log = LoggerFactory.getLogger(SyncStuckTaskWatchdogWorker.class);
    private final SyncStuckTaskWatchdogService watchdog;

    public SyncStuckTaskWatchdogWorker(SyncStuckTaskWatchdogService watchdog) {
        this.watchdog = watchdog;
    }

    @Scheduled(initialDelayString = "${sync.stuck-watchdog.initial-delay-ms:90000}", fixedDelayString = "${sync.stuck-watchdog.interval-ms:60000}")
    public void scan() {
        SyncStuckTaskWatchdogService.ScanResult result = watchdog.scanStuckTasks();
        if (result.eventsAppended() > 0 || result.alertsRaised() > 0) {
            log.warn("stuck-task watchdog detected={} eventsAppended={} alertsRaised={}",
                    result.detected(), result.eventsAppended(), result.alertsRaised());
        }
    }
}
