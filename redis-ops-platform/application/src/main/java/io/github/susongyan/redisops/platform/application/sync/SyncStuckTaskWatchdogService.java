package io.github.susongyan.redisops.platform.application.sync;

import io.github.susongyan.redisops.platform.application.alert.AlertService;
import io.github.susongyan.redisops.platform.domain.job.AsyncJobSummary;
import io.github.susongyan.redisops.platform.domain.job.JobRepository;
import io.github.susongyan.redisops.platform.domain.sync.SyncIntermediateTask;
import io.github.susongyan.redisops.platform.domain.sync.SyncRepository;
import io.github.susongyan.redisops.platform.domain.sync.SyncRuntime;
import io.github.susongyan.redisops.platform.domain.sync.SyncTask;
import io.github.susongyan.redisops.platform.domain.sync.SyncTaskStatus;
import java.time.Instant;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Alert-only watchdog for sync tasks lingering in intermediate control states
 * ({@code STARTING}, {@code RESUMING}, {@code PAUSING}, {@code STOPPING}).
 *
 * <p>
 * Never mutates {@code sync_task.status}: slow target flushes or valid capacity waits are not
 * killed. Instead, once DB-clock dwell time since state entry crosses the per-status threshold, it:
 * <ol>
 * <li>Appends a {@code SYNC_TASK_STUCK} diagnostic event to {@code sync_task_event} (throttled
 * by cooldown and serialized per task with {@code SELECT ... FOR UPDATE} across platform
 * instances), and</li>
 * <li>Calls {@link AlertService#triggerIfUnresolved} so enabled {@code SYNC_TASK_STUCK} alert
 * rules open (or re-open after manual resolution) atomically via {@code uk_alert_event_dedup}.</li>
 * </ol>
 */
@Service
public class SyncStuckTaskWatchdogService {
    private static final Logger log = LoggerFactory.getLogger(SyncStuckTaskWatchdogService.class);

    static final String RULE_TYPE = "SYNC_TASK_STUCK";
    static final String RESOURCE_TYPE = "SYNC_TASK";
    static final String WATCHDOG_OPERATOR = "sync-watchdog";
    static final String SYNC_JOB_PREFIX = "SYNC_";
    static final int MAX_EVENT_MESSAGE_LENGTH = 1000;
    private static final int MAX_ERROR_SNIPPET_LENGTH = 240;

    public record ScanResult(int detected, int eventsAppended, int alertsRaised) {
    }

    private final SyncRepository sync;
    private final JobRepository jobs;
    private final AlertService alerts;
    private final long startingThresholdSeconds;
    private final long resumingThresholdSeconds;
    private final long pausingThresholdSeconds;
    private final long stoppingThresholdSeconds;
    private final long eventCooldownSeconds;

    public SyncStuckTaskWatchdogService(SyncRepository sync, JobRepository jobs, AlertService alerts,
            @Value("${sync.stuck-watchdog.starting-threshold-seconds:300}") long startingThresholdSeconds,
            @Value("${sync.stuck-watchdog.resuming-threshold-seconds:300}") long resumingThresholdSeconds,
            @Value("${sync.stuck-watchdog.pausing-threshold-seconds:180}") long pausingThresholdSeconds,
            @Value("${sync.stuck-watchdog.stopping-threshold-seconds:180}") long stoppingThresholdSeconds,
            @Value("${sync.stuck-watchdog.event-cooldown-seconds:1800}") long eventCooldownSeconds) {
        this.sync = sync;
        this.jobs = jobs;
        this.alerts = alerts;
        this.startingThresholdSeconds = Math.max(1L, startingThresholdSeconds);
        this.resumingThresholdSeconds = Math.max(1L, resumingThresholdSeconds);
        this.pausingThresholdSeconds = Math.max(1L, pausingThresholdSeconds);
        this.stoppingThresholdSeconds = Math.max(1L, stoppingThresholdSeconds);
        this.eventCooldownSeconds = Math.max(0L, eventCooldownSeconds);
    }

    public ScanResult scanStuckTasks() {
        int detected = 0;
        int eventsAppended = 0;
        int alertsRaised = 0;
        for (SyncIntermediateTask task : sync.findIntermediateTasksWithEntryTime()) {
            long threshold = thresholdSeconds(task.status());
            if (task.stuckSeconds() < threshold)
                continue;
            try {
                Instant enteredAt = task.enteredAt() != null ? task.enteredAt() : Instant.EPOCH;
                Optional<AsyncJobSummary> latestJob = jobs.findLatestByBizId(task.taskId(), SYNC_JOB_PREFIX);
                Optional<SyncRuntime> runtime = sync.findRuntime(task.taskId());
                String evidence = buildEvidence(task, threshold, latestJob.orElse(null), runtime.orElse(null));

                boolean recentlyLogged = sync.existsStuckEventSince(task.taskId(), enteredAt, eventCooldownSeconds);
                if (!recentlyLogged) {
                    String eventMessage = truncate("SYNC_TASK_STUCK " + evidence, MAX_EVENT_MESSAGE_LENGTH);
                    SyncRepository.StuckEventAppendResult appendResult = sync.appendStuckEventIfStillInStatus(
                            task.taskId(), task.status(), enteredAt, eventCooldownSeconds, WATCHDOG_OPERATOR,
                            eventMessage);
                    if (appendResult == SyncRepository.StuckEventAppendResult.STATUS_CHANGED)
                        continue;
                    if (appendResult == SyncRepository.StuckEventAppendResult.APPENDED)
                        eventsAppended++;
                }

                detected++;
                if (alerts.triggerIfUnresolved(RULE_TYPE, RESOURCE_TYPE, Long.toString(task.taskId()),
                        (double) task.stuckSeconds(), evidence).isPresent()) {
                    alertsRaised++;
                }
            } catch (RuntimeException error) {
                log.warn("stuck-task watchdog failed for taskId={} status={}", task.taskId(), task.status(), error);
            }
        }
        return new ScanResult(detected, eventsAppended, alertsRaised);
    }

    private long thresholdSeconds(SyncTaskStatus status) {
        if (status == null)
            return Long.MAX_VALUE;
        return switch (status) {
            case STARTING -> startingThresholdSeconds;
            case RESUMING -> resumingThresholdSeconds;
            case PAUSING -> pausingThresholdSeconds;
            case STOPPING -> stoppingThresholdSeconds;
            default -> Long.MAX_VALUE;
        };
    }

    static String buildEvidence(SyncIntermediateTask task, long thresholdSeconds, AsyncJobSummary job,
            SyncRuntime runtime) {
        StringBuilder sb = new StringBuilder();
        sb.append("task=").append(task.taskNo())
                .append(" status=").append(task.status())
                .append(" stuckSeconds=").append(task.stuckSeconds())
                .append(" thresholdSeconds=").append(thresholdSeconds);
        if (task.desiredAction() != null && !task.desiredAction().isBlank())
            sb.append(" desiredAction=").append(task.desiredAction());
        sb.append(" assignedWorker=").append(
                task.assignedWorker() == null || task.assignedWorker().isBlank()
                        ? "unassigned"
                        : task.assignedWorker());
        if (task.status() == SyncTaskStatus.STARTING && SyncTask.RESET_MODE_FLUSH.equalsIgnoreCase(task.resetMode()))
            sb.append(" resetMode=FLUSH(target flush may still be running)");
        if (job == null) {
            sb.append("; job=none");
        } else {
            sb.append("; job=").append(job.jobType()).append("#").append(job.id())
                    .append(" status=").append(job.status())
                    .append(" attempts=").append(job.attempts()).append("/").append(job.maxAttempts());
            if (job.leaseOwner() != null && !job.leaseOwner().isBlank())
                sb.append(" leaseOwner=").append(job.leaseOwner());
            if (job.nextRunAt() != null)
                sb.append(" nextRunAt=").append(job.nextRunAt());
            if (job.lastError() != null && !job.lastError().isBlank())
                sb.append(" lastError=").append(sanitizeSnippet(job.lastError()));
        }
        if (runtime == null) {
            sb.append("; runtime=none");
        } else {
            sb.append("; runtime phase=").append(runtime.phase() == null ? "none" : runtime.phase())
                    .append(" leaseOwner=").append(
                            runtime.leaseOwner() == null || runtime.leaseOwner().isBlank()
                                    ? "none"
                                    : runtime.leaseOwner());
            if (runtime.leaseUntil() != null)
                sb.append(" leaseUntil=").append(runtime.leaseUntil());
            if (runtime.lastError() != null && !runtime.lastError().isBlank())
                sb.append(" lastError=").append(sanitizeSnippet(runtime.lastError()));
        }
        return sb.toString();
    }

    private static String sanitizeSnippet(String value) {
        String singleLine = value.replace('\r', ' ').replace('\n', ' ').replace('\t', ' ').trim();
        return truncate(singleLine, MAX_ERROR_SNIPPET_LENGTH);
    }

    private static String truncate(String value, int maxLength) {
        if (value == null || value.length() <= maxLength)
            return value;
        return value.substring(0, Math.max(0, maxLength - 3)) + "...";
    }
}
