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
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Alert-only watchdog for missing data progress and intermediate control states
 * ({@code CHECKING}, {@code STARTING}, {@code RESUMING}, {@code PAUSING}, {@code STOPPING}).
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
    private final SyncProgressWatchdog progress = new SyncProgressWatchdog();
    private final long checkingThresholdSeconds;
    private final long progressThresholdSeconds;
    private final long startingThresholdSeconds;
    private final long resumingThresholdSeconds;
    private final long pausingThresholdSeconds;
    private final long stoppingThresholdSeconds;
    private final long eventCooldownSeconds;

    public SyncStuckTaskWatchdogService(SyncRepository sync, JobRepository jobs, AlertService alerts,
            @Value("${sync.stuck-watchdog.checking-threshold-seconds:300}") long checkingThresholdSeconds,
            @Value("${sync.stuck-watchdog.progress-threshold-seconds:300}") long progressThresholdSeconds,
            @Value("${sync.stuck-watchdog.starting-threshold-seconds:300}") long startingThresholdSeconds,
            @Value("${sync.stuck-watchdog.resuming-threshold-seconds:300}") long resumingThresholdSeconds,
            @Value("${sync.stuck-watchdog.pausing-threshold-seconds:180}") long pausingThresholdSeconds,
            @Value("${sync.stuck-watchdog.stopping-threshold-seconds:180}") long stoppingThresholdSeconds,
            @Value("${sync.stuck-watchdog.event-cooldown-seconds:1800}") long eventCooldownSeconds) {
        this.sync = sync;
        this.jobs = jobs;
        this.alerts = alerts;
        this.checkingThresholdSeconds = Math.max(1L, checkingThresholdSeconds);
        this.progressThresholdSeconds = Math.max(1L, progressThresholdSeconds);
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

                ScanResult result = report(task.taskId(), task.status(), enteredAt, task.stuckSeconds(), evidence);
                detected += result.detected();
                eventsAppended += result.eventsAppended();
                alertsRaised += result.alertsRaised();
            } catch (RuntimeException error) {
                log.warn("stuck-task watchdog failed for taskId={} status={}", task.taskId(), task.status(), error);
            }
        }
        // Use the existing per-task cooldown and alert identity. Include all affected channels
        // in a single event so the first channel does not silence diagnostics for its siblings.
        Map<Long, List<SyncProgressWatchdog.Finding>> byTask = new LinkedHashMap<>();
        for (var finding : progress.scan(sync.findRunningProgress(progressThresholdSeconds), progressThresholdSeconds))
            byTask.computeIfAbsent(finding.sample().taskId(), ignored -> new ArrayList<>()).add(finding);
        for (var findings : byTask.values()) {
            var longest = Collections.max(findings, Comparator.comparingLong(SyncProgressWatchdog.Finding::seconds));
            var sample = longest.sample();
            try {
                StringJoiner details = new StringJoiner(" | ");
                findings.forEach(f -> details.add(f.evidence()));
                String evidence = "taskId=" + sample.taskId() + " status=" + sample.status() + " generation="
                        + sample.generation() + " affectedChannels=" + findings.size() + " " + details;
                ScanResult result = report(sample.taskId(), sample.status(), longest.since(), longest.seconds(),
                        truncate(evidence, MAX_EVENT_MESSAGE_LENGTH));
                detected += result.detected();
                eventsAppended += result.eventsAppended();
                alertsRaised += result.alertsRaised();
            } catch (RuntimeException error) {
                log.warn("progress watchdog failed for taskId={}", sample.taskId(), error);
            }
        }
        return new ScanResult(detected, eventsAppended, alertsRaised);
    }

    private ScanResult report(long taskId, SyncTaskStatus status, Instant since, long seconds, String evidence) {
        int appended = 0;
        if (!sync.existsStuckEventSince(taskId, since, eventCooldownSeconds)) {
            var result = sync.appendStuckEventIfStillInStatus(taskId, status, since, eventCooldownSeconds,
                    WATCHDOG_OPERATOR, truncate("SYNC_TASK_STUCK " + evidence, MAX_EVENT_MESSAGE_LENGTH));
            if (result == SyncRepository.StuckEventAppendResult.STATUS_CHANGED)
                return new ScanResult(0, 0, 0);
            if (result == SyncRepository.StuckEventAppendResult.APPENDED)
                appended++;
        }
        boolean raised = alerts.triggerIfUnresolved(RULE_TYPE, RESOURCE_TYPE, Long.toString(taskId),
                (double) seconds, evidence).isPresent();
        return new ScanResult(1, appended, raised ? 1 : 0);
    }

    private long thresholdSeconds(SyncTaskStatus status) {
        if (status == null)
            return Long.MAX_VALUE;
        return switch (status) {
            case CHECKING -> checkingThresholdSeconds;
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
