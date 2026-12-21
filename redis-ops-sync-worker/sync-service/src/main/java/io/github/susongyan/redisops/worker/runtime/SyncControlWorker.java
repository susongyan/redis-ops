package io.github.susongyan.redisops.worker.runtime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

@Component
@ConditionalOnProperty(name = "sync.engine.enabled", havingValue = "true", matchIfMissing = true)
public class SyncControlWorker {
    private static final Logger log = LoggerFactory.getLogger(SyncControlWorker.class);
    private static final List<String> TYPES = List.of("SYNC_PRECHECK", "SYNC_START", "SYNC_PAUSE", "SYNC_RESUME",
            "SYNC_RESTART_FULL", "SYNC_FINISH", "SYNC_CANCEL", "SYNC_RATE_LIMIT");
    private final WorkerControlJobPort jobs;
    private final NativeSyncCoordinator coordinator;
    private final WorkerIdentity identity;
    private final long assignmentStaleSeconds;
    private final String owner;
    public SyncControlWorker(WorkerControlJobPort jobs, NativeSyncCoordinator coordinator, WorkerIdentity identity,
            @org.springframework.beans.factory.annotation.Value("${sync.engine.assignment-stale-seconds:60}") long assignmentStaleSeconds) {
        this.jobs = jobs;
        this.coordinator = coordinator;
        this.identity = identity;
        this.assignmentStaleSeconds = assignmentStaleSeconds;
        this.owner = coordinator.instanceId() + ":control:" + UUID.randomUUID();
    }
    @Scheduled(fixedDelayString = "${sync.engine.poll-interval-ms:500}")
    public void poll() {
        for (String type : TYPES)
            claim(type).ifPresent(this::execute);
    }
    private java.util.Optional<WorkerControlJob> claim(String type) {
        String claimOwner = owner + ":" + type;
        return switch (type) {
            case "SYNC_PRECHECK", "SYNC_START" ->
                jobs.claim(type, claimOwner, Duration.ofSeconds(30), identity.instanceName(),
                        assignmentStaleSeconds);
            // These actions must stay claimable after the runtime lease was released (runner gone or
            // an earlier attempt failed and left lease_owner NULL) — otherwise the retry job is
            // frozen forever and e.g. a STOPPING task can never leave that state again.
            case "SYNC_RESUME", "SYNC_RESTART_FULL", "SYNC_CANCEL", "SYNC_FINISH" ->
                jobs.claimForRuntime(type, claimOwner, coordinator.instanceId(), Duration.ofSeconds(30), true);
            default ->
                jobs.claimForRuntime(type, claimOwner, coordinator.instanceId(), Duration.ofSeconds(30), false);
        };
    }
    private void execute(WorkerControlJob job) {
        String lease = job.leaseOwner();
        try {
            switch (job.type()) {
                case "SYNC_PRECHECK" -> coordinator.precheck(job.taskId());
                case "SYNC_START" -> coordinator.start(job.taskId());
                case "SYNC_PAUSE" -> coordinator.pause(job.taskId());
                case "SYNC_RESUME" -> coordinator.resume(job.taskId());
                case "SYNC_RESTART_FULL" -> coordinator.restartFull(job.taskId());
                case "SYNC_FINISH" -> coordinator.finish(job.taskId());
                case "SYNC_CANCEL" -> coordinator.cancel(job.taskId());
                case "SYNC_RATE_LIMIT" -> coordinator.limits(job.taskId());
                default -> throw new IllegalArgumentException("unsupported sync control job: " + job.type());
            }
            jobs.complete(job.id(), lease);
        } catch (RuntimeException error) {
            // The failure reason also lands in the async_job row via retryOrFail, but the worker
            // runtime package is otherwise log-silent — this line is the only ELK trace for
            // control-action failures (start/resume/finish/cancel/...), so keep it ERROR + stack.
            log.error("sync control job {} for task {} failed; retryOrFail jobId={}", job.type(), job.taskId(),
                    job.id(), error);
            jobs.retryOrFail(job.id(), lease, safe(error));
        }
    }
    private static String safe(Throwable error) {
        String x = error.getMessage();
        if (x == null)
            x = error.getClass().getSimpleName();
        return x.substring(0, Math.min(x.length(), 1000));
    }
}
