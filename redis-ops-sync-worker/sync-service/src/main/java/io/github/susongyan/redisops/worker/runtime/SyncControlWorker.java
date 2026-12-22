package io.github.susongyan.redisops.worker.runtime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;

@Component
@ConditionalOnProperty(name = "sync.engine.enabled", havingValue = "true", matchIfMissing = true)
public class SyncControlWorker {
    private static final Logger log = LoggerFactory.getLogger(SyncControlWorker.class);
    private static final List<String> TYPES = List.of("SYNC_PRECHECK", "SYNC_START", "SYNC_PAUSE", "SYNC_RESUME",
            "SYNC_RESTART_FULL", "SYNC_FINISH", "SYNC_CANCEL", "SYNC_RATE_LIMIT");
    private static final Set<String> BRING_UP_TYPES = Set.of("SYNC_PRECHECK", "SYNC_START", "SYNC_RESUME",
            "SYNC_RESTART_FULL");
    private final WorkerControlJobPort jobs;
    private final NativeSyncCoordinator coordinator;
    private final WorkerIdentity identity;
    private final long assignmentStaleSeconds;
    private final long capacityDeferSeconds;

    @Autowired
    public SyncControlWorker(WorkerControlJobPort jobs, NativeSyncCoordinator coordinator, WorkerIdentity identity,
            @Value("${sync.engine.assignment-stale-seconds:60}") long assignmentStaleSeconds,
            @Value("${sync.engine.capacity-defer-seconds:5}") long capacityDeferSeconds) {
        this.jobs = jobs;
        this.coordinator = coordinator;
        this.identity = identity;
        this.assignmentStaleSeconds = assignmentStaleSeconds;
        this.capacityDeferSeconds = Math.max(1L, capacityDeferSeconds);
    }

    SyncControlWorker(WorkerControlJobPort jobs, NativeSyncCoordinator coordinator, WorkerIdentity identity,
            long assignmentStaleSeconds) {
        this(jobs, coordinator, identity, assignmentStaleSeconds, 5);
    }

    @Scheduled(fixedDelayString = "${sync.engine.poll-interval-ms:500}")
    public void poll() {
        for (String type : TYPES) {
            try {
                claim(type).ifPresent(this::execute);
            } catch (RuntimeException error) {
                log.warn("sync control poll for {} failed; continuing remaining action types: {}", type, safe(error));
            }
        }
    }

    private java.util.Optional<WorkerControlJob> claim(String type) {
        // findClaimed identifies the row by owner alone. An earlier job can still be RUNNING if
        // its acknowledgement failed, so only the runtime owner may be shared across polls.
        // The independent token must fit async_job.lease_owner even for long instance names.
        String claimOwner = "control:" + UUID.randomUUID() + ":" + type;
        boolean hasFreeSlot = !coordinator.isAtCapacity();
        return switch (type) {
            // Precheck does not occupy a sync concurrency slot.
            case "SYNC_PRECHECK" ->
                jobs.claim(type, claimOwner, Duration.ofSeconds(30), identity.instanceName(),
                        assignmentStaleSeconds, true);
            // When at capacity, only claim START jobs explicitly assigned to this worker (to record
            // WAITING_FOR_SLOT or fail expired prechecks) without stealing unassigned or
            // dead-assignee starts from free workers (ADR-050).
            case "SYNC_START" ->
                jobs.claim(type, claimOwner, Duration.ofSeconds(30), identity.instanceName(),
                        assignmentStaleSeconds, hasFreeSlot);
            // When at capacity, only claim RESUME/RESTART_FULL for tasks this worker still leases
            // (PAUSED resumes in place; local zombies wait up to slot-handover-seconds then drop
            // their lease). Once released, a full worker will not re-claim the unowned job.
            case "SYNC_RESUME", "SYNC_RESTART_FULL" ->
                jobs.claimForRuntime(type, claimOwner, coordinator.instanceId(), Duration.ofSeconds(30), hasFreeSlot);
            // Stop/cancel/rate-limit never consume a new slot and must stay claimable after the
            // runtime lease was released or expired (ADR-050).
            case "SYNC_CANCEL", "SYNC_FINISH", "SYNC_RATE_LIMIT" ->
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
                case "SYNC_START" -> coordinator.start(job.taskId(), job.fullSyncEpoch());
                case "SYNC_PAUSE" -> coordinator.pause(job.taskId());
                case "SYNC_RESUME" -> coordinator.resume(job.taskId());
                case "SYNC_RESTART_FULL" -> coordinator.restartFull(job.taskId(), job.fullSyncEpoch());
                case "SYNC_FINISH" -> coordinator.finish(job.taskId());
                case "SYNC_CANCEL" -> coordinator.cancel(job.taskId());
                case "SYNC_RATE_LIMIT" -> coordinator.limits(job.taskId());
                default -> throw new IllegalArgumentException("unsupported sync control job: " + job.type());
            }
            jobs.complete(job.id(), lease);
        } catch (SyncCapacityException capacity) {
            long delaySeconds = capacity.suggestedDelaySeconds() > 0
                    ? capacity.suggestedDelaySeconds()
                    : capacityDeferSeconds;
            String detail = safe(capacity);
            log.info("sync control job {} for task {} deferred {}s (worker at capacity): jobId={} reason={}",
                    job.type(), job.taskId(), delaySeconds, job.id(), detail);
            jobs.defer(job.id(), lease, Duration.ofSeconds(delaySeconds), detail);
            if (capacity.suggestedDelaySeconds() <= 0)
                coordinator.recordWaitEventThrottled(job.taskId(), "WAITING_FOR_SLOT", detail);
        } catch (SyncRuntimeLeasedException leased) {
            String detail = safe(leased);
            log.info("sync control job {} for task {} deferred {}s (runtime leased elsewhere): jobId={} reason={}",
                    job.type(), job.taskId(), capacityDeferSeconds, job.id(), detail);
            jobs.defer(job.id(), lease, Duration.ofSeconds(capacityDeferSeconds), detail);
            coordinator.recordWaitEventThrottled(job.taskId(), "WAITING_FOR_LEASE", detail);
        } catch (RuntimeException error) {
            // The failure reason also lands in the async_job row via retryOrFail, but the worker
            // runtime package is otherwise log-silent — this line is the only ELK trace for
            // control-action failures (start/resume/finish/cancel/...), so keep it ERROR + stack.
            String detail = safe(error);
            log.error("sync control job {} for task {} failed; retryOrFail jobId={}", job.type(), job.taskId(),
                    job.id(), error);
            boolean exhausted = jobs.retryOrFail(job.id(), lease, detail);
            if (exhausted && BRING_UP_TYPES.contains(job.type()))
                coordinator.recordControlJobExhausted(job.taskId(), job.type(), detail);
        }
    }
    /** The failure's cause chain, outer message first, for the job row (ADR-041 §2). */
    private static String safe(Throwable error) {
        return FailureDetail.describe(error);
    }
}
