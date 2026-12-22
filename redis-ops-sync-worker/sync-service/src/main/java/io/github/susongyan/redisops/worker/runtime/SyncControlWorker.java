package io.github.susongyan.redisops.worker.runtime;

import jakarta.annotation.PreDestroy;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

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
    private final Duration controlLease;
    private final ExecutorService background = Executors.newVirtualThreadPerTaskExecutor();
    private final Set<Long> executing = ConcurrentHashMap.newKeySet();
    private final Set<FutureTask<Void>> prechecks = ConcurrentHashMap.newKeySet();
    private final int precheckConcurrency;

    @Autowired
    public SyncControlWorker(WorkerControlJobPort jobs, NativeSyncCoordinator coordinator, WorkerIdentity identity,
            @Value("${sync.engine.assignment-stale-seconds:60}") long assignmentStaleSeconds,
            @Value("${sync.engine.capacity-defer-seconds:5}") long capacityDeferSeconds,
            @Value("${sync.engine.control-lease-seconds:30}") long controlLeaseSeconds,
            @Value("${sync.engine.precheck-concurrency:1}") int precheckConcurrency) {
        if (precheckConcurrency < 1)
            throw new IllegalArgumentException("precheck-concurrency must be positive");
        this.precheckConcurrency = precheckConcurrency;
        if (controlLeaseSeconds <= 0)
            throw new IllegalArgumentException("control-lease-seconds must be positive");
        this.controlLease = Duration.ofSeconds(controlLeaseSeconds);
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

    SyncControlWorker(WorkerControlJobPort jobs, NativeSyncCoordinator coordinator, WorkerIdentity identity,
            long assignmentStaleSeconds, long capacityDeferSeconds) {
        this(jobs, coordinator, identity, assignmentStaleSeconds, capacityDeferSeconds, 30);
    }

    SyncControlWorker(WorkerControlJobPort jobs, NativeSyncCoordinator coordinator, WorkerIdentity identity,
            long assignmentStaleSeconds, long capacityDeferSeconds, long controlLeaseSeconds) {
        this(jobs, coordinator, identity, assignmentStaleSeconds, capacityDeferSeconds, controlLeaseSeconds, 1);
    }

    @PreDestroy
    void stop() {
        background.shutdown();
        prechecks.forEach(scan -> scan.cancel(true));
        // Keep renewing jobs through their existing settlement paths, including a FLUSH already in flight.
        background.close();
    }

    @Scheduled(fixedDelayString = "${sync.engine.poll-interval-ms:500}")
    public void poll() {
        for (String type : TYPES) {
            if (background.isShutdown())
                return;
            try {
                // Fixed-delay polls never overlap. Do not take work away from other workers
                // just to put it into a local waiting queue.
                if ("SYNC_PRECHECK".equals(type) && prechecks.size() >= precheckConcurrency)
                    continue;
                claim(type).ifPresent(this::dispatch);
            } catch (RuntimeException error) {
                log.warn("sync control poll for {} failed; continuing remaining action types: {}", type, safe(error));
            }
        }
    }

    private void dispatch(WorkerControlJob job) {
        if (!executing.add(job.taskId())) {
            // Keep work in MySQL until this task's earlier local action settles. As with immediate
            // handover, defer for the shortest supported interval without consuming an attempt.
            jobs.defer(job.id(), job.leaseOwner(), Duration.ofSeconds(1), "another control action is in progress");
            return;
        }
        Runnable action = () -> {
            try {
                execute(job);
            } catch (RuntimeException error) {
                log.warn("Could not settle {} job {} for task {}: {}", job.type(), job.id(), job.taskId(), safe(error));
            } finally {
                executing.remove(job.taskId());
            }
        };
        try {
            switch (job.type()) {
                case "SYNC_PRECHECK" -> {
                    var scan = new FutureTask<Void>(action, null) {
                        @Override
                        protected void done() {
                            prechecks.remove(this);
                        }
                    };
                    prechecks.add(scan);
                    try {
                        background.execute(scan);
                    } catch (RejectedExecutionException stopping) {
                        prechecks.remove(scan);
                        throw stopping;
                    }
                }
                case "SYNC_START", "SYNC_RESTART_FULL" -> background.execute(action);
                default -> action.run();
            }
        } catch (RejectedExecutionException stopping) {
            executing.remove(job.taskId());
            jobs.defer(job.id(), job.leaseOwner(), Duration.ofSeconds(1), "worker is stopping");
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
                jobs.claim(type, claimOwner, controlLease, identity.instanceName(),
                        assignmentStaleSeconds, true);
            // When at capacity, only claim START jobs explicitly assigned to this worker (to record
            // WAITING_FOR_SLOT or fail expired prechecks) without stealing unassigned or
            // dead-assignee starts from free workers (ADR-050).
            case "SYNC_START" ->
                jobs.claim(type, claimOwner, controlLease, identity.instanceName(),
                        assignmentStaleSeconds, hasFreeSlot);
            // When at capacity, only claim RESUME/RESTART_FULL for tasks this worker still leases
            // (PAUSED resumes in place; local zombies wait up to slot-handover-seconds then drop
            // their lease). Once released, a full worker will not re-claim the unowned job.
            case "SYNC_RESUME", "SYNC_RESTART_FULL" ->
                jobs.claimForRuntime(type, claimOwner, coordinator.instanceId(), controlLease, hasFreeSlot);
            // These controls never start a runner. After lease expiry PAUSE can only record
            // an unconfirmed pause, not assume that the previous owner drained (ADR-071).
            case "SYNC_CANCEL", "SYNC_FINISH", "SYNC_RATE_LIMIT", "SYNC_PAUSE" ->
                jobs.claimForRuntime(type, claimOwner, coordinator.instanceId(), controlLease, true);
            default ->
                jobs.claimForRuntime(type, claimOwner, coordinator.instanceId(), controlLease, false);
        };
    }

    private void execute(WorkerControlJob job) {
        long started = System.nanoTime();
        String outcome = "ERROR";
        String lease = job.leaseOwner();
        Thread renewal = Thread.ofVirtual().name("sync-control-lease-" + job.id()).start(() -> renew(job));
        try {
            switch (job.type()) {
                case "SYNC_PRECHECK" -> {
                    coordinator.precheck(job);
                    outcome = "RETURNED";
                    return; // finishPrecheck closes the job in the report transaction.
                }
                case "SYNC_START" -> coordinator.start(job.taskId(), job.fullSyncEpoch());
                case "SYNC_PAUSE" -> {
                    coordinator.pause(job);
                    outcome = "RETURNED";
                    return; // finishPause closes the job in the transition transaction.
                }
                case "SYNC_RESUME" -> coordinator.resume(job.taskId());
                case "SYNC_RESTART_FULL" -> coordinator.restartFull(job.taskId(), job.fullSyncEpoch());
                case "SYNC_FINISH" -> coordinator.finish(job.taskId());
                case "SYNC_CANCEL" -> coordinator.cancel(job.taskId());
                case "SYNC_RATE_LIMIT" -> coordinator.limits(job.taskId());
                default -> throw new IllegalArgumentException("unsupported sync control job: " + job.type());
            }
            jobs.complete(job.id(), lease);
            outcome = "RETURNED";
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
            outcome = "DEFERRED_CAPACITY";
        } catch (SyncRuntimeLeasedException leased) {
            String detail = safe(leased);
            log.info("sync control job {} for task {} deferred {}s (runtime leased elsewhere): jobId={} reason={}",
                    job.type(), job.taskId(), capacityDeferSeconds, job.id(), detail);
            jobs.defer(job.id(), lease, Duration.ofSeconds(capacityDeferSeconds), detail);
            coordinator.recordWaitEventThrottled(job.taskId(), "WAITING_FOR_LEASE", detail);
            outcome = "DEFERRED_LEASE";
        } catch (RuntimeException error) {
            // The failure reason also lands in the async_job row via retryOrFail, but the worker
            // runtime package is otherwise log-silent — this line is the only ELK trace for
            // control-action failures (start/resume/finish/cancel/...), so keep it ERROR + stack.
            String detail = safe(error);
            log.error("sync control job {} for task {} failed; retryOrFail jobId={}", job.type(), job.taskId(),
                    job.id(), error);
            boolean exhausted = jobs.retryOrFail(job.id(), lease, detail);
            outcome = exhausted ? "FAILED" : "RETRY";
            if (exhausted && BRING_UP_TYPES.contains(job.type()))
                coordinator.recordControlJobExhausted(job.taskId(), job.type(), detail);
        } finally {
            renewal.interrupt();
            // A normal return can also be a failed precheck verdict or a stale request.
            log.info("SYNC_CONTROL taskId={} jobId={} action={} attempt={} ageMs={} dueMs={} executeMs={} outcome={}",
                    job.taskId(), job.id(), job.type(), job.attempt(), job.ageMs(), job.dueMs(),
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started), outcome);
        }
    }

    private void renew(WorkerControlJob job) {
        Duration interval = controlLease.dividedBy(3);
        while (!Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(interval);
                if (!jobs.renew(job.id(), job.leaseOwner(), controlLease))
                    return;
            } catch (InterruptedException stopped) {
                return;
            } catch (RuntimeException error) {
                // The next attempt must still match a live token. Publication and runtime
                // operations each check their own authority even when the database is down.
                log.warn("Could not renew sync control job {} for task {}: {}", job.id(), job.taskId(), safe(error));
            }
        }
    }
    /** The failure's cause chain, outer message first, for the job row (ADR-041 §2). */
    private static String safe(Throwable error) {
        return FailureDetail.describe(error);
    }
}
