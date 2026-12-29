package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.domain.WorkerSyncPrecheckReport;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class NativeSyncCoordinator {
    private static final Logger log = LoggerFactory.getLogger(NativeSyncCoordinator.class);
    private static final Duration WAIT_EVENT_COOLDOWN = Duration.ofSeconds(60);
    private final WorkerSyncStatePort service;
    private final SyncPrecheckExecutor prechecks;
    private final TargetResetter resetter;
    private final NativeSyncRunnerManager runners;
    private final SyncReservedKeyJanitor janitor;
    private final String instanceId;
    private final long leaseSeconds;
    private final long slotHandoverSeconds;
    private final Clock clock;
    private final Map<Long, Instant> slotWaitSince = new ConcurrentHashMap<>();
    private final Map<String, Instant> waitEventAt = new ConcurrentHashMap<>();

    @Autowired
    public NativeSyncCoordinator(WorkerSyncStatePort service, SyncPrecheckExecutor prechecks, TargetResetter resetter,
            NativeSyncRunnerManager runners, SyncReservedKeyJanitor janitor,
            WorkerIdentity identity,
            @Value("${sync.engine.lease-seconds:60}") long leaseSeconds,
            @Value("${sync.engine.slot-handover-seconds:300}") long slotHandoverSeconds) {
        this(service, prechecks, resetter, runners, janitor, identity.runtimeOwner(), leaseSeconds, slotHandoverSeconds,
                Clock.systemUTC());
    }

    public NativeSyncCoordinator(WorkerSyncStatePort service, SyncPrecheckExecutor prechecks, TargetResetter resetter,
            NativeSyncRunnerManager runners, SyncReservedKeyJanitor janitor, String instanceId, long leaseSeconds) {
        this(service, prechecks, resetter, runners, janitor, instanceId, leaseSeconds, 300, Clock.systemUTC());
    }

    NativeSyncCoordinator(WorkerSyncStatePort service, SyncPrecheckExecutor prechecks, TargetResetter resetter,
            NativeSyncRunnerManager runners, SyncReservedKeyJanitor janitor, String instanceId, long leaseSeconds,
            long slotHandoverSeconds, Clock clock) {
        this.service = service;
        this.prechecks = prechecks;
        this.resetter = resetter;
        this.runners = runners;
        this.janitor = janitor;
        this.instanceId = instanceId;
        this.leaseSeconds = leaseSeconds;
        this.slotHandoverSeconds = slotHandoverSeconds;
        this.clock = clock;
    }

    public boolean isAtCapacity() {
        return runners.atCapacity();
    }

    public void precheck(WorkerControlJob job) {
        WorkerSyncPrecheckReport report = null;
        if (service.precheckCurrent(job)) {
            WorkerSyncTask task = service.get(job.taskId());
            if (task.status() == SyncContractStatus.CHECKING) {
                try {
                    report = prechecks.execute(task, () -> service.precheckCurrent(job));
                } catch (java.util.concurrent.CancellationException stale) {
                    // finishPrecheck rechecks the token and only retires requests we still own.
                    log.info("Precheck {} for task {} stopped before publication", job.id(), job.taskId());
                }
            }
        }
        service.finishPrecheck(job, report, "sync:" + instanceId);
    }
    public void start(WorkerControlJob job) {
        long taskId = job.taskId();
        String commandEpoch = job.fullSyncEpoch();
        WorkerSyncTask task = service.get(taskId);
        if (commandEpoch == null || commandEpoch.isBlank() || !commandEpoch.equals(task.fullSyncEpoch()))
            return;
        startFresh(task, job);
    }
    /**
     * Brings a STARTING task up as a fresh full sync: the path of its START job and, once that job
     * is gone, of the recovery scan that picks the task up.
     */
    private void startFresh(WorkerSyncTask task, WorkerControlJob job) {
        long taskId = task.id();
        if (task.status() != SyncContractStatus.STARTING)
            throw new IllegalStateException("sync task must be STARTING");
        if (!startAction(task))
            return;
        slotWaitSince.remove(taskId);
        String runtimeId;
        try {
            // The runner of this very start is still being brought up here (redelivered job).
            if (runners.resumableInPlace(taskId))
                return;
            // A deferred START job must not launch (or FLUSH the target) after its precheck report
            // has expired (ADR-050).
            if (service.isPrecheckExpired(taskId)) {
                IllegalStateException expired = new IllegalStateException(
                        "precheck report expired before sync task could start");
                failFreshIfCurrent(task, job, expired, "sync precheck expired");
                return;
            }
            // The task ran before and ended BLOCKED/FAILED. Every platform start carries a new full
            // sync epoch that supersedes that attempt, and its runner is torn down but stays managed
            // and keeps renewing the runtime lease. Recovery is no way back either -
            // the target fence of the old attempt rejects the new epoch - so drop the zombie and
            // begin a fresh full sync, exactly like restartFull().
            runners.discardTornDown(taskId, "superseded by a new start");
            runtimeId = job == null
                    ? runners.prepareStartingRecovery(task, instanceId, leaseSeconds)
                    : runners.prepare(task, instanceId, leaseSeconds, job);
        } catch (SyncCapacityException | SyncRuntimeLeasedException deferred) {
            throw deferred;
        } catch (RuntimeException error) {
            failFreshIfCurrent(task, job, error, "sync runner failed");
            throw error;
        }
        startPrepared(task, runtimeId, "target reset completed; starting replication runner");
    }

    public void pause(WorkerControlJob job) {
        String runtimeId = runners.managedRuntimeId(job.taskId());
        if (runtimeId != null && service.pauseCurrent(job, runtimeId, instanceId)) {
            try {
                runners.pause(job.taskId(), runtimeId);
            } catch (SyncBlockedException unconfirmed) {
                // A failed pause retired the exact runner. The transaction rechecks the
                // latest job and lease absence before recording BLOCKED (ADR-071/087).
                service.finishPause(job, null, instanceId);
                return;
            }
            service.finishPause(job, runtimeId, instanceId);
        } else {
            // Never prepare a replacement to process PAUSE. Only the original runner can
            // confirm it, and a live foreign lease still defers settlement (ADR-071).
            service.finishPause(job, null, instanceId);
        }
    }

    public void resume(WorkerControlJob job) {
        long taskId = job.taskId();
        WorkerSyncTask task = service.get(taskId);
        if (task.status() != SyncContractStatus.RESUMING) {
            slotWaitSince.remove(taskId);
            return;
        }
        // A queued SYNC_RESUME sitting ahead of a SYNC_RESTART_FULL must step aside instead of
        // racing it or failing the task (ADR-050).
        if ("RESTART_FULL".equals(task.desiredAction())) {
            slotWaitSince.remove(taskId);
            return;
        }
        boolean preparedHere = false;
        boolean preparingColdResume = false;
        try {
            if (task.fullSyncEpoch() == null || task.fullSyncEpoch().isBlank()
                    || "BLOCKED_REQUIRES_FULL_RESYNC".equals(task.blockedReason())
                    || "BLOCKED_CLUSTER_TOPOLOGY_CHANGED".equals(task.blockedReason())) {
                service.engineTransition(taskId, task.version(), SyncContractStatus.BLOCKED, null,
                        "BLOCKED_REQUIRES_FULL_RESYNC", "manual full restart required",
                        "resume denied without a valid incremental baseline", "sync:" + instanceId);
                return;
            }
            boolean alreadyResumable = runners.resumableInPlace(taskId);
            // Prepare before mutating the task row so capacity backpressure or a competing recovery
            // takeover never leaves the task in INCR_SYNCING with no runner (ADR-050).
            preparingColdResume = !alreadyResumable;
            runners.prepareForResume(task, instanceId, leaseSeconds, job);
            preparingColdResume = false;
            preparedHere = !alreadyResumable;
            slotWaitSince.remove(taskId);
            WorkerSyncTask current = service.get(taskId);
            if (current.status() != SyncContractStatus.RESUMING || "RESTART_FULL".equals(current.desiredAction())) {
                if (preparedHere)
                    runners.abort(taskId, new IllegalStateException(
                            "task left RESUMING during resume preparation: " + current.status()));
                return;
            }
            // Progress rows are observational. Only a still-running full import may be resumed in place.
            service.engineTransition(taskId, current.version(),
                    alreadyResumable && runners.pausedDuringFull(taskId)
                            ? SyncContractStatus.FULL_SYNCING
                            : SyncContractStatus.INCR_SYNCING,
                    current.lastRpoSeconds(), null, null, "resuming sync runner", "sync:" + instanceId);
            runners.resumePrepared(taskId);
        } catch (SyncCapacityException capacity) {
            throw maybeHandOverZombieForResume(taskId, capacity);
        } catch (SyncRuntimeLeasedException leased) {
            // Losing a dispatch before acquiring a runtime may leave no lease for the recovery
            // scan to discover. Keep the command pending until the resume has really moved on.
            slotWaitSince.remove(taskId);
            WorkerSyncTask current = service.get(taskId);
            if (current.status() == SyncContractStatus.RESUMING && !"RESTART_FULL".equals(current.desiredAction()))
                throw leased;
            log.info("Sync task {} resume skipped: runtime is already leased by another worker", taskId);
        } catch (RuntimeException error) {
            slotWaitSince.remove(taskId);
            if (preparingColdResume && (error instanceof RespProtocolException
                    || error instanceof UncheckedIOException || error instanceof SyncBlockedException)) {
                // The manager closed its uninstalled candidate. Never abort a concurrent owner
                // or fail the task and purge its cursor merely because discovery failed.
                String reason = error instanceof SyncBlockedException blocked
                        ? blocked.reason()
                        : "BLOCKED_RESUME_PRECHECK";
                service.blockPendingResume(taskId, task.version(), instanceId, job, reason,
                        "incremental resume preparation blocked: " + error.getClass().getSimpleName());
                return;
            }
            runners.abort(taskId, error);
            failIfPossible(taskId, error, "sync runner failed");
            throw error;
        }
    }
    public void restartFull(WorkerControlJob job) {
        long taskId = job.taskId();
        String commandEpoch = job.fullSyncEpoch();
        WorkerSyncTask task = service.get(taskId);
        if (commandEpoch == null || commandEpoch.isBlank() || !commandEpoch.equals(task.fullSyncEpoch()))
            return;
        if (task.status() != SyncContractStatus.RESUMING)
            throw new IllegalStateException("sync task must be RESUMING to restart full sync");
        if (!"RESTART_FULL".equals(task.desiredAction()))
            return;
        slotWaitSince.remove(taskId);
        // Reject a legacy command already in the queue at upgrade as well as new submissions.
        service.failPendingStartup(taskId, task.version(), instanceId, job,
                "manual precheck and START required", "RESTART_FULL disabled; repeat precheck and confirm a new epoch");
    }

    private static boolean sameTarget(WorkerSyncTask expected, WorkerSyncTask current) {
        return Objects.equals(expected.fullSyncEpoch(), current.fullSyncEpoch())
                && expected.targetClusterId() == current.targetClusterId() && expected.targetDb() == current.targetDb()
                && expected.resetMode().equals(current.resetMode());
    }

    private static boolean startAction(WorkerSyncTask current) {
        // Older platforms rewrote desired_action on a limits edit. STARTING is unambiguous,
        // but RESUMING also covers a normal resume, which must never authorize a new reset.
        return "START".equals(current.desiredAction()) || "RATE_LIMIT".equals(current.desiredAction());
    }

    private static boolean freshIntent(WorkerSyncTask expected, WorkerSyncTask current) {
        return current.status() == expected.status() && sameTarget(expected, current)
                && (current.status() == SyncContractStatus.STARTING
                        ? startAction(current)
                        : current.status() == SyncContractStatus.RESUMING
                                && "RESTART_FULL".equals(current.desiredAction()));
    }

    /** The live owner already recorded FAILED and the event in the registration transaction. */
    private static final class FlushAlreadyStarted extends IllegalStateException {
        FlushAlreadyStarted() {
            super(WorkerSyncStatePort.FLUSH_OUTCOME_UNKNOWN);
        }
    }

    private static final class ExpiredPrecheck extends IllegalStateException {
        ExpiredPrecheck() {
            super("precheck report expired during sync preparation");
        }
    }

    private void startPrepared(WorkerSyncTask task, String runtimeId, String message) {
        long taskId = task.id();
        boolean published = false;
        try {
            WorkerSyncTask current = service.get(taskId);
            if (!freshIntent(task, current)) {
                runners.abortPrepared(taskId, runtimeId,
                        new IllegalStateException("start intent changed during prepare"));
                return;
            }
            runners.assertPreparedLease(taskId, runtimeId);
            if (task.status() == SyncContractStatus.STARTING && service.isPrecheckExpired(taskId)) {
                throw new ExpiredPrecheck();
            }
            resetTarget(current, new Runnable() {
                private boolean registered;

                @Override
                public void run() {
                    // One registration for the whole walk, after the first successful DBSIZE (ADR-066).
                    if (!registered) {
                        runners.assertPreparedLease(taskId, runtimeId);
                        if (!service.beginTargetFlush(task, runtimeId, instanceId))
                            throw new FlushAlreadyStarted();
                        registered = true;
                    }
                    // The registration or the next master's connection may have waited.
                    if (!freshIntent(task, service.get(taskId)))
                        throw new IllegalStateException("start intent changed before target flush");
                    runners.assertPreparedLease(taskId, runtimeId);
                }
            });
            current = service.get(taskId);
            if (!freshIntent(task, current)) {
                runners.abortPrepared(taskId, runtimeId,
                        new IllegalStateException("start intent changed during reset"));
                return;
            }
            runners.assertPreparedLease(taskId, runtimeId);
            // Publish before starting channels: a runner may report its phase synchronously.
            service.startupTransition(taskId, current.version(), SyncContractStatus.FULL_SYNCING, runtimeId,
                    instanceId, null, message);
            published = true;
            runners.start(taskId, runtimeId);
        } catch (FlushAlreadyStarted unknown) {
            runners.abortPrepared(taskId, runtimeId, unknown);
        } catch (SyncRuntimeLeasedException lost) {
            try {
                runners.abortPrepared(taskId, runtimeId, lost);
            } catch (RuntimeException cleanup) {
                lost.addSuppressed(cleanup);
            }
            throw lost;
        } catch (RuntimeException error) {
            // Never fall back to a task-only failure after a claim. A takeover can hold the
            // same task version even after the old reset's connection has timed out.
            try {
                WorkerSyncTask current = service.get(taskId);
                if (published) {
                    if (current.status() == SyncContractStatus.FULL_SYNCING && sameTarget(task, current))
                        failStartup(current, runtimeId, error, "sync runner failed");
                } else if (!freshIntent(task, current)) {
                    return;
                } else if (error instanceof ExpiredPrecheck) {
                    failStartup(current, runtimeId, error, "sync precheck expired");
                    return;
                } else {
                    failStartup(current, runtimeId, error, "sync runner failed");
                }
                throw error;
            } finally {
                runners.abortPrepared(taskId, runtimeId, error);
            }
        }
    }

    private void failFreshIfCurrent(WorkerSyncTask expected, WorkerControlJob job, RuntimeException error,
            String message) {
        WorkerSyncTask current = service.get(expected.id());
        if (!freshIntent(expected, current))
            return;
        service.failPendingStartup(current.id(), current.version(), instanceId, job,
                FailureDetail.lastError(current.status().name(), error),
                FailureDetail.event(message + " (" + current.status() + "): ", error));
        startupFailed(current, error);
    }

    private void failStartup(WorkerSyncTask task, String runtimeId, RuntimeException error, String message) {
        service.startupTransition(task.id(), task.version(), SyncContractStatus.FAILED, runtimeId, instanceId,
                FailureDetail.lastError(task.status().name(), error),
                FailureDetail.event(message + " (" + task.status() + "): ", error));
        startupFailed(task, error);
    }

    private void startupFailed(WorkerSyncTask task, RuntimeException error) {
        log.error("Sync task {} failed in {}: {}", task.id(), task.status(), FailureDetail.describe(error), error);
        janitor.purgeIfTerminal(task.id());
    }

    public void recover(WorkerSyncTask task) {
        WorkerSyncTask current = service.get(task.id());
        if (!sameTarget(task, current))
            return;
        if (task.status() == SyncContractStatus.STARTING) {
            // Only reachable once the START job is gone (the recovery scan leaves a STARTING task
            // alone while that job is alive). No channel has started, but FLUSHDB may already
            // have run. The fresh path checks the durable marker before sending any reset.
            try {
                if (freshIntent(task, current))
                    startFresh(current, null);
            } catch (SyncCapacityException | SyncRuntimeLeasedException skipped) {
                log.debug("Sync task {} STARTING recovery skipped: {}", task.id(), safe(skipped));
            }
            return;
        }
        if (!recoverable(current) || runners.isManaged(task.id()))
            return;
        String runtimeId = null;
        try {
            runtimeId = runners.prepareRecovery(current, instanceId, leaseSeconds);
            current = service.get(task.id());
            if (!sameTarget(task, current) || !recoverable(current)) {
                runners.abortPrepared(task.id(), runtimeId, new IllegalStateException("recovery intent changed"));
                return;
            }
            runners.assertPreparedLease(task.id(), runtimeId);
            service.appendEngineEvent(task.id(), "LEASE_EXPIRED; automatic takeover claimed",
                    "sync:" + instanceId);
            if (current.status() != SyncContractStatus.RESUMING
                    && service.canTransitionTo(task.id(), SyncContractStatus.RESUMING))
                service.startupTransition(task.id(), current.version(), SyncContractStatus.RESUMING,
                        runtimeId, instanceId, null, "TAKEOVER_STARTED; target fence published");
            current = service.get(task.id());
            if (!sameTarget(task, current) || !recoverable(current)) {
                runners.abortPrepared(task.id(), runtimeId, new IllegalStateException("recovery intent changed"));
                return;
            }
            runners.resumePrepared(task.id(), runtimeId);
        } catch (SyncCapacityException | SyncRuntimeLeasedException skipped) {
            if (runtimeId != null)
                runners.abortRecovery(task.id(), runtimeId, skipped);
            // Benign race or backpressure on recovery scan: step aside without polluting events.
            log.debug("Sync task {} recovery skipped: {}", task.id(), safe(skipped));
        } catch (RuntimeException error) {
            // The task stays as it is so the next scan can take it over again (ADR-040); the
            // failed takeover is still logged and recorded as an event (ADR-041 §2).
            if (runtimeId != null)
                runners.abortRecovery(task.id(), runtimeId, error);
            log.error("Sync task {} recovery failed in {}: {}", task.id(), task.status(),
                    FailureDetail.describe(error), error);
            service.appendEngineEvent(task.id(),
                    FailureDetail.event("sync recovery failed (" + task.status() + "): ", error),
                    "sync:" + instanceId);
            throw error;
        }
    }

    private static boolean recoverable(WorkerSyncTask task) {
        return switch (task.status()) {
            case FULL_SYNCING, INCR_SYNCING, CAUGHT_UP -> true;
            case RESUMING -> !"RESTART_FULL".equals(task.desiredAction());
            default -> false;
        };
    }
    public void finish(long taskId) {
        slotWaitSince.remove(taskId);
        String runtimeId = runners.managedRuntimeId(taskId);
        WorkerSyncTask task = service.get(taskId);
        // Late or duplicate delivery after an earlier attempt already closed the task: ack quietly
        // instead of throwing "no active runner" on every retry. The purge still runs: the attempt
        // that closed the task may have died before it could clean its target keys.
        if (task.status() == SyncContractStatus.FINISHED || task.status() == SyncContractStatus.FAILED
                || task.status() == SyncContractStatus.CANCELLED) {
            janitor.purgeIfTerminal(taskId);
            return;
        }
        // A retry after BLOCKED may now refer to an entirely different running attempt.
        if (task.status() != SyncContractStatus.STOPPING)
            return;
        if (runtimeId == null) {
            if (service.runtime(taskId).filter(runtime -> runtime.leaseOwner() != null
                    && runtime.leaseUntil() != null && runtime.leaseUntil().isAfter(clock.instant())).isPresent())
                throw new SyncRuntimeLeasedException();
            // STOPPING is not picked up by the recovery scan. Never infer completion from a missing runner.
            blockFinish(task, new SyncBlockedException("BLOCKED_FINAL_OFFSET_UNCONFIRMED",
                    "no live runner could confirm the last received offset"));
            return;
        }
        try {
            runners.finish(taskId, runtimeId);
        } catch (SyncRuntimeLeasedException deferred) {
            throw deferred;
        } catch (RuntimeException error) {
            // The manager removes only the captured runner. Never abort a successor by task id.
            WorkerSyncTask current = service.get(taskId);
            if (current.status() != SyncContractStatus.STOPPING || !sameTarget(task, current))
                return;
            if (error instanceof SyncBlockedException blocked) {
                blockFinish(current, blocked);
                return;
            }
            failIfPossible(current, error, "received data drain failed");
            throw error;
        }
        WorkerSyncTask current = service.get(taskId);
        if (current.status() != SyncContractStatus.STOPPING || !sameTarget(task, current))
            return;
        service.engineTransition(taskId, current.version(), SyncContractStatus.FINISHED, current.lastRpoSeconds(),
                null, null, "target checkpoints confirmed through last received offsets", "sync:" + instanceId);
        janitor.purgeIfTerminal(taskId);
    }

    private void blockFinish(WorkerSyncTask task, SyncBlockedException error) {
        service.engineTransition(task.id(), task.version(), SyncContractStatus.BLOCKED, null, error.reason(),
                FailureDetail.lastError("STOPPING", error), FailureDetail.event("received data drain blocked: ", error),
                "sync:" + instanceId);
    }
    public void cancel(long taskId) {
        slotWaitSince.remove(taskId);
        // The platform marks the task CANCELLED before the job is even claimed, so the runner is
        // gone and the keys are stale as soon as cancel() returns, whatever the runner did.
        runners.cancel(taskId);
        janitor.purgeIfTerminal(taskId);
    }
    public void limits(long taskId) {
        // If no live runner is active on this worker (e.g. during zombie handover or after runner
        // teardown), the updated limits are already saved on sync_task and take effect on next prepare.
        if (!runners.resumableInPlace(taskId))
            return;
        runners.updateLimits(service.get(taskId));
    }

    private SyncCapacityException maybeHandOverZombieForResume(long taskId, SyncCapacityException capacity) {
        if (!runners.isManaged(taskId) || runners.resumableInPlace(taskId) || slotHandoverSeconds < 0)
            return capacity;
        Instant now = clock.instant();
        Instant since = slotWaitSince.computeIfAbsent(taskId, ignored -> now);
        long waitedSeconds = Duration.between(since, now).getSeconds();
        if (waitedSeconds >= slotHandoverSeconds) {
            slotWaitSince.remove(taskId);
            runners.discardTornDown(taskId, "releasing lease for slot handover to another worker");
            safeAppendEngineEvent(taskId,
                    "SLOT_HANDOVER_RELEASED worker=" + instanceId + " waitedSeconds=" + waitedSeconds);
            log.info("Sync task {} released local zombie lease after waiting {}s for a free slot",
                    taskId, waitedSeconds);
            return SyncCapacityException.immediateHandover(
                    "released local zombie lease for slot handover after " + waitedSeconds + "s");
        }
        return capacity;
    }

    void recordWaitEventThrottled(long taskId, String kind, String detail) {
        Instant now = clock.instant();
        String key = taskId + ":" + kind;
        Instant last = waitEventAt.get(key);
        if (last != null && Duration.between(last, now).compareTo(WAIT_EVENT_COOLDOWN) < 0)
            return;
        waitEventAt.put(key, now);
        if (waitEventAt.size() > 1024)
            waitEventAt.entrySet()
                    .removeIf(entry -> Duration.between(entry.getValue(), now).compareTo(WAIT_EVENT_COOLDOWN) >= 0);
        safeAppendEngineEvent(taskId, kind + " worker=" + instanceId + " detail=" + detail);
    }

    void recordControlJobExhausted(long taskId, String jobType, String errorSummary) {
        safeAppendEngineEvent(taskId, "CONTROL_JOB_EXHAUSTED jobType=" + jobType + " error=" + errorSummary);
    }

    private void safeAppendEngineEvent(long taskId, String message) {
        try {
            service.appendEngineEvent(taskId, message, "sync:" + instanceId);
        } catch (RuntimeException error) {
            log.warn("Sync task {} could not append engine event ({}): {}", taskId, message, safe(error));
        }
    }
    private void resetTarget(WorkerSyncTask task, Runnable checkLease) {
        long start = System.nanoTime();
        long taskId = task.id();
        if (task.flushTarget()) {
            List<TargetResetter.ResetResult> resetResults = new ArrayList<>();
            resetter.flush(task.targetClusterId(), task.targetDb(), checkLease, result -> {
                resetResults.add(result);
                service.appendEngineEvent(taskId,
                        "TARGET_FLUSH endpoint=" + result.endpoint() + " db=" + result.database()
                                + " result=" + (result.success() ? "SUCCESS" : "FAILED")
                                + (result.error() == null ? "" : " error=" + result.error()),
                        "sync:" + instanceId);
            });
            if (resetResults.isEmpty())
                throw new IllegalStateException(
                        "target flush produced no node results for cluster " + task.targetClusterId());
            List<TargetResetter.ResetResult> failed = resetResults.stream().filter(result -> !result.success())
                    .toList();
            if (!failed.isEmpty())
                // Every endpoint with its reason, for the task's last_error (ADR-041 §2).
                throw new IllegalStateException("one or more target Redis nodes failed to flush: "
                        + failed.stream().map(result -> result.endpoint() + " db=" + result.database() + ": "
                                + result.error()).collect(java.util.stream.Collectors.joining("; ")));
        } else {
            service.appendEngineEvent(taskId,
                    "TARGET_RESET_SKIPPED mode=PRESERVE; pre-existing target keys are kept and keys deleted on "
                            + "the source before this task started will remain on the target",
                    "sync:" + instanceId);
        }
        log.info("SYNC_TARGET_RESET taskId={} flush={} elapsedMs={}", taskId, task.flushTarget(),
                java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
    }

    /** Fails the task with the cause chain in both records (ADR-041 §2): event and {@code last_error}. */
    private void failIfPossible(long taskId, RuntimeException error, String message) {
        failIfPossible(service.get(taskId), error, message);
    }

    private void failIfPossible(WorkerSyncTask current, RuntimeException error, String message) {
        long taskId = current.id();
        if (current.status() != SyncContractStatus.FAILED && current.status() != SyncContractStatus.BLOCKED)
            // FAILED and BLOCKED mean the runner already recorded how it ended, with its phase.
            if (service.canTransitionTo(taskId, SyncContractStatus.FAILED)) {
                log.error("Sync task {} failed in {}: {}", taskId, current.status(),
                        FailureDetail.describe(error), error);
                service.engineTransition(taskId, current.version(), SyncContractStatus.FAILED, null, null,
                        FailureDetail.lastError(current.status().name(), error),
                        FailureDetail.event(message + " (" + current.status() + "): ", error),
                        "sync:" + instanceId);
            } else {
                // Paused, cancelled or finished meanwhile: the failure cannot become the task's
                // state, but it is logged and kept as an event (ADR-041 §2).
                log.error("Sync task {} failed in {} and stays there: {}", taskId, current.status(),
                        FailureDetail.describe(error), error);
                service.appendEngineEvent(taskId,
                        FailureDetail.event(message + " (" + current.status() + "): ", error),
                        "sync:" + instanceId);
            }
        // Purges only when the task did become FAILED; a task left recoverable keeps the keys its
        // takeover resumes from.
        janitor.purgeIfTerminal(taskId);
    }
    /** The failure's cause chain, outer message first (ADR-041 §2). */
    private static String safe(Throwable error) {
        return FailureDetail.describe(error);
    }

    String instanceId() {
        return instanceId;
    }
}
