package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Component
public class NativeSyncRunnerManager {
    private static final Logger log = LoggerFactory.getLogger(NativeSyncRunnerManager.class);

    private final WorkerSyncStatePort sync;
    private final SyncTaskRunnerFactory runners;
    private final Map<Long, ManagedRunner> active = new ConcurrentHashMap<>();
    private final int maxConcurrentTasks;
    private final Object slotLock = new Object();
    private final Map<Long, Preparation> preparing = new ConcurrentHashMap<>();
    private final Set<ManagedRunner> closing = ConcurrentHashMap.newKeySet();
    private final long renewIntervalMillis;
    private final long shutdownDrainMillis;
    private ScheduledExecutorService renewScheduler;

    @Autowired
    void bindMetrics(io.micrometer.core.instrument.MeterRegistry meters) {
        for (var reading : SyncFlowMetrics.Reading.values())
            meters.gauge(reading.name, active,
                    runners -> runners.values().stream().mapToLong(m -> m.runner().observe(reading)).sum());
    }

    @Autowired
    public NativeSyncRunnerManager(WorkerSyncStatePort sync, SyncTaskRunnerFactory runners,
            @Value("${sync.engine.max-concurrent-tasks:2}") int maxConcurrentTasks,
            @Value("${sync.engine.lease-renew-interval-ms:10000}") long renewIntervalMillis,
            @Value("${sync.engine.shutdown-drain-ms:10000}") long shutdownDrainMillis) {
        if (maxConcurrentTasks < 1)
            throw new IllegalArgumentException("maxConcurrentTasks must be positive");
        if (renewIntervalMillis < 1)
            throw new IllegalArgumentException("renewIntervalMillis must be positive");
        if (shutdownDrainMillis < 0)
            throw new IllegalArgumentException("shutdownDrainMillis cannot be negative");
        this.sync = sync;
        this.runners = runners;
        this.maxConcurrentTasks = maxConcurrentTasks;
        this.renewIntervalMillis = renewIntervalMillis;
        this.shutdownDrainMillis = shutdownDrainMillis;
    }

    NativeSyncRunnerManager(WorkerSyncStatePort sync, SyncTaskRunnerFactory runners, int maxConcurrentTasks) {
        this(sync, runners, maxConcurrentTasks, 0);
    }

    NativeSyncRunnerManager(WorkerSyncStatePort sync, SyncTaskRunnerFactory runners, int maxConcurrentTasks,
            long shutdownDrainMillis) {
        if (maxConcurrentTasks < 1)
            throw new IllegalArgumentException("maxConcurrentTasks must be positive");
        this.sync = sync;
        this.runners = runners;
        this.maxConcurrentTasks = maxConcurrentTasks;
        this.renewIntervalMillis = 0;
        this.shutdownDrainMillis = shutdownDrainMillis;
    }

    @PostConstruct
    public void startLeaseRenewal() {
        if (renewIntervalMillis == 0)
            return;
        renewScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "sync-lease-renewal");
            thread.setDaemon(true);
            thread.setPriority(Thread.MAX_PRIORITY);
            return thread;
        });
        renewScheduler.scheduleWithFixedDelay(this::renewLeases, renewIntervalMillis,
                renewIntervalMillis, TimeUnit.MILLISECONDS);
    }

    public String prepare(WorkerSyncTask task, String owner, long leaseSeconds, WorkerControlJob job) {
        return prepare(task, owner, leaseSeconds, true, java.util.Objects.requireNonNull(job));
    }

    private String prepare(WorkerSyncTask task, String owner, long leaseSeconds, boolean fresh, WorkerControlJob job) {
        if (leaseSeconds < 1)
            throw new IllegalArgumentException("leaseSeconds must be positive");
        boolean takeover = job == null;
        String runtimeId = java.util.UUID.randomUUID().toString();
        ManagedRunner existing;
        synchronized (slotLock) {
            // A second local attempt must not open the same spool or claim with the same worker owner.
            if (preparing.containsKey(task.id()) || closing.stream().anyMatch(m -> m.taskId() == task.id()))
                throw new SyncRuntimeLeasedException();
            existing = active.get(task.id());
            if (existing != null) {
                if (fresh || takeover || !existing.owner().equals(owner))
                    throw new SyncRuntimeLeasedException();
                if (existing.runner().resumableInPlace())
                    return existing.runtimeId();
            }
            if (occupiedSlotsLocked() >= maxConcurrentTasks)
                throw new SyncCapacityException();
            preparing.put(task.id(), new Preparation(task.id(), owner, leaseSeconds, takeover));
        }

        SyncTaskRunner runner = null;
        boolean installed = false;
        boolean claimed = false;
        try {
            if (existing != null)
                remove(existing, existing.runner().phase(), "rebuilding torn-down runner for resume", false);
            long starting = System.nanoTime();
            runner = runners.create(task, !fresh);
            runner.prepare();
            long prepared = System.nanoTime();
            if (!sync.claimRuntime(task.id(), runtimeId, owner, leaseSeconds, job))
                throw new SyncRuntimeLeasedException();
            claimed = true;
            var runtime = sync.runtime(task.id())
                    .orElseThrow(() -> new IllegalStateException("claimed sync runtime is missing"));
            if (!owner.equals(runtime.leaseOwner()) || !runtimeId.equals(runtime.runtimeId()))
                throw new SyncRuntimeLeasedException();
            runner.leaseAcquired(runtime);
            ManagedRunner managed = new ManagedRunner(task.id(), runtimeId, owner, leaseSeconds, runner);
            synchronized (slotLock) {
                if (active.putIfAbsent(task.id(), managed) != null)
                    throw new IllegalStateException("sync task was concurrently prepared");
                preparing.remove(task.id());
                installed = true;
            }
            // A target scan may outlast one lease. Let the renewal thread see this runner first.
            if (fresh) {
                long claimedAt = System.nanoTime();
                prepareFreshTarget(managed, task.flushTarget());
                log.info("SYNC_START taskId={} prepareMs={} claimMs={} reservedKeysMs={} ownKeyCleanup={}", task.id(),
                        TimeUnit.NANOSECONDS.toMillis(prepared - starting),
                        TimeUnit.NANOSECONDS.toMillis(claimedAt - prepared),
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - claimedAt),
                        task.flushTarget() ? "SKIPPED_PENDING_FLUSH" : "SCANNED");
            }
            return runtimeId;
        } finally {
            if (!installed) {
                try {
                    if (claimed && takeover)
                        sync.parkRuntime(task.id(), runtimeId, owner, terminalPhase(runner),
                                "runner initialization failed");
                    else if (claimed)
                        sync.releaseRuntime(task.id(), runtimeId, owner, terminalPhase(runner),
                                "runner initialization failed");
                } finally {
                    closeQuietly(runner);
                    synchronized (slotLock) {
                        preparing.remove(task.id());
                    }
                }
            }
        }
    }

    private void prepareFreshTarget(ManagedRunner managed, boolean pendingFlush) {
        SyncTaskRunner runner = managed.runner();
        try {
            runner.assertLeaseValid();
            // The coordinator must recheck this intent and complete the reset before starting
            // the runner. A separate SCAN and DEL of this task's own metadata adds no safety.
            if (pendingFlush)
                return;
            try {
                runner.prepareFreshTarget();
            } finally {
                // A lost lease can also surface as a socket error when renewal closes the runner.
                runner.assertLeaseValid();
            }
        } catch (LeaseGuard.LeaseLostException lost) {
            remove(managed, "LEASE_LOST", safe(lost), true);
            throw new SyncRuntimeLeasedException();
        } catch (RuntimeException error) {
            fail(managed, terminalPhase(runner), error);
            throw error;
        }
    }

    private ManagedRunner prepared(long taskId, String runtimeId) {
        ManagedRunner managed = active.get(taskId);
        if (managed == null || !managed.runtimeId().equals(runtimeId))
            throw new SyncRuntimeLeasedException();
        try {
            managed.runner().assertLeaseValid();
        } catch (LeaseGuard.LeaseLostException lost) {
            remove(managed, "LEASE_LOST", safe(lost), true);
            throw new SyncRuntimeLeasedException();
        }
        return managed;
    }

    void assertPreparedLease(long taskId, String runtimeId) {
        prepared(taskId, runtimeId);
    }

    void abortPrepared(long taskId, String runtimeId, Throwable error) {
        ManagedRunner managed = active.get(taskId);
        if (managed != null && managed.runtimeId().equals(runtimeId)) {
            // A rejected claim may have expired while waiting for the task lock. Do not
            // clear the runtime row the recovery scanner needs to see.
            remove(managed, terminalPhase(managed.runner()), safe(error), error instanceof SyncRuntimeLeasedException);
        }
    }

    /** An automatic takeover has no control job to retry it. Keep this exact claim visible to expiry scans. */
    void abortRecovery(long taskId, String runtimeId, Throwable error) {
        ManagedRunner managed = active.get(taskId);
        if (managed != null && managed.runtimeId().equals(runtimeId))
            removeParked(managed, terminalPhase(managed.runner()), safe(error));
    }

    // The coordinator must record synchronous failure while it still owns this exact claim,
    // then abortPrepared in its cleanup path. Early release could race a same-epoch takeover.
    void start(long taskId, String runtimeId) {
        ManagedRunner managed = prepared(taskId, runtimeId);
        managed.runner().start();
        renewOrLose(managed);
    }

    public void pause(long taskId, String runtimeId) {
        ManagedRunner managed = prepared(taskId, runtimeId);
        try {
            managed.runner().pause();
        } catch (RuntimeException error) {
            // Stop renewing an uncertain pause. The captured claim must still be ours, and
            // remove compares the instance again under slotLock before revoking its lease.
            prepared(taskId, runtimeId);
            remove(managed, "BLOCKED", safe(error), false);
            throw new SyncBlockedException("BLOCKED_PAUSE_UNCONFIRMED",
                    "could not confirm the pause boundary", error);
        }
        try {
            renewOrLose(managed);
        } catch (RuntimeException error) {
            // Renewal may already have removed a lost claim. Defer to its successor.
            prepared(taskId, runtimeId);
            throw error;
        }
    }

    /**
     * Ensures a resumable runner is prepared for {@code task} without touching the task's database
     * status yet (ADR-050). An in-place resumable runner ({@code PAUSED}) reuses its existing slot
     * even when the worker is at capacity; a torn-down zombie or unmanaged task checks capacity
     * <em>before</em> discarding the local zombie so its runtime lease and spool affinity survive
     * while waiting for a free slot.
     */
    public void prepareForResume(WorkerSyncTask task, String owner, long leaseSeconds, WorkerControlJob job) {
        String runtimeId = prepare(task, owner, leaseSeconds, false, java.util.Objects.requireNonNull(job));
        // This process may have woken up after its paused runner lost the lease. Never
        // reuse it before the next renewal tick just because its phase still says PAUSED.
        prepared(task.id(), runtimeId);
    }

    public void resume(WorkerSyncTask task, String owner, long leaseSeconds, WorkerControlJob job) {
        prepareForResume(task, owner, leaseSeconds, job);
        resumePrepared(task.id());
    }

    /** The START job is gone. A fresh full sync still requires an assigned, expired takeover. */
    String prepareStartingRecovery(WorkerSyncTask task, String owner, long leaseSeconds) {
        return prepare(task, owner, leaseSeconds, true, null);
    }

    public String prepareRecovery(WorkerSyncTask task, String owner, long leaseSeconds) {
        return prepare(task, owner, leaseSeconds, false, null);
    }

    public void resumePrepared(long taskId) {
        resumePrepared(required(taskId), false);
    }

    /** The recovery scanner resumes only the specific claim it just acquired. */
    void resumePrepared(long taskId, String runtimeId) {
        resumePrepared(prepared(taskId, runtimeId), true);
    }

    private void resumePrepared(ManagedRunner managed, boolean takeover) {
        try {
            managed.runner().resume();
            renewOrLose(managed);
        } catch (RuntimeException error) {
            if (takeover)
                removeParked(managed, terminalPhase(managed.runner()), safe(error));
            else
                fail(managed, terminalPhase(managed.runner()), error);
            throw error;
        }
    }

    public void finish(long taskId, String runtimeId) {
        ManagedRunner managed = prepared(taskId, runtimeId);
        try {
            managed.runner().finish();
        } catch (RuntimeException error) {
            // A lost lease can surface as a socket or drain failure when renewal closes the runner.
            prepared(taskId, runtimeId);
            String phase = terminalPhase(managed.runner());
            if ("LEASE_LOST".equals(phase) || error instanceof LeaseGuard.LeaseLostException
                    || error instanceof TargetCommandSession.FencingException) {
                remove(managed, "LEASE_LOST", safe(error), true);
                throw new SyncRuntimeLeasedException();
            }
            if ("BLOCKED".equals(phase) && !(error instanceof SyncBlockedException))
                error = new SyncBlockedException("BLOCKED_FINAL_OFFSET_UNCONFIRMED",
                        "runner blocked before the last received offset was confirmed", error);
            fail(managed, error instanceof SyncBlockedException ? "BLOCKED" : phase, error);
            throw error;
        }
        prepared(taskId, runtimeId);
        remove(managed, "FINISHED", null, false);
    }

    public void cancel(long taskId) {
        ManagedRunner managed = active.get(taskId);
        if (managed == null)
            return;
        try {
            managed.runner().cancel();
        } finally {
            remove(managed, "CANCELLED", null, false);
        }
    }

    public void abort(long taskId, Throwable error) {
        ManagedRunner managed = active.get(taskId);
        if (managed != null)
            remove(managed, "FAILED", safe(error), false);
    }

    public void updateLimits(WorkerSyncTask task) {
        ManagedRunner managed = required(task.id());
        managed.runner().updateLimits(task);
        renewOrLose(managed);
    }

    public boolean isManaged(long taskId) {
        return active.containsKey(taskId);
    }

    String managedRuntimeId(long taskId) {
        ManagedRunner managed = active.get(taskId);
        return managed == null ? null : managed.runtimeId();
    }

    /** True when this instance still manages the task with a runner that can continue in place. */
    boolean pausedDuringFull(long taskId) {
        ManagedRunner managed = active.get(taskId);
        return managed != null && managed.runner().pausedDuringFull();
    }

    public boolean resumableInPlace(long taskId) {
        ManagedRunner managed = active.get(taskId);
        return managed != null && managed.runner().resumableInPlace();
    }

    /**
     * Drops the managed entry of a runner that can no longer continue in place (BLOCKED/FAILED/…)
     * and releases its runtime lease and slot; a working runner is left alone.
     *
     * A blocked/failed runner stays managed so the resume finds it, but its workers are already
     * terminated and its stop flags are never reset - resubmitting into it either throws
     * RejectedExecutionException (cluster) or resumes as a silent no-op (standalone), and both
     * fail the task. What continues the task is a fresh runner, so discard this one and rebuild
     * through the recovery path lease takeover uses: checkpoint plus spool replay.
     */
    public void discardTornDown(long taskId, String reason) {
        ManagedRunner managed = active.get(taskId);
        if (managed != null && !managed.runner().resumableInPlace())
            remove(managed, managed.runner().phase(), reason, false);
    }

    public int activeCount() {
        return active.size();
    }

    /** Number of live, preparing, or closing runners currently holding concurrency slots (ADR-050). */
    public int occupiedSlots() {
        synchronized (slotLock) {
            return occupiedSlotsLocked();
        }
    }

    private int occupiedSlotsLocked() {
        int live = 0;
        for (ManagedRunner managed : active.values()) {
            if (managed.runner().occupiesSlot())
                live++;
        }
        return preparing.size() + closing.size() + live;
    }

    public boolean atCapacity() {
        synchronized (slotLock) {
            return occupiedSlotsLocked() >= maxConcurrentTasks;
        }
    }

    public boolean hasFreeSlot() {
        return !atCapacity();
    }

    public boolean occupiesSlot(long taskId) {
        ManagedRunner managed = active.get(taskId);
        return managed != null && managed.runner().occupiesSlot();
    }

    public void renewLeases() {
        for (ManagedRunner managed : new ArrayList<>(active.values())) {
            try {
                if (renew(managed))
                    continue;
                // The control tables keep no trace of this: the lease has expired or another
                // instance claimed it, so this runner is not the lease owner in any row any more.
                log.warn("sync task {} runner dropped: its runtime lease is no longer held by this instance",
                        managed.taskId());
                try {
                    managed.runner().revokeLease();
                    managed.runner().cancel();
                } finally {
                    remove(managed, "LEASE_LOST", "runtime lease renewal failed", true);
                }
            } catch (RuntimeException error) {
                // The outcome is unknown (database unreachable, reply lost), not a lost lease: the
                // runner keeps its current LeaseGuard deadline and stops on its own when that
                // elapses, and the next tick retries. Letting this escape would suppress every
                // later execution of the scheduled task and strand all tasks on this worker while
                // the process heartbeat keeps reporting it online.
                log.warn("lease renewal outcome unknown for task {}: {}", managed.taskId(), safe(error));
            }
        }
        // Spool recovery may outlast the dispatch. Prefer live runtimes, then keep only
        // automatic takeovers assigned. Their final claim still rechecks all authority.
        for (Preparation pending : preparing.values()) {
            if (!pending.takeover())
                continue;
            try {
                sync.renewRecoveryDispatch(pending.taskId(), pending.owner(), pending.leaseSeconds());
            } catch (RuntimeException error) {
                log.warn("recovery dispatch renewal failed for task {}: {}", pending.taskId(), safe(error));
            }
        }
    }

    @PreDestroy
    public void shutdown() {
        // Let in-flight target batches land their cursor before anything is revoked or closed:
        // a batch cut before its cursor write is replayed once by the takeover after the restart
        // (ADR-040). One budget is shared by all runners; the lease is still renewed meanwhile so
        // no other worker claims a task mid-drain.
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(shutdownDrainMillis);
        for (ManagedRunner managed : new ArrayList<>(active.values())) {
            try {
                if (!managed.runner().drain(Duration.ofNanos(Math.max(0, deadline - System.nanoTime()))))
                    log.warn("sync task {} runner still had a target batch in flight when the shutdown drain"
                            + " ended", managed.taskId());
            } catch (RuntimeException error) {
                log.warn("sync task {} runner could not be drained before shutdown", managed.taskId(), error);
            }
        }
        if (renewScheduler != null)
            renewScheduler.shutdownNow();
        for (ManagedRunner managed : new ArrayList<>(active.values())) {
            try {
                managed.runner().revokeLease();
                managed.runner().cancel();
            } finally {
                removeParked(managed, "SHUTDOWN", null);
            }
        }
    }

    /**
     * Shutdown and failed takeover park the runtime (ADR-072): the lease expires on its own
     * within one lease period, after which any worker's recovery scan re-adopts the task.
     * Releasing here (lease_owner to NULL) made the row invisible to
     * findExpiredRecoverableTasks and stranded running tasks on every worker restart.
     */
    private void removeParked(ManagedRunner managed, String phase, String error) {
        boolean trackedClosing;
        synchronized (slotLock) {
            if (!active.remove(managed.taskId(), managed))
                return;
            trackedClosing = managed.runner().occupiesSlot();
            if (trackedClosing)
                closing.add(managed);
        }
        try {
            managed.runner().revokeLease();
            sync.parkRuntime(managed.taskId(), managed.runtimeId(), managed.owner(), phase, error);
        } finally {
            try {
                closeQuietly(managed.runner());
            } finally {
                if (trackedClosing) {
                    synchronized (slotLock) {
                        closing.remove(managed);
                    }
                }
            }
        }
    }

    private boolean renew(ManagedRunner managed) {
        try {
            managed.runner().assertLeaseValid();
            // The database deadline starts inside the UPDATE, before its reply reaches us.
            long requestedAt = System.nanoTime();
            boolean renewed = sync.renewRuntime(managed.taskId(), managed.runtimeId(), managed.owner(),
                    managed.leaseSeconds(), managed.runner().phase(), managed.runner().spoolBytes());
            Duration remaining = Duration.ofSeconds(managed.leaseSeconds()).minusNanos(System.nanoTime() - requestedAt);
            if (!renewed || !remaining.isPositive()) {
                managed.runner().revokeLease();
                return false;
            }
            managed.runner().leaseRenewed(remaining);
            return true;
        } catch (LeaseGuard.LeaseLostException error) {
            managed.runner().revokeLease();
            // Keep the expired claim visible to the recovery scan until another owner replaces it.
            sync.parkRuntime(managed.taskId(), managed.runtimeId(), managed.owner(), "LEASE_LOST", safe(error));
            return false;
        }
    }

    private void renewOrLose(ManagedRunner managed) {
        if (renew(managed))
            return;
        try {
            managed.runner().cancel();
        } finally {
            remove(managed, "LEASE_LOST", "runtime lease renewal failed", true);
        }
        throw new IllegalStateException("sync runtime lease was lost");
    }

    private ManagedRunner required(long taskId) {
        ManagedRunner managed = active.get(taskId);
        if (managed == null)
            throw new IllegalStateException("sync task has no runner on this instance");
        return managed;
    }

    private void fail(ManagedRunner managed, String phase, RuntimeException error) {
        remove(managed, phase, safe(error), false);
    }

    /** Phases a runner reaches on its own when bringing it up ends it (ADR-040: a blocked or losing takeover). */
    private static final Set<String> OUTCOME_PHASES = Set.of("BLOCKED", "FAILED", "LEASE_LOST");

    /**
     * The phase the runtime row should carry once a runner is dropped: the runner's own when it
     * already recorded how it ended (BLOCKED with a reason, LEASE_LOST for a fence that belongs to
     * a newer generation), FAILED otherwise.
     */
    private static String terminalPhase(SyncTaskRunner runner) {
        String phase = runner == null ? null : runner.phase();
        return phase != null && OUTCOME_PHASES.contains(phase) ? phase : "FAILED";
    }

    private void remove(ManagedRunner managed, String phase, String error, boolean leaseAlreadyLost) {
        boolean trackedClosing;
        synchronized (slotLock) {
            if (!active.remove(managed.taskId(), managed))
                return;
            trackedClosing = managed.runner().occupiesSlot();
            if (trackedClosing)
                closing.add(managed);
        }
        try {
            managed.runner().revokeLease();
            if (!leaseAlreadyLost)
                sync.releaseRuntime(managed.taskId(), managed.runtimeId(), managed.owner(), phase, error);
        } finally {
            try {
                closeQuietly(managed.runner());
            } finally {
                if (trackedClosing) {
                    synchronized (slotLock) {
                        closing.remove(managed);
                    }
                }
            }
        }
    }

    private static void closeQuietly(SyncTaskRunner runner) {
        if (runner == null)
            return;
        try {
            runner.close();
        } catch (RuntimeException ignored) {
            // Cleanup must not hide the original lifecycle result.
        }
    }

    /** The failure's cause chain, outer message first (ADR-041 §2). */
    private static String safe(Throwable error) {
        return FailureDetail.describe(error);
    }

    private record Preparation(long taskId, String owner, long leaseSeconds, boolean takeover) {
    }

    private record ManagedRunner(long taskId, String runtimeId, String owner, long leaseSeconds,
            SyncTaskRunner runner) {
    }
}
