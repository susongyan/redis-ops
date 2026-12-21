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

import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.time.Duration;

@Component
public class NativeSyncRunnerManager {
    private static final Logger log = LoggerFactory.getLogger(NativeSyncRunnerManager.class);

    private final WorkerSyncStatePort sync;
    private final SyncTaskRunnerFactory runners;
    private final Map<Long, ManagedRunner> active = new ConcurrentHashMap<>();
    private final Semaphore capacity;
    private final long renewIntervalMillis;
    private ScheduledExecutorService renewScheduler;

    @Autowired
    public NativeSyncRunnerManager(WorkerSyncStatePort sync, SyncTaskRunnerFactory runners,
            @Value("${sync.engine.max-concurrent-tasks:2}") int maxConcurrentTasks,
            @Value("${sync.engine.lease-renew-interval-ms:5000}") long renewIntervalMillis) {
        if (maxConcurrentTasks < 1)
            throw new IllegalArgumentException("maxConcurrentTasks must be positive");
        if (renewIntervalMillis < 1)
            throw new IllegalArgumentException("renewIntervalMillis must be positive");
        this.sync = sync;
        this.runners = runners;
        this.capacity = new Semaphore(maxConcurrentTasks);
        this.renewIntervalMillis = renewIntervalMillis;
    }

    NativeSyncRunnerManager(WorkerSyncStatePort sync, SyncTaskRunnerFactory runners, int maxConcurrentTasks) {
        if (maxConcurrentTasks < 1)
            throw new IllegalArgumentException("maxConcurrentTasks must be positive");
        this.sync = sync;
        this.runners = runners;
        this.capacity = new Semaphore(maxConcurrentTasks);
        this.renewIntervalMillis = 0;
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

    public synchronized void prepare(WorkerSyncTask task, String owner, long leaseSeconds, boolean recovery) {
        if (leaseSeconds < 1)
            throw new IllegalArgumentException("leaseSeconds must be positive");
        ManagedRunner existing = active.get(task.id());
        if (existing != null) {
            if (existing.owner().equals(owner))
                return;
            throw new IllegalStateException("sync task is already managed by another runner");
        }
        if (!capacity.tryAcquire())
            throw new IllegalStateException("sync worker concurrency limit reached");

        SyncTaskRunner runner = null;
        boolean installed = false;
        boolean claimed = false;
        try {
            runner = runners.create(task, recovery);
            runner.prepare();
            String runtimeId = java.util.UUID.randomUUID().toString();
            if (!sync.claimRuntime(task.id(), runtimeId, owner, leaseSeconds))
                throw new IllegalStateException("sync runtime is already leased");
            claimed = true;
            var runtime = sync.runtime(task.id())
                    .orElseThrow(() -> new IllegalStateException("claimed sync runtime is missing"));
            if (!owner.equals(runtime.leaseOwner()))
                throw new IllegalStateException("claimed sync runtime owner changed");
            runner.leaseAcquired(runtime);
            ManagedRunner managed = new ManagedRunner(task.id(), owner, leaseSeconds, runner);
            if (active.putIfAbsent(task.id(), managed) != null)
                throw new IllegalStateException("sync task was concurrently prepared");
            installed = true;
        } finally {
            if (!installed) {
                if (claimed)
                    sync.releaseRuntime(task.id(), owner, "FAILED", "runner initialization failed");
                closeQuietly(runner);
                capacity.release();
            }
        }
    }

    public void start(long taskId) {
        ManagedRunner managed = required(taskId);
        try {
            managed.runner().start();
            renewOrLose(managed);
        } catch (RuntimeException error) {
            fail(managed, "FAILED", error);
            throw error;
        }
    }

    public void pause(long taskId) {
        ManagedRunner managed = required(taskId);
        managed.runner().pause();
        renewOrLose(managed);
    }

    public void resume(WorkerSyncTask task, String owner, long leaseSeconds) {
        ManagedRunner managed = active.get(task.id());
        if (managed == null) {
            prepare(task, owner, leaseSeconds, true);
            managed = required(task.id());
        } else if (!managed.runner().resumableInPlace()) {
            // A blocked/failed runner stays managed so the resume finds it, but its workers are
            // already terminated and its stop flags are never reset - resubmitting into it either
            // throws RejectedExecutionException (cluster) or resumes as a silent no-op
            // (standalone), and both fail the task. Discard it and rebuild through the same
            // recovery path lease takeover uses: checkpoint plus spool replay on a fresh runner.
            remove(managed, "BLOCKED", "rebuilding torn-down runner for resume", false);
            prepare(task, owner, leaseSeconds, true);
            managed = required(task.id());
        }
        resumePrepared(managed);
    }

    public void prepareRecovery(WorkerSyncTask task, String owner, long leaseSeconds) {
        prepare(task, owner, leaseSeconds, true);
    }

    public void resumePrepared(long taskId) {
        resumePrepared(required(taskId));
    }

    private void resumePrepared(ManagedRunner managed) {
        try {
            managed.runner().resume();
            renewOrLose(managed);
        } catch (RuntimeException error) {
            fail(managed, "FAILED", error);
            throw error;
        }
    }

    public void finish(long taskId) {
        ManagedRunner managed = required(taskId);
        try {
            managed.runner().finish();
            remove(managed, "FINISHED", null, false);
        } catch (RuntimeException error) {
            fail(managed, "FAILED", error);
            throw error;
        }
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

    public int activeCount() {
        return active.size();
    }

    public void renewLeases() {
        for (ManagedRunner managed : new ArrayList<>(active.values())) {
            try {
                if (renew(managed))
                    continue;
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
    }

    @PreDestroy
    public void shutdown() {
        if (renewScheduler != null)
            renewScheduler.shutdownNow();
        for (ManagedRunner managed : new ArrayList<>(active.values())) {
            try {
                managed.runner().revokeLease();
                managed.runner().cancel();
            } finally {
                removeParked(managed);
            }
        }
    }

    /**
     * Shutdown removal parks the runtime instead of releasing it: the lease expires on its own
     * within one lease period, after which any worker's recovery scan re-adopts the task.
     * Releasing here (lease_owner to NULL) made the row invisible to
     * findExpiredRecoverableTasks and stranded running tasks on every worker restart.
     */
    private void removeParked(ManagedRunner managed) {
        if (!active.remove(managed.taskId(), managed))
            return;
        try {
            managed.runner().revokeLease();
            sync.parkRuntime(managed.taskId(), managed.owner(), "SHUTDOWN", null);
        } finally {
            closeQuietly(managed.runner());
            capacity.release();
        }
    }

    private boolean renew(ManagedRunner managed) {
        try {
            managed.runner().assertLeaseValid();
            boolean renewed = sync.renewRuntime(managed.taskId(), managed.owner(), managed.leaseSeconds(),
                    managed.runner().phase(), managed.runner().spoolBytes());
            if (!renewed) {
                managed.runner().revokeLease();
                return false;
            }
            managed.runner().leaseRenewed(Duration.ofSeconds(managed.leaseSeconds()));
            return true;
        } catch (LeaseGuard.LeaseLostException error) {
            managed.runner().revokeLease();
            sync.releaseRuntime(managed.taskId(), managed.owner(), "LEASE_LOST", safe(error));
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

    private void remove(ManagedRunner managed, String phase, String error, boolean leaseAlreadyLost) {
        if (!active.remove(managed.taskId(), managed))
            return;
        try {
            managed.runner().revokeLease();
            if (!leaseAlreadyLost)
                sync.releaseRuntime(managed.taskId(), managed.owner(), phase, error);
        } finally {
            closeQuietly(managed.runner());
            capacity.release();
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

    private static String safe(Throwable error) {
        String value = error.getMessage();
        if (value == null)
            value = error.getClass().getSimpleName();
        return value.substring(0, Math.min(value.length(), 1000));
    }

    private record ManagedRunner(long taskId, String owner, long leaseSeconds, SyncTaskRunner runner) {
    }
}
