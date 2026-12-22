package io.github.susongyan.redisops.worker.runtime;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** One incremental writer keeps its batch during an outage. No other writer may take its place. */
final class SpoolTargetRecovery implements TargetBatchApplier.OutageWait {
    private static final Logger log = LoggerFactory.getLogger(SpoolTargetRecovery.class);
    private final LeaseGuard lease;
    private final Object gate;
    private final AtomicInteger active;
    private final AtomicBoolean paused;
    private final BooleanSupplier stopping;
    private final Runnable sample;
    private volatile boolean unconfirmed;
    private TargetCheckpoint confirmed;

    SpoolTargetRecovery(LeaseGuard lease, Object gate, AtomicInteger active, AtomicBoolean paused,
            BooleanSupplier stopping, Runnable sample) {
        this.lease = lease;
        this.gate = gate;
        this.active = active;
        this.paused = paused;
        this.stopping = stopping;
        this.sample = sample;
    }

    TargetCheckpoint previous() {
        return confirmed;
    }

    void confirmed(TargetCheckpoint cursor) {
        confirmed = cursor;
        unconfirmed = false;
    }

    boolean unconfirmedWrite() {
        return unconfirmed;
    }

    @Override
    public void await(int attempt, boolean pendingWrite) {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(Math.min(4, attempt));
        unconfirmed = pendingWrite;
        active.decrementAndGet();
        boolean acquired = false;
        try {
            while (true) {
                lease.assertValid();
                if (stopping.getAsBoolean() || Thread.currentThread().isInterrupted())
                    throw new SyncBlockedException("BLOCKED_TARGET_UNREACHABLE",
                            "target still disconnected while stopping incremental replication");
                if (System.nanoTime() >= until) {
                    synchronized (gate) {
                        if (!paused.get()) {
                            active.incrementAndGet();
                            acquired = true;
                            return;
                        }
                    }
                }
                try {
                    sample.run();
                } catch (RuntimeException unavailable) {
                    log.debug("Could not sample incremental backlog during target outage");
                }
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
            }
        } finally {
            // The caller's finally always releases one permit, even on lease loss or cancellation.
            if (!acquired)
                active.incrementAndGet();
        }
    }
}
