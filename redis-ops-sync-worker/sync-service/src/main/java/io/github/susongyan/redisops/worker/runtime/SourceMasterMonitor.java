package io.github.susongyan.redisops.worker.runtime;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.LoggerFactory;

/** One serialized topology lookup per task, independent of command activity and spool pressure. */
final class SourceMasterMonitor implements AutoCloseable {
    @FunctionalInterface
    interface Listener {
        void current(RedisEndpoint primary, List<RedisDataEndpointResolver.ClusterMaster> slots) throws IOException;
    }

    private final RedisDataEndpointResolver resolver;
    private final WorkerRedisConnectionProfile profile;
    private final Listener listener;
    private final Semaphore wake = new Semaphore(0);
    private final AtomicBoolean pending = new AtomicBoolean();
    private volatile boolean closed;
    private Thread thread;

    SourceMasterMonitor(RedisDataEndpointResolver resolver, WorkerRedisConnectionProfile profile, Listener listener) {
        this.resolver = resolver;
        this.profile = profile;
        this.listener = listener;
    }

    synchronized void start() {
        if (closed || thread != null || profile.mode() == WorkerClusterMode.STANDALONE)
            return;
        thread = Thread.ofVirtual().name("sync-source-master-monitor").start(this::watch);
    }

    void refresh() {
        if (!closed && pending.compareAndSet(false, true))
            wake.release();
    }

    private void watch() {
        boolean cluster = profile.mode() == WorkerClusterMode.CLUSTER;
        while (!closed) {
            try {
                wake.tryAcquire(cluster ? 5 : 3, TimeUnit.SECONDS);
                pending.set(false);
                if (closed)
                    return;
                RedisEndpoint primary = cluster ? null : resolver.resolvePrimary(profile);
                var slots = cluster
                        ? resolver.resolveClusterMasters(profile)
                        : List.<RedisDataEndpointResolver.ClusterMaster>of();
                if (!closed)
                    listener.current(primary, slots);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException | RuntimeException error) {
                if (!closed)
                    LoggerFactory.getLogger(SourceMasterMonitor.class).warn(
                            "Source topology check unavailable, will retry ({})", error.getClass().getSimpleName());
            }
        }
    }

    public synchronized void close() {
        closed = true;
        if (thread != null)
            thread.interrupt();
    }
}
