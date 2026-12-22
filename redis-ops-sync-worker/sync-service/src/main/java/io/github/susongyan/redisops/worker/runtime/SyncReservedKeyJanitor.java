package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;

/**
 * Removes a sync task's own reserved keys (fence/checkpoint/cursor/full progress) from its target
 * once the task has ended. Those keys deliberately carry no TTL - a live task resumes from them -
 * so without this they outlive every FINISHED/CANCELLED/FAILED task until some later precheck on
 * the same target reconciles them. The decision is taken from the control tables, never from a
 * runner phase: a runner may report FAILED while the task itself is still recoverable.
 *
 * Best effort: a target that cannot be reached only logs, and the precheck remains the backstop.
 */
@Component
public class SyncReservedKeyJanitor {
    private static final Logger log = LoggerFactory.getLogger(SyncReservedKeyJanitor.class);
    private static final Set<SyncContractStatus> TERMINAL = EnumSet.of(SyncContractStatus.FINISHED,
            SyncContractStatus.CANCELLED, SyncContractStatus.FAILED);

    private final WorkerSyncStatePort service;
    private final WorkerRedisConnectionProfilePort profiles;
    private final RedisDataEndpointResolver endpoints;
    private final Duration connectTimeout;
    private final Duration socketTimeout;

    @Autowired
    public SyncReservedKeyJanitor(WorkerSyncStatePort service, WorkerRedisConnectionProfilePort profiles,
            RedisDataEndpointResolver endpoints,
            @Value("${sync.engine.connect-timeout-ms:10000}") long connectTimeoutMillis,
            @Value("${sync.engine.full-apply-socket-timeout-ms:300000}") long socketTimeoutMillis) {
        this.service = service;
        this.profiles = profiles;
        this.endpoints = endpoints;
        this.connectTimeout = Duration.ofMillis(connectTimeoutMillis);
        this.socketTimeout = Duration.ofMillis(socketTimeoutMillis);
    }

    /** No-op unless the control tables show the task FINISHED, CANCELLED or FAILED. */
    public long purgeIfTerminal(long taskId) {
        WorkerSyncTask task;
        try {
            task = service.get(taskId);
        } catch (IllegalArgumentException missing) {
            // The task row is gone: nothing names its target any more, and a precheck on that
            // target reconciles keys whose owner is missing.
            return 0;
        }
        if (task == null || !TERMINAL.contains(task.status()))
            return 0;
        return purge(task);
    }

    public long purge(WorkerSyncTask task) {
        long removed;
        try (WorkerRedisConnectionProfile target = profiles.get(task.targetClusterId())) {
            removed = purgeOwnedKeys(target, task, endpoints, connectTimeout, socketTimeout, null);
        } catch (IOException | RuntimeException error) {
            log.warn("sync task {} reserved keys were left on the target: cleanup failed", task.id(), error);
            return 0;
        }
        if (removed > 0) {
            log.info("sync task {} removed {} reserved key(s) its ended attempt left on the target", task.id(),
                    removed);
            service.appendEngineEvent(task.id(), "TARGET_RESERVED_KEYS_PURGED count=" + removed, "sync:janitor");
        }
        return removed;
    }

    /** Called only on a fresh start. Terminal cleanup keeps its sequential connection and scan pattern. */
    static long deleteOwnReservedKeys(WorkerRedisConnectionProfile target, WorkerSyncTask task,
            RedisDataEndpointResolver endpoints, Duration connectTimeout, Duration socketTimeout, LeaseGuard lease)
            throws IOException {
        lease.assertValid();
        return purgeOwnedKeys(target, task, endpoints, connectTimeout, socketTimeout, lease);
    }

    private static long purgeOwnedKeys(WorkerRedisConnectionProfile target, WorkerSyncTask task,
            RedisDataEndpointResolver endpoints, Duration connectTimeout, Duration socketTimeout, LeaseGuard freshLease)
            throws IOException {
        long removed = 0;
        if (target.mode() == WorkerClusterMode.CLUSTER) {
            var masters = endpoints.resolveClusterMasters(target).stream()
                    .map(RedisDataEndpointResolver.ClusterMaster::endpoint).distinct().toList();
            if (freshLease != null && masters.size() > 1)
                return clearSupersededKeys(target, task.id(), masters, connectTimeout, socketTimeout, freshLease);
            for (RedisEndpoint master : masters)
                try (TargetCommandSession session = TargetCommandSession.clusterSlot(target, master, task.id(),
                        connectTimeout, socketTimeout, "cleanup", 0)) {
                    removed += session.deleteOwnReservedKeys(freshLease);
                }
            return removed;
        }
        try (TargetCommandSession session = new TargetCommandSession(target, endpoints.resolvePrimary(target),
                task.targetDb(), task.id(), connectTimeout, socketTimeout)) {
            return session.deleteOwnReservedKeys(freshLease);
        }
    }

    private static long clearSupersededKeys(WorkerRedisConnectionProfile target, long taskId,
            List<RedisEndpoint> masters, Duration connectTimeout, Duration socketTimeout, LeaseGuard lease)
            throws IOException {
        // The scan socket lives only for the walk. Do not hold an idle socket per master on a large cluster.
        List<Callable<List<byte[]>>> scans = new ArrayList<>();
        for (RedisEndpoint master : masters)
            scans.add(() -> {
                try (var session = TargetCommandSession.clusterSlot(target, master, taskId, connectTimeout,
                        socketTimeout, "cleanup", 0)) {
                    return session.ownReservedKeys();
                }
            });
        List<List<byte[]>> keys;
        try {
            keys = scanReservedKeys(scans);
        } catch (IOException | RuntimeException error) {
            throw error;
        } catch (Exception error) {
            throw new IOException("cannot scan Cluster reserved keys", error);
        }

        // Only after every scan succeeded, delete on the original endpoints in the original order.
        long removed = 0;
        for (int i = 0; i < masters.size(); i++) {
            lease.assertValid();
            if (keys.get(i).isEmpty())
                continue;
            try (var session = TargetCommandSession.clusterSlot(target, masters.get(i), taskId, connectTimeout,
                    socketTimeout, "cleanup", 0)) {
                removed += session.deleteKeys(keys.get(i), lease);
            }
        }
        return removed;
    }

    /** Each master has its own socket. Only the read-only walks overlap. Results stay in master order. */
    static List<List<byte[]>> scanReservedKeys(List<Callable<List<byte[]>>> scans) throws Exception {
        if (scans.size() == 1)
            return List.of(scans.get(0).call());
        try (var pool = Executors.newFixedThreadPool(4)) {
            List<List<byte[]>> keys = new ArrayList<>();
            for (var scan : pool.invokeAll(scans))
                keys.add(scan.get());
            return keys;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw interrupted;
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof Exception cause)
                throw cause;
            throw failed;
        }
    }
}
