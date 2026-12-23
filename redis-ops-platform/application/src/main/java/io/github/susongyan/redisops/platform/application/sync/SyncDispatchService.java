package io.github.susongyan.redisops.platform.application.sync;

import io.github.susongyan.redisops.platform.domain.sync.SyncDispatchRepository;
import io.github.susongyan.redisops.platform.domain.sync.SyncDispatchRepository.Request;
import io.github.susongyan.redisops.platform.domain.sync.SyncDispatchRepository.Worker;
import io.github.susongyan.redisops.platform.domain.sync.SyncRepository;
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class SyncDispatchService {
    private static final Logger log = LoggerFactory.getLogger(SyncDispatchService.class);
    private final SyncDispatchRepository repository;
    private final SyncRepository tasks;
    private final long staleSeconds;
    private final long ttlSeconds;

    public SyncDispatchService(SyncDispatchRepository repository, SyncRepository tasks,
            @Value("${sync.worker.heartbeat-stale-seconds:60}") long staleSeconds,
            @Value("${sync.dispatch.ttl-seconds:30}") long ttlSeconds) {
        if (ttlSeconds < 1 || staleSeconds < 1)
            throw new IllegalArgumentException("dispatch TTL and heartbeat stale seconds must be positive");
        this.repository = repository;
        this.tasks = tasks;
        this.staleSeconds = staleSeconds;
        this.ttlSeconds = ttlSeconds;
    }

    // Count leases and pending reservations in a single snapshot. The final UPDATE uses current
    // rows so a concurrent control claim or a changed intent wins over this planning snapshot.
    @Transactional(isolation = Isolation.REPEATABLE_READ)
    public int dispatch() {
        if (repository.lockDispatcher().isEmpty())
            return 0;
        var workers = new LinkedHashMap<String, Capacity>();
        for (Worker worker : repository.workers(staleSeconds))
            workers.put(worker.owner(), new Capacity(worker));
        var waiting = new ArrayList<Request>();
        // A later task may already have a reservation. Account for those before deciding any new ones.
        for (Request request : repository.pending(staleSeconds)) {
            Capacity existing = workers.get(request.dispatchOwner());
            if (request.claimed() || (request.validDispatch() && existing != null
                    && request.sameGrant() && allowed(request, existing.worker))) {
                if (existing != null)
                    existing.reserve(request);
            } else {
                waiting.add(request);
            }
        }

        int assigned = 0;
        for (Request request : waiting) {
            Capacity chosen = select(request, workers.values());
            if (chosen == null) {
                explainWait(request, workers.values());
                continue;
            }
            if (repository.assign(request, chosen.worker, ttlSeconds, staleSeconds) != 1)
                continue;
            chosen.reserve(request);
            assigned++;
            log.info("SYNC_DISPATCH taskId={} jobId={} action={} worker={} ttlSeconds={} tasks={}/{} prechecks={}/{}",
                    request.taskId(), request.jobId(), request.action(), chosen.worker.name(), ttlSeconds, chosen.tasks,
                    chosen.worker.maxTasks(), chosen.prechecks, chosen.worker.maxPrechecks());
        }
        if (waiting.size() != assigned)
            log.debug("SYNC_DISPATCH remaining={} workers={}", waiting.size() - assigned, workers.size());
        return assigned;
    }

    /** Report a change of reason in the existing task timeline, not a new event every tick. */
    private void explainWait(Request request, Collection<Capacity> workers) {
        String reason;
        if (workers.isEmpty())
            reason = "没有上报有效心跳及容量的 Worker";
        else if (workers.stream().noneMatch(c -> allowed(request, c.worker)))
            reason = request.fresh() && request.manual() != null ? "等待指定实例可用" : "等待当前运行实例恢复或租约过期";
        else
            reason = request.precheck() ? "等待空闲预检槽位" : "等待空闲同步槽位";
        String message = "SYNC_DISPATCH_WAIT action=" + request.action()
                + (request.jobId() == null ? "" : " jobId=" + request.jobId()) + " " + reason;
        if (tasks.findEvents(request.taskId(), 0, 1).stream().noneMatch(e -> message.equals(e.message())))
            tasks.appendTaskEvent(request.taskId(), "sync:platform", message);
    }

    private static boolean allowed(Request request, Worker worker) {
        if (request.fresh() && request.manual() != null && !request.manual().equals(worker.name()))
            return false;
        // A PAUSED runner still owns its slot. A torn-down runner must handle RESUME and
        // RESTART_FULL locally until it hands over the lease (ADR-050).
        if (request.liveLease() && (!request.fresh() || request.occupiesSlot()))
            return worker.owner().equals(request.runtimeOwner());
        return true;
    }

    private static Capacity select(Request request, Collection<Capacity> workers) {
        String previous = request.runtimeOwner();
        // Only an exact process owner or the exact instance name followed by the process UUID
        // identifies the previous instance. It may no longer have the old disk.
        String previousName = null;
        if (!request.liveLease() && previous != null && previous.length() > 37
                && previous.charAt(previous.length() - 37) == '-') {
            try {
                UUID.fromString(previous.substring(previous.length() - 36));
                previousName = previous.substring(0, previous.length() - 37);
            } catch (IllegalArgumentException ignored) {
                // Legacy owners can still match the exact process identifier.
            }
        }
        final String former = previousName;
        return workers.stream().filter(c -> allowed(request, c.worker) && c.available(request))
                .min(Comparator.<Capacity>comparingInt(c -> {
                    // If a healthy process never claimed the previous grant, try another one.
                    if (request.sameGrant() && !request.validDispatch()
                            && c.worker.owner().equals(request.dispatchOwner()))
                        return 3;
                    // An instance heartbeat can outlive an expired task by a whole dispatch TTL.
                    // A restarted process has a new owner and may still have the local spool.
                    if (!request.liveLease() && request.needsSlot() && !request.fresh()
                            && c.worker.owner().equals(previous)
                            && (request.runtimeHeartbeatAt() == null
                                    || !c.worker.heartbeatAt().isAfter(request.runtimeHeartbeatAt())))
                        return 2;
                    if (request.needsSlot() && !"SYNC_START".equals(request.action())
                            && (c.worker.owner().equals(previous) || c.worker.name().equals(former)))
                        return 0;
                    return 1;
                }).thenComparingDouble(c -> c.load(request)).thenComparing(c -> c.worker.name()))
                .orElse(null);
    }

    private static final class Capacity {
        final Worker worker;
        int tasks;
        int prechecks;

        Capacity(Worker worker) {
            this.worker = worker;
            tasks = worker.running();
        }

        boolean available(Request request) {
            if (request.precheck())
                return prechecks < worker.maxPrechecks();
            if (!request.needsSlot() || tasks < worker.maxTasks())
                return true;
            return request.liveLease() && worker.owner().equals(request.runtimeOwner())
                    && (request.occupiesSlot() || !request.fresh());
        }

        double load(Request request) {
            return request.precheck()
                    ? (double) prechecks / worker.maxPrechecks()
                    : (double) tasks / worker.maxTasks();
        }

        void reserve(Request request) {
            if (request.precheck())
                prechecks++;
            else if (request.needsSlot()
                    && !(request.occupiesSlot() && worker.owner().equals(request.runtimeOwner())))
                tasks++;
        }
    }
}
