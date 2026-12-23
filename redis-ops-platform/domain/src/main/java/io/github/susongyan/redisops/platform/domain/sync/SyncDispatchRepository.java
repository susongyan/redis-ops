package io.github.susongyan.redisops.platform.domain.sync;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** Scheduling grants a single process permission to claim work. Execution ownership stays with MySQL leases. */
public interface SyncDispatchRepository {
    record Worker(String name, String owner, int maxTasks, int maxPrechecks, int running, Instant heartbeatAt) {
    }

    /** One row per task, including in-flight controls even when their dispatch has expired. */
    record Request(long taskId, long version, Long jobId, String action, boolean claimed, String manual,
            String runtimeOwner, boolean liveLease, boolean occupiesSlot,
            String dispatchOwner, String dispatchKind, Long dispatchJobId, boolean validDispatch,
            Instant runtimeHeartbeatAt) {
        public String kind() {
            return jobId == null ? "RECOVER" : "CONTROL";
        }
        public boolean sameGrant() {
            return kind().equals(dispatchKind) && java.util.Objects.equals(jobId, dispatchJobId);
        }
        public boolean precheck() {
            return "SYNC_PRECHECK".equals(action);
        }
        public boolean fresh() {
            return precheck() || "SYNC_START".equals(action);
        }
        public boolean needsSlot() {
            return switch (action) {
                case "SYNC_START", "SYNC_RESUME", "SYNC_RESTART_FULL", "RECOVER" -> true;
                default -> false;
            };
        }
    }

    Optional<Integer> lockDispatcher();
    List<Worker> workers(long staleSeconds);
    List<Request> pending(long staleSeconds);
    int assign(Request request, Worker worker, long ttlSeconds, long staleSeconds);
}
