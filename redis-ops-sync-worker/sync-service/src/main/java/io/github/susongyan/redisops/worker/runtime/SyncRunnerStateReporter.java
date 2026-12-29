package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class SyncRunnerStateReporter {
    private static final Logger log = LoggerFactory.getLogger(SyncRunnerStateReporter.class);
    private final WorkerSyncStatePort service;
    private final SyncReservedKeyJanitor janitor;

    public SyncRunnerStateReporter(WorkerSyncStatePort service, SyncReservedKeyJanitor janitor) {
        this.service = service;
        this.janitor = janitor;
    }

    /** An observation failure must not turn a resumable interruption into a terminal cursor purge. */
    static void recordRpo(Runnable write) {
        try {
            write.run();
        } catch (LeaseGuard.LeaseLostException | TargetCommandSession.FencingException | SyncBlockedException error) {
            throw error;
        } catch (RuntimeException error) {
            throw new SyncBlockedException("BLOCKED_RPO_UPDATE", "cannot persist RPO observation", error);
        }
    }

    public void transition(long taskId, SyncContractStatus target, Long rpo, String blockedReason, String error,
            String message) {
        WorkerSyncTask task = service.get(taskId);
        if (task.status() == target || !service.canTransitionTo(taskId, target)) {
            // A failure that cannot become the task's state — it was paused, cancelled, finished
            // or failed meanwhile — is still recorded, as an event alone (ADR-041 §2): the
            // status belongs to whoever set it, the reason belongs to the task's history.
            if (error != null) {
                log.warn("Sync task {} stays {}: a move to {} is not allowed, the failure is kept as an event "
                        + "alone: {}", taskId, task.status(), target, message);
                service.appendEngineEvent(taskId, message, "sync:runner");
            }
            return;
        }
        service.engineTransition(taskId, task.version(), target, rpo, blockedReason, safe(error), message,
                "sync:runner");
    }

    /**
     * Called by a runner that has reported FAILED and closed its channels: the attempt is over, so
     * its reserved keys are removed from the target (only if the control tables agree it ended).
     */
    public void purgeTargetIfTerminal(long taskId) {
        janitor.purgeIfTerminal(taskId);
    }

    private static String safe(String value) {
        return value == null ? null : value.substring(0, Math.min(value.length(), 1000));
    }
}
