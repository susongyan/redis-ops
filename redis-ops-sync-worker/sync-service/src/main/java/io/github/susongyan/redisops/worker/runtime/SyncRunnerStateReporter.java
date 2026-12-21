package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import org.springframework.stereotype.Component;

@Component
public class SyncRunnerStateReporter {
    private final WorkerSyncStatePort service;
    private final SyncReservedKeyJanitor janitor;

    public SyncRunnerStateReporter(WorkerSyncStatePort service, SyncReservedKeyJanitor janitor) {
        this.service = service;
        this.janitor = janitor;
    }

    public void transition(long taskId, SyncContractStatus target, Long rpo, String blockedReason, String error,
            String message) {
        WorkerSyncTask task = service.get(taskId);
        if (task.status() == target || !service.canTransitionTo(taskId, target))
            return;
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
