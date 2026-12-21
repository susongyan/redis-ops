package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "sync.engine.enabled", havingValue = "true", matchIfMissing = true)
public class NativeSyncRecoveryWorker {
    private static final Logger log = LoggerFactory.getLogger(NativeSyncRecoveryWorker.class);
    private final WorkerSyncStatePort sync;
    private final NativeSyncCoordinator coordinator;

    public NativeSyncRecoveryWorker(WorkerSyncStatePort sync, NativeSyncCoordinator coordinator) {
        this.sync = sync;
        this.coordinator = coordinator;
    }

    @Scheduled(fixedDelayString = "${sync.engine.recovery-scan-interval-ms:2000}")
    public void recoverExpiredRuntimes() {
        if (coordinator.isAtCapacity())
            return;
        for (var task : sync.findExpiredRecoverableTasks(10)) {
            if (coordinator.isAtCapacity())
                return;
            try {
                coordinator.recover(task);
            } catch (RuntimeException error) {
                // Another worker may have won the atomic MySQL claim, or one candidate hit a
                // transient error — keep scanning remaining candidates (ADR-050).
                log.warn("sync recovery scan skipped task {}: {}", task.id(), FailureDetail.describe(error));
            }
        }
    }
}
