package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.worker.domain.WorkerSyncFullProgress;
import io.github.susongyan.redisops.worker.domain.WorkerRuntimeObservation;
import io.github.susongyan.redisops.worker.domain.WorkerSyncChannelCheckpoint;
import io.github.susongyan.redisops.worker.domain.WorkerSyncMetricSnapshot;
import io.github.susongyan.redisops.worker.domain.WorkerSyncPrecheckReport;

/** Persistence operations used by the Worker data-plane execution path. */
public interface WorkerSyncExecutionPort {
    void appendTaskEvent(long taskId, String operator, String message);

    WorkerSyncPrecheckReport savePrecheck(WorkerSyncPrecheckReport report);

    void upsertFullProgress(WorkerSyncFullProgress progress);

    void upsertChannel(WorkerSyncChannelCheckpoint checkpoint);

    void saveMetric(WorkerSyncMetricSnapshot metric);
    /** Mirrors the latest RPO observation into the task; {@code null} empties it (ADR-043). */
    void updateTaskRpo(long taskId, Long rpoSeconds);

    void updateRuntimeObservation(WorkerRuntimeObservation observation);
}
