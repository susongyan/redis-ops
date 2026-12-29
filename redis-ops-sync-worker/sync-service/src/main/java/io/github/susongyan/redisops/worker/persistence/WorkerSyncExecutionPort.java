package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.worker.domain.WorkerSyncFullProgress;
import io.github.susongyan.redisops.worker.domain.WorkerRuntimeObservation;
import io.github.susongyan.redisops.worker.domain.WorkerSyncChannelCheckpoint;
import io.github.susongyan.redisops.worker.domain.WorkerSyncMetricSnapshot;

/** Persistence operations used by the Worker data-plane execution path. */
public interface WorkerSyncExecutionPort {
    void appendTaskEvent(long taskId, String operator, String message);

    void upsertFullProgress(WorkerSyncFullProgress progress);

    /**
     * Drops every progress row of one channel's full sync in an epoch, so that an attempt that starts
     * over (the RDB re-applied on a resume, a full redone for a channel whose source can no longer
     * continue it) reports its own numbers: the upsert keeps {@code GREATEST(old, new)} (ADR-052).
     */
    void deleteFullProgress(long taskId, String fullSyncEpoch, String channelId);

    /** Persist and verify all source anchors in one transaction before the first Cluster import. */
    void registerSourceChannels(java.util.List<WorkerSyncChannelCheckpoint> channels, String epoch, long generation);

    /** Identity only. The target checkpoint still decides whether a channel can continue. */
    java.util.List<WorkerSyncChannelCheckpoint> sourceChannels(long taskId);

    void upsertChannel(WorkerSyncChannelCheckpoint checkpoint);

    /** A late report from a superseded runtime must not overwrite a Cluster slot assignment. */
    void upsertChannel(WorkerSyncChannelCheckpoint checkpoint, String epoch, long generation);

    void saveMetric(WorkerSyncMetricSnapshot metric);
    /** Mirrors the latest RPO observation into the task; {@code null} empties it (ADR-043). */
    void updateTaskRpo(long taskId, Long rpoSeconds);

    void updateRuntimeObservation(WorkerRuntimeObservation observation);
}
