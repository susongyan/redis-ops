package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;

/** Resolve task overrides against the worker defaults for both runners and their diagnostic line. */
record SyncApplyLimits(int workerFullConcurrency, int workerFullBatch, int workerIncrementalBatch,
        long fullBatchBytes, long segmentBytes, long connectTimeoutMs, long targetSocketTimeoutMs) {

    int fullConcurrency(WorkerSyncTask task) {
        return selected(task.fullApplyConcurrency(), workerFullConcurrency);
    }

    int fullBatch(WorkerSyncTask task) {
        return selected(task.fullApplyPipelineSize(), workerFullBatch);
    }

    /** Limit low-rate bursts to a fifth of a second's allowance, with room for at least one command. */
    int incrementalBatch(WorkerSyncTask task) {
        int requested = selected(task.incrementalApplyPipelineSize(), workerIncrementalBatch);
        long rate = task.rateLimitOps();
        return rate > 0 ? (int) Math.max(1, Math.min(requested, rate / 5)) : requested;
    }

    private static int selected(int task, int worker) {
        return task > 0 ? task : worker;
    }

    private static String source(int task) {
        return task > 0 ? "TASK" : "WORKER";
    }

    static long highWaterBytes(long spoolLimit) {
        return spoolLimit * 9 / 10;
    }

    /** Cluster restore concurrency is fixed at prepare. The other batch settings use the current task. */
    String logLine(boolean update, WorkerSyncTask task, WorkerSyncTask concurrencyTask, WorkerClusterMode target,
            int channels, long spoolPerChannel, long readerLimit, boolean memory, ReplicationLimits replication,
            long fsyncIntervalMs, long fsyncBatchBytes) {
        int requested = selected(task.incrementalApplyPipelineSize(), workerIncrementalBatch);
        int effective = incrementalBatch(task);
        boolean cluster = target == WorkerClusterMode.CLUSTER;
        long rate = task.rateLimitOps();
        long bandwidth = task.bandwidthLimitBytesPerSecond();
        return "SYNC_LIMITS taskId=" + task.id() + " event=" + (update ? "UPDATE" : "PREPARE")
                + " targetMode=" + target + " sourceChannels=" + channels + " bufferMode="
                + (memory ? "MEMORY" : "SPOOL")
                + " rateLimitOps=" + rate + " rateSource=" + (rate > 0 ? "TASK" : "UNLIMITED")
                + " bandwidthBytesPerSecond=" + bandwidth + " bandwidthSource=" + (bandwidth > 0 ? "TASK" : "UNLIMITED")
                + " requestedBatchCommands=" + requested + " batchSource=" + source(task.incrementalApplyPipelineSize())
                + " effectiveBatchCommands=" + effective + " batchClamp="
                + (effective < requested ? "RATE_BURST" : "NONE")
                + " batchBytes=" + replication.incrementalBatchMaxBytes()
                + " ioChunkCommands=" + TargetCommandSession.PIPELINE_IO_CHUNK_COMMANDS
                + " ioChunkBytes=" + TargetCommandSession.PIPELINE_IO_CHUNK_BYTES
                + " overlapWindowBytes=" + (cluster ? ReplicationLimits.DEFAULT_INCREMENTAL_BATCH_BYTES : 0)
                + " setConcurrency=" + (cluster ? "BATCH_MASTERS" : "SINGLE_TARGET")
                + " fullConcurrencyPerChannel=" + fullConcurrency(concurrencyTask)
                + " fullConcurrencySource=" + source(concurrencyTask.fullApplyConcurrency())
                + " fullBatchCommands=" + fullBatch(task) + " fullBatchSource=" + source(task.fullApplyPipelineSize())
                + " fullBatchBytes=" + fullBatchBytes + " spoolBytesPerChannel=" + spoolPerChannel
                + " segmentBytes=" + segmentBytes + " fsyncIntervalMs=" + fsyncIntervalMs
                + " fsyncBatchBytes=" + fsyncBatchBytes + " spoolHighWaterBytes=" + highWaterBytes(readerLimit)
                + " connectTimeoutMs=" + connectTimeoutMs + " targetSocketTimeoutMs=" + targetSocketTimeoutMs;
    }
}
