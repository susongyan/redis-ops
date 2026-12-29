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

    /** Pacing controls when a batch can start. Only the configured Pipeline controls its length. */
    int incrementalBatch(WorkerSyncTask task) {
        return selected(task.incrementalApplyPipelineSize(), workerIncrementalBatch);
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
        int effective = incrementalBatch(task);
        boolean cluster = target == WorkerClusterMode.CLUSTER;
        long rate = task.rateLimitOps();
        long bandwidth = task.bandwidthLimitBytesPerSecond();
        return "SYNC_LIMITS taskId=" + task.id() + " event=" + (update ? "UPDATE" : "PREPARE")
                + " targetMode=" + target + " sourceChannels=" + channels + " bufferMode="
                + (memory ? "MEMORY" : task.bufferMode())
                + " rateLimitOps=" + rate + " rateSource=" + (rate > 0 ? "TASK" : "UNLIMITED")
                + " bandwidthBytesPerSecond=" + bandwidth + " bandwidthSource=" + (bandwidth > 0 ? "TASK" : "UNLIMITED")
                + " effectiveBatchCommands=" + effective + " batchSource=" + source(task.incrementalApplyPipelineSize())
                + " maxFrameBytes=" + replication.maxFrameBytes()
                + " transactionMaxCommands=" + replication.transactionMaxCommands()
                + " transactionMaxBytes=" + replication.transactionMaxBytes()
                + " ioChunking=NONE"
                + " pipelineWait=" + (cluster ? "SOURCE_PREFIX_OR_BATCH" : "SINGLE_TARGET_PIPELINE")
                + " targetConcurrency=" + (cluster ? "SHARED_TARGET_MASTERS" : "SINGLE_TARGET")
                + (cluster
                        ? " pipelineScope=TARGET_MASTER pipelineRelease=REPLY pipelineCapacity=QUEUED_AND_INFLIGHT rateScope=TARGET_MASTER bandwidthBasis=TARGET_RESP"
                        : "")
                + " fullConcurrencyPerChannel=" + fullConcurrency(concurrencyTask)
                + " fullConcurrencySource=" + source(concurrencyTask.fullApplyConcurrency())
                + " fullBatchCommands=" + fullBatch(task) + " fullBatchSource=" + source(task.fullApplyPipelineSize())
                + " fullBatchBytes=" + fullBatchBytes
                + (memory
                        ? " sourceInput=PSYNC_DIRECT spoolBytesPerChannel=0 spoolHighWaterBytes=0"
                        : " spoolBytesPerChannel=" + spoolPerChannel
                                + " segmentBytes=" + segmentBytes + " fsyncIntervalMs=" + fsyncIntervalMs
                                + " fsyncBatchBytes=" + fsyncBatchBytes + " spoolHighWaterBytes="
                                + highWaterBytes(readerLimit))
                + " connectTimeoutMs=" + connectTimeoutMs + " targetSocketTimeoutMs=" + targetSocketTimeoutMs;
    }
}
