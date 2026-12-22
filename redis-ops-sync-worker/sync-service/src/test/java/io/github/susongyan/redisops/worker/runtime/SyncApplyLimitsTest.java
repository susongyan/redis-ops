package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class SyncApplyLimitsTest {
    private final SyncApplyLimits limits = new SyncApplyLimits(4, 90, 1000, 8192, 65536, 10000, 300000);

    @Test
    void lowRatesLimitBurstsWithoutReducingTheConfiguredRateOrSplittingOneCommand() {
        assertThat(limits.incrementalBatch(task(1003, 0, 0))).isEqualTo(200);
        assertThat(limits.incrementalBatch(task(1003, 128, 0))).isEqualTo(128);
        assertThat(limits.incrementalBatch(task(1, 128, 0))).isEqualTo(1);
        assertThat(limits.incrementalBatch(task(0, 128, 0))).isEqualTo(128);
        assertThat(limits.incrementalBatch(task(Long.MAX_VALUE, 128, 0))).isEqualTo(128);
    }

    @Test
    void prepareReportsWorkerDefaultsWithoutClaimingClusterOverlapOnSingleTargets() {
        var task = task(0, 0, 0);
        var line = limits.logLine(false, task, task, WorkerClusterMode.SENTINEL, 1, 131072, 131072, false,
                ReplicationLimits.defaults(), 0, 16384);
        assertThat(line).startsWith("SYNC_LIMITS taskId=42 event=PREPARE")
                .contains("targetMode=SENTINEL sourceChannels=1 bufferMode=SPOOL",
                        "rateLimitOps=0 rateSource=UNLIMITED", "bandwidthBytesPerSecond=0 bandwidthSource=UNLIMITED",
                        "requestedBatchCommands=1000 batchSource=WORKER effectiveBatchCommands=1000 batchClamp=NONE",
                        "overlapWindowBytes=0 setConcurrency=SINGLE_TARGET",
                        "fullConcurrencyPerChannel=4 fullConcurrencySource=WORKER fullBatchCommands=90 fullBatchSource=WORKER",
                        "fullBatchBytes=8192 spoolBytesPerChannel=131072 segmentBytes=65536 fsyncIntervalMs=0 fsyncBatchBytes=16384",
                        "spoolHighWaterBytes=117964 connectTimeoutMs=10000 targetSocketTimeoutMs=300000")
                .doesNotContain("private");
    }

    @Test
    void updateReportsLiveCapsAndTheClusterConcurrencyAllocatedAtPrepare() {
        var replication = new ReplicationLimits(8192, 128, 100, 16384, 2097152);
        var line = limits.logLine(true, task(1000, 512, 2), task(1000, 256, 8), WorkerClusterMode.CLUSTER, 3,
                262144, 262144, true, replication, 200, 32768);
        assertThat(line).startsWith("SYNC_LIMITS taskId=42 event=UPDATE")
                .contains("targetMode=CLUSTER sourceChannels=3 bufferMode=MEMORY", "rateLimitOps=1000 rateSource=TASK",
                        "bandwidthBytesPerSecond=104857600 bandwidthSource=TASK",
                        "requestedBatchCommands=512 batchSource=TASK effectiveBatchCommands=200 batchClamp=RATE_BURST",
                        "batchBytes=2097152 ioChunkCommands=1000 ioChunkBytes=1048576",
                        "overlapWindowBytes=4194304 setConcurrency=BATCH_MASTERS",
                        "fullConcurrencyPerChannel=8 fullConcurrencySource=TASK fullBatchCommands=60 fullBatchSource=TASK",
                        "spoolBytesPerChannel=262144", "spoolHighWaterBytes=235929")
                .doesNotContain("private");
    }

    private static WorkerSyncTask task(long rate, int incrementalBatch, int concurrency) {
        return new WorkerSyncTask(42L, "private", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"private:*\"]", "[]", "{}", "PRESERVE",
                rate, rate == 0 ? 0 : 104857600, 131072, concurrency, concurrency == 0 ? 0 : 60,
                incrementalBatch, "SPOOL", "START", true, "private", null, "private", null, null, 0,
                Instant.EPOCH, Instant.EPOCH, null);
    }
}
