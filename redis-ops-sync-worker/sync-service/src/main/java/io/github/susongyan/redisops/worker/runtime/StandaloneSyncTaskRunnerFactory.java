package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;

@Component
public class StandaloneSyncTaskRunnerFactory implements SyncTaskRunnerFactory {
    private final WorkerRedisConnectionProfilePort profiles;
    private final WorkerSyncExecutionPort sync;
    private final SyncRunnerStateReporter reporter;
    private final SpoolKeyProvider spoolKeys;
    private final RedisDataEndpointResolver endpoints;
    private final ObjectMapper json;
    private final Path dataDirectory;
    private final long segmentBytes;
    private final long fsyncIntervalMillis;
    private final long fsyncBatchBytes;
    private final Duration connectTimeout;
    private final Duration fullApplySocketTimeout;
    private final int fullApplyConcurrency;
    private final int fullApplyQueueCapacity;
    private final int fullApplyPipelineSize;
    private final int incrementalApplyPipelineSize;
    private final long fullApplyTransactionMaxBytes;
    private final long fullApplyQueueMaxBytes;
    private final Duration leaseSafetyMargin;
    private final Duration metricInterval;
    private final SplitKeySettings splitSettings;
    private final ReplicationLimits replicationLimits;
    private final boolean freshFullOnResume;
    private final boolean absoluteExpiry;
    private final MemoryInboxSettings memoryInbox;
    private final io.micrometer.core.instrument.MeterRegistry meters;

    @Autowired
    public StandaloneSyncTaskRunnerFactory(WorkerRedisConnectionProfilePort profiles, WorkerSyncExecutionPort sync,
            SyncRunnerStateReporter reporter, SpoolKeyProvider spoolKeys, RedisDataEndpointResolver endpoints,
            ObjectMapper json, io.micrometer.core.instrument.MeterRegistry meters,
            @Value("${sync.engine.data-dir:./data/sync}") Path dataDirectory,
            @Value("${sync.engine.segment-bytes:268435456}") long segmentBytes,
            @Value("${sync.engine.fsync-interval-ms:200}") long fsyncIntervalMillis,
            @Value("${sync.engine.fsync-batch-bytes:67108864}") long fsyncBatchBytes,
            @Value("${sync.engine.connect-timeout-ms:10000}") long connectTimeoutMillis,
            @Value("${sync.engine.full-apply-socket-timeout-ms:300000}") long fullApplySocketTimeoutMillis,
            @Value("${sync.engine.full-apply-concurrency:4}") int fullApplyConcurrency,
            @Value("${sync.engine.full-apply-queue-capacity:2000}") int fullApplyQueueCapacity,
            @Value("${sync.engine.full-apply-pipeline-size:1000}") int fullApplyPipelineSize,
            @Value("${sync.engine.incremental-apply-pipeline-size:1000}") int incrementalApplyPipelineSize,
            @Value("${sync.engine.full-apply-transaction-max-bytes:4194304}") long fullApplyTransactionMaxBytes,
            @Value("${sync.engine.full-apply-queue-max-bytes:67108864}") long fullApplyQueueMaxBytes,
            SplitKeySettingsConfig splitConfig,
            ReplicationLimitsConfig replicationLimitsConfig,
            @Value("${sync.engine.lease-safety-margin-ms:2000}") long leaseSafetyMarginMillis,
            @Value("${sync.engine.metric-interval-ms:1000}") long metricIntervalMillis,
            @Value("${sync.engine.resume-fresh-full-on-backlog-gap:true}") boolean freshFullOnResume,
            @Value("${sync.engine.absolute-expiry:true}") boolean absoluteExpiry,
            MemoryInboxConfig memoryInboxConfig) {
        this(profiles, sync, reporter, spoolKeys, endpoints, json, meters, dataDirectory, segmentBytes,
                fsyncIntervalMillis, fsyncBatchBytes, connectTimeoutMillis, fullApplySocketTimeoutMillis,
                fullApplyConcurrency, fullApplyQueueCapacity, fullApplyPipelineSize, incrementalApplyPipelineSize,
                fullApplyTransactionMaxBytes, fullApplyQueueMaxBytes, splitConfig,
                Objects.requireNonNull(replicationLimitsConfig, "replication limits config is required").limits(),
                leaseSafetyMarginMillis, metricIntervalMillis, freshFullOnResume, absoluteExpiry,
                Objects.requireNonNull(memoryInboxConfig, "memory inbox config is required").settings());
    }

    public StandaloneSyncTaskRunnerFactory(WorkerRedisConnectionProfilePort profiles, WorkerSyncExecutionPort sync,
            SyncRunnerStateReporter reporter, SpoolKeyProvider spoolKeys, RedisDataEndpointResolver endpoints,
            ObjectMapper json, io.micrometer.core.instrument.MeterRegistry meters,
            Path dataDirectory, long segmentBytes, long fsyncIntervalMillis, long fsyncBatchBytes,
            long connectTimeoutMillis, long fullApplySocketTimeoutMillis, int fullApplyConcurrency,
            int fullApplyQueueCapacity, int fullApplyPipelineSize, int incrementalApplyPipelineSize,
            long fullApplyTransactionMaxBytes, long fullApplyQueueMaxBytes,
            SplitKeySettingsConfig splitConfig, long leaseSafetyMarginMillis, long metricIntervalMillis) {
        this(profiles, sync, reporter, spoolKeys, endpoints, json, meters, dataDirectory, segmentBytes,
                fsyncIntervalMillis, fsyncBatchBytes, connectTimeoutMillis, fullApplySocketTimeoutMillis,
                fullApplyConcurrency, fullApplyQueueCapacity, fullApplyPipelineSize, incrementalApplyPipelineSize,
                fullApplyTransactionMaxBytes, fullApplyQueueMaxBytes, splitConfig, ReplicationLimits.defaults(),
                leaseSafetyMarginMillis, metricIntervalMillis, true, true, MemoryInboxSettings.defaults());
    }

    StandaloneSyncTaskRunnerFactory(WorkerRedisConnectionProfilePort profiles, WorkerSyncExecutionPort sync,
            SyncRunnerStateReporter reporter, SpoolKeyProvider spoolKeys, RedisDataEndpointResolver endpoints,
            ObjectMapper json, io.micrometer.core.instrument.MeterRegistry meters,
            Path dataDirectory, long segmentBytes, long fsyncIntervalMillis, long fsyncBatchBytes,
            long connectTimeoutMillis, long fullApplySocketTimeoutMillis, int fullApplyConcurrency,
            int fullApplyQueueCapacity, int fullApplyPipelineSize, int incrementalApplyPipelineSize,
            long fullApplyTransactionMaxBytes, long fullApplyQueueMaxBytes,
            SplitKeySettingsConfig splitConfig, ReplicationLimits replicationLimits,
            long leaseSafetyMarginMillis, long metricIntervalMillis, boolean freshFullOnResume,
            boolean absoluteExpiry, MemoryInboxSettings memoryInbox) {
        if (fullApplyConcurrency < 1 || fullApplyConcurrency > 64)
            throw new IllegalArgumentException("full apply concurrency must be between 1 and 64");
        if (fullApplyQueueCapacity < fullApplyConcurrency)
            throw new IllegalArgumentException("full apply queue capacity must be at least the concurrency");
        if (fullApplyPipelineSize < 1 || fullApplyPipelineSize > 10_000)
            throw new IllegalArgumentException("full apply pipeline size must be between 1 and 10000");
        if (incrementalApplyPipelineSize < 1 || incrementalApplyPipelineSize > 10_000)
            throw new IllegalArgumentException("incremental apply pipeline size must be between 1 and 10000");
        if (fullApplyTransactionMaxBytes < 1024)
            throw new IllegalArgumentException("full apply transaction max bytes must be at least 1024");
        if (fullApplyQueueMaxBytes < 1024)
            throw new IllegalArgumentException("full apply queue max bytes must be at least 1024");
        if (fullApplySocketTimeoutMillis < 1000)
            throw new IllegalArgumentException("full apply socket timeout must be at least 1000ms");
        if (leaseSafetyMarginMillis < 0)
            throw new IllegalArgumentException("lease safety margin cannot be negative");
        if (metricIntervalMillis < 1)
            throw new IllegalArgumentException("metric interval must be positive");
        if (fsyncIntervalMillis < 0)
            throw new IllegalArgumentException("fsync interval cannot be negative");
        if (fsyncBatchBytes < 1)
            throw new IllegalArgumentException("fsync batch bytes must be positive");
        this.profiles = profiles;
        this.sync = sync;
        this.reporter = reporter;
        this.spoolKeys = spoolKeys;
        this.endpoints = endpoints;
        this.json = json;
        this.dataDirectory = dataDirectory;
        this.segmentBytes = segmentBytes;
        this.fsyncIntervalMillis = fsyncIntervalMillis;
        this.fsyncBatchBytes = fsyncBatchBytes;
        this.connectTimeout = Duration.ofMillis(connectTimeoutMillis);
        this.fullApplySocketTimeout = Duration.ofMillis(fullApplySocketTimeoutMillis);
        this.fullApplyConcurrency = fullApplyConcurrency;
        this.fullApplyQueueCapacity = fullApplyQueueCapacity;
        this.fullApplyPipelineSize = fullApplyPipelineSize;
        this.incrementalApplyPipelineSize = incrementalApplyPipelineSize;
        this.fullApplyTransactionMaxBytes = fullApplyTransactionMaxBytes;
        this.fullApplyQueueMaxBytes = fullApplyQueueMaxBytes;
        this.leaseSafetyMargin = Duration.ofMillis(leaseSafetyMarginMillis);
        this.metricInterval = Duration.ofMillis(metricIntervalMillis);
        this.splitSettings = splitConfig.settings();
        this.replicationLimits = Objects.requireNonNull(replicationLimits, "replication limits are required");
        this.freshFullOnResume = freshFullOnResume;
        this.absoluteExpiry = absoluteExpiry;
        this.memoryInbox = Objects.requireNonNull(memoryInbox, "memory inbox settings are required");
        this.meters = meters;
    }

    /**
     * Whether the task's incremental commands pass through memory once its applier has caught up
     * (ADR-055): the task row's own mode, not the worker's. A MEMORY task may only be started once every
     * worker that may take it knows the mode - an older one ignores the column and spools, which is safe
     * for the data and not what the task asked for.
     */
    private static boolean usesMemory(WorkerSyncTask task) {
        return WorkerSyncTask.BUFFER_MODE_MEMORY.equals(task.bufferMode());
    }

    @Override
    public SyncTaskRunner create(WorkerSyncTask task, boolean recovery) {
        var policy = io.github.susongyan.redisops.sync.contract.SyncCommandPolicy.strict();
        // Reject incompatible tasks before acquiring credentials, opening Redis or claiming a runtime.
        if (task.commandPolicyJson() != null && !task.commandPolicyJson().isBlank()) {
            try {
                policy = json.readValue(task.commandPolicyJson(),
                        io.github.susongyan.redisops.sync.contract.SyncCommandPolicy.class);
                if (policy == null)
                    throw new IllegalArgumentException("missing policy");
            } catch (java.io.IOException | IllegalArgumentException invalid) {
                throw new SyncBlockedException("BLOCKED_UNSUPPORTED_COMMAND_POLICY",
                        "worker cannot execute the saved command policy");
            }
        }
        try (WorkerRedisConnectionProfile source = profiles.get(task.sourceClusterId());
                WorkerRedisConnectionProfile target = profiles.get(task.targetClusterId())) {
            if (policy.supportsMultiKey()) {
                requireMultiKeyVersion(source, task.sourceDb(), task.id(), policy);
                requireMultiKeyVersion(target, task.targetDb(), task.id(), policy);
            }
            if (source.mode() == WorkerClusterMode.CLUSTER || target.mode() == WorkerClusterMode.CLUSTER) {
                ClusterSyncTaskRunner runner = new ClusterSyncTaskRunner(task, recovery, profiles, sync, reporter,
                        spoolKeys, endpoints, json, dataDirectory, segmentBytes, connectTimeout,
                        fullApplySocketTimeout, fullApplyConcurrency, fullApplyQueueCapacity, fullApplyPipelineSize,
                        incrementalApplyPipelineSize, fullApplyTransactionMaxBytes, fullApplyQueueMaxBytes,
                        leaseSafetyMargin, metricInterval, splitSettings, meters);
                // Before prepare(): the policy and limits have to be in place when the first record is appended
                // (ADR-048 §2, ADR-051), and the memory pool when the first inbox is made (ADR-055).
                runner.configureSpoolFsync(fsyncIntervalMillis, fsyncBatchBytes);
                runner.configureReplicationLimits(replicationLimits);
                runner.configureResumePolicy(freshFullOnResume);
                runner.configureAbsoluteExpiry(absoluteExpiry);
                if (usesMemory(task))
                    runner.configureMemoryInbox(memoryInbox);
                return runner;
            }
        }
        StandaloneSyncTaskRunner runner = new StandaloneSyncTaskRunner(task, recovery, profiles, sync, reporter,
                spoolKeys, endpoints, json, dataDirectory, segmentBytes, connectTimeout, fullApplySocketTimeout,
                fullApplyConcurrency, fullApplyQueueCapacity, fullApplyPipelineSize, incrementalApplyPipelineSize,
                fullApplyTransactionMaxBytes, fullApplyQueueMaxBytes, leaseSafetyMargin, metricInterval,
                splitSettings, meters);
        runner.configureSpoolFsync(fsyncIntervalMillis, fsyncBatchBytes);
        runner.configureReplicationLimits(replicationLimits);
        runner.configureResumePolicy(freshFullOnResume);
        runner.configureAbsoluteExpiry(absoluteExpiry);
        if (usesMemory(task))
            runner.configureMemoryInbox(memoryInbox);
        return runner;
    }
    private void requireMultiKeyVersion(WorkerRedisConnectionProfile profile, int database, long taskId,
            io.github.susongyan.redisops.sync.contract.SyncCommandPolicy policy) {
        try {
            if (profile.mode() == WorkerClusterMode.CLUSTER) {
                for (var master : endpoints.resolveClusterMasters(profile)) {
                    try (var session = TargetCommandSession.clusterSlot(profile, master.endpoint(), taskId,
                            connectTimeout, fullApplySocketTimeout, "version-check", master.slotStart())) {
                        session.requireMultiKeyVersion(policy);
                    }
                }
            } else {
                try (var session = new TargetCommandSession(profile, endpoints.resolvePrimary(profile), database,
                        taskId, connectTimeout, fullApplySocketTimeout)) {
                    session.requireMultiKeyVersion(policy);
                }
            }
        } catch (java.io.IOException unavailable) {
            throw new SyncBlockedException("BLOCKED_VERSION_CHECK_UNAVAILABLE",
                    "cannot verify Redis version before execution");
        }
    }
}
