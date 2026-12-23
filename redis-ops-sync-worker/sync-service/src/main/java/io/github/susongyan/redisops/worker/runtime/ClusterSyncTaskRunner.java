package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncCommandPolicy;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.domain.WorkerSyncChannelCheckpoint;
import io.github.susongyan.redisops.worker.domain.WorkerRuntimeObservation;
import io.github.susongyan.redisops.worker.domain.WorkerSyncMetricSnapshot;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.*;
import io.github.susongyan.redisops.worker.protocol.CommandPlan.PlannedCommand.ReplayFamily;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/**
 * Multi-channel runner used whenever either side is Redis Cluster. Every source master owns an independent PSYNC
 * channel and spool. Each source keeps its own anchor for fence and cursor. Incremental business
 * writes share task-wide connections by target master (ADR-075).
 */
final class ClusterSyncTaskRunner implements SyncTaskRunner {
    private static final Logger log = LoggerFactory.getLogger(ClusterSyncTaskRunner.class);
    private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {
    };
    // channelFailed() tears down the channel workers but keeps the managed entry warm so the
    // resume finds it; these phases can only continue through a fresh recovery runner.
    private static final Set<String> TORN_DOWN_PHASES = Set.of("BLOCKED", "FAILED", "CANCELLED", "FINISHED",
            "LEASE_LOST");
    /** The least time between two task events of the same kind of the memory phase (ADR-055). */
    private static final long MEMORY_EVENT_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);

    /** The memory phase's back-pressure as a channel's reader sees it (ADR-055), each a task event, throttled. */
    private enum MemoryEvent {
        STALLED, DISCONNECTED, RECONNECTED
    }

    private final WorkerSyncTask task;
    private final boolean recovery;
    private final WorkerRedisConnectionProfilePort profiles;
    private final WorkerSyncExecutionPort sync;
    private final SyncRunnerStateReporter reporter;
    private final SpoolKeyProvider spoolKeys;
    private final RedisDataEndpointResolver endpoints;
    private final ObjectMapper json;
    private final Path dataDirectory;
    private final SyncApplyLimits applyLimits;
    /** When a channel's spool makes an appended record durable (ADR-048 §2); the factory sets it before prepare(). */
    private long fsyncIntervalMillis = EncryptedSpool.DEFAULT_FSYNC_INTERVAL_MILLIS;
    private long fsyncBatchBytes = EncryptedSpool.DEFAULT_FSYNC_BATCH_BYTES;
    private final Duration connectTimeout;
    private final Duration fullApplySocketTimeout;
    private final int fullQueueCapacity;
    private final long fullQueueMaxBytes;
    private final Duration metricInterval;
    private final LeaseGuard leaseGuard;
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final AtomicBoolean paused = new AtomicBoolean();
    private final AtomicInteger activeApplies = new AtomicInteger();
    private final Object applyGate = new Object();
    private final ApplyPacer applyPacer;
    private final List<Channel> channels = new CopyOnWriteArrayList<>();
    private final AtomicLong lastRpoMirrorNanos = new AtomicLong();
    private volatile WorkerSyncTask limits;
    private volatile String phase = "CREATED";
    /** Flips true only after all channels and in-flight applies have finished closing (ADR-050). */
    private volatile boolean channelsClosed;
    private volatile TargetFence fence;
    private volatile long generation;
    private volatile boolean finishing;
    private volatile String lastFailure;
    private WorkerRedisConnectionProfile sourceProfile;
    private WorkerRedisConnectionProfile targetProfile;
    private volatile ClusterTargetChannels targetChannels;
    /** ADR-045 Class A downgrade incremental rewriter; stays NOOP on same-version and upgrade runs. */
    private TargetDialectRewriter dialectRewriter = TargetDialectRewriter.NOOP;
    /** ADR-044 §3: whether every target master is Redis 7.0+ and can load Redis Functions. */
    private boolean targetSupportsFunctions = true;
    /**
     * Relative TTLs rewritten into absolute ones on the source's clock (ADR-053); DISABLED until
     * {@link #prepare()} knows what the target takes.
     */
    private volatile RelativeExpiryRewriter absoluteExpiry = RelativeExpiryRewriter.DISABLED;
    /** Whether relative TTLs are rewritten as absolute ones (ADR-053); set before prepare(), on by default. */
    private volatile boolean absoluteExpiryEnabled = true;
    /** Incremental frame, argument and transaction ceilings (ADR-051); set before prepare(). */
    private ReplicationLimits replicationLimits = ReplicationLimits.defaults();
    /** A resume starts a cursor-less channel's full sync over when the source cannot continue it (ADR-052). */
    private volatile boolean freshFullOnResume = true;
    /**
     * The memory phase of a MEMORY task (ADR-055): null for a SPOOL task, whose commands all go to
     * the disk. The pool is the task's, shared by every channel; set before prepare().
     */
    private volatile MemoryInboxPool memoryPool;
    private volatile long memorySwitchBytes;
    private volatile long memoryParkNanos;
    private final SplitKeySettings splitSettings;
    private final SyncFlowMetrics flowMetrics;
    private final io.micrometer.core.instrument.MeterRegistry meters;

    ClusterSyncTaskRunner(WorkerSyncTask task, boolean recovery, WorkerRedisConnectionProfilePort profiles,
            WorkerSyncExecutionPort sync, SyncRunnerStateReporter reporter, SpoolKeyProvider spoolKeys,
            RedisDataEndpointResolver endpoints, ObjectMapper json, Path dataDirectory, long segmentBytes,
            Duration connectTimeout, Duration fullApplySocketTimeout, int fullConcurrency,
            int fullQueueCapacity, int fullPipelineSize, int incrementalPipelineSize,
            long fullTransactionBytes, long fullQueueMaxBytes, Duration leaseSafetyMargin, Duration metricInterval,
            SplitKeySettings splitSettings, io.micrometer.core.instrument.MeterRegistry meters) {
        this.task = task;
        this.recovery = recovery;
        this.profiles = profiles;
        this.sync = sync;
        this.reporter = reporter;
        this.spoolKeys = spoolKeys;
        this.endpoints = endpoints;
        this.json = json;
        this.dataDirectory = dataDirectory;
        this.applyLimits = new SyncApplyLimits(fullConcurrency, fullPipelineSize, incrementalPipelineSize,
                fullTransactionBytes, segmentBytes, connectTimeout.toMillis(), fullApplySocketTimeout.toMillis());
        this.connectTimeout = connectTimeout;
        this.fullApplySocketTimeout = fullApplySocketTimeout;
        this.fullQueueCapacity = fullQueueCapacity;
        this.fullQueueMaxBytes = fullQueueMaxBytes;
        this.metricInterval = metricInterval;
        this.splitSettings = splitSettings;
        this.meters = meters;
        this.flowMetrics = new SyncFlowMetrics(meters);
        this.applyPacer = new ApplyPacer(meters.timer("sync_apply_pacer_wait"));
        this.leaseGuard = new LeaseGuard(leaseSafetyMargin);
        this.limits = task;
    }

    @Override
    public void prepare() {
        if (task.id() == null || task.fullSyncEpoch() == null || task.fullSyncEpoch().isBlank())
            throw new IllegalStateException("persisted task and full sync epoch are required");
        try {
            sourceProfile = profiles.get(task.sourceClusterId());
            targetProfile = profiles.get(task.targetClusterId());
            if (sourceProfile.mode() != WorkerClusterMode.CLUSTER && targetProfile.mode() != WorkerClusterMode.CLUSTER)
                throw new IllegalStateException("Cluster runner requires a Cluster source or target");
            if (sourceProfile.mode() == WorkerClusterMode.CLUSTER && task.sourceDb() != 0
                    || targetProfile.mode() == WorkerClusterMode.CLUSTER && task.targetDb() != 0)
                throw new SyncBlockedException("BLOCKED_INVALID_DATABASE", "Redis Cluster supports DB 0 only");
            KeyFilter filter = new KeyFilter(patterns(task.includePatternsJson()),
                    patterns(task.excludePatternsJson()));
            List<SourceSpec> sources = sourceSpecs();
            // Start each source router from the same target snapshot. Anchors remain source-local.
            var targetMasters = TargetEncodingResolver.resolveMasters(targetProfile, endpoints, "target");
            TargetEncodingResolver.TargetDialect dialect = TargetEncodingResolver.resolveTargetDialect(
                    sourceProfile, sources.stream().map(SourceSpec::endpoint).toList(),
                    targetProfile,
                    targetMasters.stream().map(RedisDataEndpointResolver.ClusterMaster::endpoint).toList(),
                    endpoints, task.id());
            dialectRewriter = dialect.rewriter();
            targetSupportsFunctions = dialect.targetSupportsFunctions();
            absoluteExpiry = new RelativeExpiryRewriter(absoluteExpiryEnabled,
                    dialect.targetSupportsSetAbsoluteTtl());
            if (targetProfile.mode() == WorkerClusterMode.CLUSTER)
                targetChannels = new ClusterTargetChannels(targetProfile, task.id(), connectTimeout,
                        fullApplySocketTimeout, leaseGuard, this::incrementalBatchSize, meters);
            long perChannelLimit = Math.max(applyLimits.segmentBytes(),
                    task.spoolLimitBytes() / Math.max(1, sources.size()));
            int taskConcurrency = applyLimits.fullConcurrency(task);
            // Lanes are borrowed dynamically: each channel may run the full task budget. Skewed channels
            // are not starved by a static division, and channels that finish restore release their lanes
            // for the remaining ones. Concurrent apply writes are serialized per target master connection,
            // so the effective concurrency is bounded by the target topology.
            int perChannelQueue = Math.max(1,
                    (int) Math.ceil((double) fullQueueCapacity / sources.size()));
            long perChannelQueueMaxBytes = Math.max(1024, fullQueueMaxBytes / sources.size());
            for (SourceSpec source : sources) {
                Channel channel = new Channel(source, filter, perChannelLimit, taskConcurrency,
                        Math.max(perChannelQueue, taskConcurrency), perChannelQueueMaxBytes);
                channels.add(channel);
                channel.initialize(targetMasters);
            }
            phase = "PREPARED";
            logLimits(limits, false);
        } catch (IOException error) {
            close();
            throw new UncheckedIOException("cannot prepare Cluster sync runner", error);
        } catch (RuntimeException error) {
            close();
            throw error;
        }
    }

    /**
     * A fresh start carries a new full sync epoch and supersedes the finished attempt, so the
     * previous attempt's own-task keys (fence/checkpoint/cursor/full progress, spread across
     * slots and channels) are stale state that would block fence publication or checkpoint
     * writes. Recovery must never clean - it continues the current attempt.
     */
    @Override
    public void prepareFreshTarget() {
        requirePrepared();
        if (recovery || !"PREPARED".equals(phase))
            throw new IllegalStateException("only a fresh full sync can clear target metadata");
        try {
            SyncReservedKeyJanitor.deleteOwnReservedKeys(targetProfile, task, endpoints, connectTimeout,
                    fullApplySocketTimeout, leaseGuard);
        } catch (IOException error) {
            throw new UncheckedIOException("cannot prepare fresh Cluster target", error);
        }
    }

    @Override
    public void leaseAcquired(WorkerSyncRuntime runtime) {
        generation = runtime.fencingGeneration();
        Duration remaining = Duration.between(Instant.now(), runtime.leaseUntil());
        leaseGuard.grant(remaining.isNegative() || remaining.isZero() ? Duration.ofMillis(1) : remaining);
        fence = new TargetFence(task.fullSyncEpoch(), generation, runtime.runtimeId(), runtime.leaseOwner(),
                Instant.now());
        for (Channel channel : channels)
            channel.setFence(fence);
    }

    @Override
    public void leaseRenewed(Duration duration) {
        leaseGuard.renew(duration);
    }

    @Override
    public void revokeLease() {
        leaseGuard.revoke();
        closeQuietly(targetChannels);
    }

    @Override
    public void assertLeaseValid() {
        leaseGuard.assertValid();
    }

    @Override
    public void start() {
        requirePrepared();
        phase = "FENCE_PUBLISHING";
        for (Channel channel : channels)
            channel.start(false);
        phase = "FULL_SYNCING";
        reporter.transition(task.id(), SyncContractStatus.FULL_SYNCING, null, null, null,
                "Cluster source channels started");
    }

    @Override
    public void pause() {
        synchronized (applyGate) {
            paused.set(true);
        }
        phase = "PAUSING";
        waitForApplies();
        phase = "PAUSED";
    }

    @Override
    public boolean drain(Duration timeout) {
        // A torn-down or finishing runner has nothing in flight a cancel could cut: finish() drains
        // on its own and a failure already closed the channels.
        if (cancelled.get() || finishing || TORN_DOWN_PHASES.contains(phase))
            return true;
        synchronized (applyGate) {
            paused.set(true);
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        if (!awaitIdleApplies(timeout) || channels.stream().anyMatch(channel -> channel.outage.unconfirmedWrite()))
            return false;
        // Each paused channel writes a cursor a skipped batch deferred before anything else; after
        // the drain the lease is revoked, so this is the last chance (ADR-040 §3).
        while (channels.stream().anyMatch(Channel::cursorDeferred) && !cancelled.get()) {
            if (System.nanoTime() >= deadline)
                return false;
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
        return true;
    }

    @Override
    public void resume() {
        requirePrepared();
        synchronized (applyGate) {
            paused.set(false);
        }
        phase = "RESUMING";
        for (Channel channel : channels)
            channel.start(true);
    }

    @Override
    public boolean resumableInPlace() {
        return !TORN_DOWN_PHASES.contains(phase);
    }

    @Override
    public boolean occupiesSlot() {
        return !channelsClosed;
    }

    @Override
    public void finish() {
        finishing = true;
        for (Channel channel : channels)
            channel.finish();
        phase = "FINISHED";
    }

    @Override
    public void cancel() {
        leaseGuard.revoke();
        cancelled.set(true);
        closeQuietly(targetChannels);
        synchronized (applyGate) {
            paused.set(false);
        }
        for (Channel channel : channels)
            channel.close();
        phase = "CANCELLED";
    }

    @Override
    public void updateLimits(WorkerSyncTask task) {
        limits = task;
        applyPacer.limitsUpdated(task.rateLimitOps(), task.bandwidthLimitBytesPerSecond());
        var targets = targetChannels;
        if (targets != null)
            targets.limitsUpdated();
        logLimits(task, true);
    }

    private void logLimits(WorkerSyncTask current, boolean update) {
        if (!channels.isEmpty()) {
            long perChannel = channels.getFirst().spoolLimit;
            log.info(applyLimits.logLine(update, current, task, targetProfile.mode(), channels.size(),
                    perChannel, perChannel, memoryPool != null, replicationLimits,
                    fsyncIntervalMillis, fsyncBatchBytes));
        }
    }

    /**
     * Per-frame and transaction ceilings (ADR-051). To be called before
     * {@link #prepare()}; the defaults are {@link ReplicationLimits#defaults()}.
     */
    public void configureReplicationLimits(ReplicationLimits replicationLimits) {
        this.replicationLimits = Objects.requireNonNull(replicationLimits, "replication limits are required");
    }

    /**
     * Whether a resume starts the full sync of a channel over when the source cannot continue it
     * and the target holds no cursor of the channel (ADR-052). To be called before
     * {@link #prepare()}; on by default.
     */
    public void configureResumePolicy(boolean freshFullOnResume) {
        this.freshFullOnResume = freshFullOnResume;
    }

    /**
     * Whether relative TTLs ({@code EXPIRE}, {@code SET … EX}, …) are rewritten into absolute ones on
     * the source's clock before they reach the target (ADR-053). To be called before
     * {@link #prepare()}; the default is on.
     */
    public void configureAbsoluteExpiry(boolean enabled) {
        this.absoluteExpiryEnabled = enabled;
    }

    /**
     * That the task's incremental commands, once each channel's applier has caught up, pass through
     * memory alone (ADR-055): the pool's budget per task - one pool, shared by every channel, a hot
     * shard may use it whole - the backlog to switch below and the time a stalled reader waits before
     * it drops its link. To be called before {@link #prepare()}; without it every command goes to the
     * spool.
     */
    public void configureMemoryInbox(MemoryInboxSettings settings) {
        Objects.requireNonNull(settings, "memory inbox settings are required");
        this.memoryPool = new MemoryInboxPool(settings.budgetBytes());
        this.memorySwitchBytes = settings.switchBytes();
        this.memoryParkNanos = TimeUnit.MILLISECONDS.toNanos(settings.parkMillis());
    }

    /**
     * When the spool of every channel makes an appended record durable (ADR-048 §2): fdatasync every
     * {@code intervalMillis}, or once {@code batchBytes} are appended without one; an interval of 0
     * makes every record durable before its append returns. To be called before {@link #prepare()};
     * the defaults are the spool's.
     */
    public void configureSpoolFsync(long intervalMillis, long batchBytes) {
        if (intervalMillis < 0)
            throw new IllegalArgumentException("fsync interval cannot be negative");
        if (batchBytes < 1)
            throw new IllegalArgumentException("fsync batch bytes must be positive");
        this.fsyncIntervalMillis = intervalMillis;
        this.fsyncBatchBytes = batchBytes;
    }

    /**
     * Commands per incremental batch on a channel (ADR-040 §3), live and replay alike. Read on every batch,
     * so a changed task row applies without a restart; a larger batch is one longer pipeline per target
     * node and a larger replay window after an uncertain result.
     */
    private int incrementalBatchSize() {
        return applyLimits.incrementalBatch(limits);
    }

    @Override
    public String phase() {
        return phase;
    }

    @Override
    public long observe(SyncFlowMetrics.Reading reading) {
        return channels.stream().mapToLong(c -> reading.value(c.spool, c.source, c.received.get(), c.applied.get()))
                .sum();
    }

    @Override
    public long spoolBytes() {
        return channels.stream().mapToLong(Channel::spoolBytes).sum();
    }

    String lastFailure() {
        return lastFailure;
    }

    @Override
    public void close() {
        try {
            leaseGuard.revoke();
            cancelled.set(true);
            closeQuietly(targetChannels);
            for (Channel channel : channels)
                channel.close();
            closeQuietly(sourceProfile);
            closeQuietly(targetProfile);
        } finally {
            channelsClosed = true;
        }
    }

    private List<SourceSpec> sourceSpecs() throws IOException {
        if (sourceProfile.mode() != WorkerClusterMode.CLUSTER) {
            RedisEndpoint endpoint = endpoints.resolvePrimary(sourceProfile);
            return List.of(new SourceSpec("source", endpoint, ClusterTargetRouter.allSlots()));
        }
        List<RedisDataEndpointResolver.ClusterMaster> ranges = endpoints.resolveClusterMasters(sourceProfile);
        Map<String, SourceSpecBuilder> grouped = new LinkedHashMap<>();
        for (RedisDataEndpointResolver.ClusterMaster range : ranges) {
            String identity = range.endpoint().host() + "-" + range.endpoint().port();
            String channel = "master-" + identity.replaceAll("[^A-Za-z0-9._-]", "_");
            SourceSpecBuilder builder = grouped.computeIfAbsent(identity,
                    ignored -> new SourceSpecBuilder(channel, range.endpoint()));
            if (!builder.endpoint.equals(range.endpoint()))
                throw new SyncBlockedException("BLOCKED_CLUSTER_TOPOLOGY",
                        "one Cluster master identity resolved to multiple endpoints");
            builder.slots.set(range.slotStart(), range.slotEnd() + 1);
        }
        return grouped.values().stream().map(SourceSpecBuilder::build).toList();
    }

    private List<String> patterns(String value) {
        try {
            return json.readValue(value, STRING_LIST);
        } catch (IOException error) {
            throw new IllegalArgumentException("invalid sync key filter", error);
        }
    }

    private SyncCommandPolicy commandPolicy() {
        try {
            return json.readValue(task.commandPolicyJson(), SyncCommandPolicy.class);
        } catch (IOException error) {
            throw new IllegalArgumentException("invalid sync command policy", error);
        }
    }

    private void requirePrepared() {
        if (channels.isEmpty() || generation < 1)
            throw new IllegalStateException("Cluster runner is not prepared and leased");
    }

    private void waitForApplies() {
        if (!awaitIdleApplies(Duration.ofSeconds(30)))
            throw new IllegalStateException("timed out waiting for Cluster target applies");
    }

    /** Waits for in-flight target applies to finish; false when the timeout passed first. */
    private boolean awaitIdleApplies(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (activeApplies.get() > 0) {
            if (System.nanoTime() >= deadline)
                return false;
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
        return true;
    }

    private void beforeApply() {
        while (!cancelled.get()) {
            leaseGuard.assertValid();
            synchronized (applyGate) {
                if (!paused.get()) {
                    activeApplies.incrementAndGet();
                    return;
                }
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
        throw new CancellationException("Cluster runner stopped");
    }

    private void afterApply() {
        activeApplies.decrementAndGet();
    }

    private synchronized void channelFullRedone() {
        // A resume that redoes a channel's full sync is a full sync again, for as long as that
        // takes (ADR-052). The coordinator reports FULL_SYNCING at RESUMING when the task has an
        // unfinished channel; the runtime phase follows here for whichever way the resume came
        // about. The channel's own entry into incremental replication moves the phase on again.
        if (cancelled.get())
            return;
        if ("RESUMING".equals(phase))
            phase = "FULL_SYNCING";
    }

    private synchronized void channelIncremental() {
        // A channel that is still draining while another one failed must not move the phase on.
        if (cancelled.get())
            return;
        if (channels.stream().allMatch(Channel::incremental)) {
            phase = "INCR_SYNCING";
            reporter.transition(task.id(), SyncContractStatus.INCR_SYNCING, null, null, null,
                    "all Cluster source channels entered incremental replication");
        }
    }

    private synchronized void channelCaughtUp() {
        if (cancelled.get())
            return;
        if (channels.stream().allMatch(Channel::caughtUp)) {
            phase = "CAUGHT_UP";
            reporter.transition(task.id(), SyncContractStatus.CAUGHT_UP, 0L, null, null,
                    "all Cluster source channels caught up");
        }
    }

    private synchronized void channelFailed(Channel channel, Throwable error) {
        if (cancelled.get())
            return;
        if (error instanceof TransientReplicationException transientSource)
            error = new SyncBlockedException("BLOCKED_SOURCE_TRANSIENT", transientSource.getMessage());
        // The phase the failure happened in: every record of it names it (ADR-041 §2).
        String failedIn = phase;
        boolean blocked = error instanceof SyncBlockedException;
        String detail = FailureDetail.lastError(failedIn, error);
        // Revocation closes shared sockets before cancel(). An interrupted group can surface as
        // cancellation or I/O failure instead of LeaseLostException while another worker takes over.
        if (error instanceof TargetCommandSession.FencingException || error instanceof LeaseGuard.LeaseLostException
                || generation > 0 && !leaseGuard.valid()) {
            // Another runtime owns the target now. This runner steps aside without touching the
            // task: the task's status belongs to the new owner, and a FAILED here would purge the
            // very fence and cursor it runs on.
            phase = "LEASE_LOST";
            leaseGuard.revoke();
            lastFailure = channel.spec.channel() + " (" + channel.sourceEndpoint + "): " + detail;
            log.warn("Cluster sync task {} channel {} lost the target fence or lease in {}: {}", task.id(),
                    channel.spec.channel(), failedIn, detail);
            try {
                sync.updateRuntimeObservation(new WorkerRuntimeObservation(task.id(),
                        fence == null ? "" : fence.workerId(), "LEASE_LOST",
                        fence == null ? null : fence.generation(), fence == null ? null : fence.publishedAt(), null,
                        detail));
                sync.appendTaskEvent(task.id(), "sync:runner",
                        "OLD_WORKER_REJECTED generation=" + generation + " reason=" + detail);
            } finally {
                teardownChannelsAfterFailure(channel);
            }
            return;
        }
        channel.fullProgress.failed();
        lastFailure = channel.spec.channel() + " (" + channel.sourceEndpoint + ", RDB "
                + channel.fullRdbBytes + " bytes): " + detail;
        log.error("Cluster sync task {} channel {} {} in {} ({}); received offset {}, applied offset {}",
                task.id(), channel.spec.channel(), blocked ? "blocked" : "failed", failedIn, lastFailure,
                channel.received.get(), channel.applied.get(), error);
        String outcome = "Cluster channel " + (blocked ? "blocked: " : "failed: ") + channel.spec.channel()
                + " (" + failedIn + "): ";
        try {
            if (blocked) {
                SyncCommandObservations.blocked();
                phase = "BLOCKED";
                reporter.transition(task.id(), SyncContractStatus.BLOCKED, null,
                        ((SyncBlockedException) error).reason(), detail, FailureDetail.event(outcome, error));
            } else {
                phase = "FAILED";
                reporter.transition(task.id(), SyncContractStatus.FAILED, null, null, detail,
                        FailureDetail.event(outcome, error));
            }
        } finally {
            try {
                // The runner stays managed until the task leaves BLOCKED/FAILED, so nothing of the
                // failed channel may be left open behind it; channelsClosed flips only after all
                // channels and in-flight applies have closed (ADR-050).
                cancelled.set(true);
                closeQuietly(targetChannels);
                channel.abandon();
                for (Channel value : channels)
                    if (value != channel)
                        value.close();
                awaitIdleApplies(Duration.ofSeconds(5));
                // Only a failed task is over: BLOCKED keeps its keys for resume/restart-full. After
                // the channels are closed no apply can write a cursor behind the purge.
                if (!blocked)
                    reporter.purgeTargetIfTerminal(task.id());
            } finally {
                channelsClosed = true;
            }
        }
    }

    private void teardownChannelsAfterFailure(Channel failedChannel) {
        try {
            cancelled.set(true);
            closeQuietly(targetChannels);
            failedChannel.abandon();
            for (Channel value : channels)
                if (value != failedChannel)
                    value.close();
            awaitIdleApplies(Duration.ofSeconds(5));
        } finally {
            channelsClosed = true;
        }
    }

    /** The failure's cause chain, outer message first (ADR-041 §2). */
    private static String safe(Throwable error) {
        return FailureDetail.describe(error);
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null)
            return;
        try {
            closeable.close();
        } catch (Exception ignored) {
            // Best effort during lifecycle cleanup.
        }
    }

    private final class Channel implements AutoCloseable {
        private final SourceSpec spec;
        private final String logChannel;
        private final KeyFilter filter;
        private final CommandPlanner planner;
        private final SourceExecutionBatcher transactionBatcher;
        private final SourceTransactionPlanner transactionPlanner;
        private final int restoreConcurrency;
        private final int restoreQueueCapacity;
        private final long restoreQueueMaxBytes;
        private final long spoolLimit;
        /**
         * Replaced when a resume redoes the channel's full sync inside the same epoch (ADR-052):
         * the spool of the earlier attempt is closed and a fresh one takes over its directory.
         * Volatile: {@link #channelFailed(Channel, Throwable)} closes it from another channel's
         * thread.
         */
        private volatile EncryptedSpool spool;
        /**
         * The reader's handover to the applier (ADR-054): every command on disk, the applier reads its batches
         * from the spool.
         */
        private volatile IncrementalInbox inbox;
        // Applier only. A look-ahead read which hit a boundary is already out of the inbox.
        private List<ReplicationCommand> readAhead;
        /** Replaced together with the spool it reads from (ADR-052); volatile for the same reason. */
        private volatile FullSyncProgressTracker fullProgress;
        private final io.micrometer.core.instrument.DistributionSummary windowReads;
        private final io.micrometer.core.instrument.DistributionSummary confirmedWindowWrites;
        private final io.micrometer.core.instrument.Timer windowCursorTime;
        private final io.micrometer.core.instrument.Counter splitFallback;
        private final io.micrometer.core.instrument.Counter expiryRewritten;
        private final io.micrometer.core.instrument.Counter expiryUnavailable;
        private final ExecutorService executor;
        private final AtomicLong received = new AtomicLong(-1);
        private final AtomicLong applied = new AtomicLong(-1);
        /** Cursor write deferred by fully skipped batches (ADR-040 §3); apply thread only. */
        private final DeferredCursor deferredCursor = new DeferredCursor();
        /** Where the target cursor was last confirmed: the spool is pruned no further than this. */
        private volatile long persisted = -1;
        private final AtomicBoolean stopped = new AtomicBoolean();
        private final SpoolTargetRecovery outage = new SpoolTargetRecovery(leaseGuard, applyGate, activeApplies,
                paused, () -> finishing || cancelled.get() || stopped.get(), this::saveMetric);
        private volatile boolean incremental;
        /**
         * The full data is on the target and the applier works on the stream: only now does {@code applied}
         * mean what the offset watermark compares it with.
         */
        private volatile boolean live;
        private volatile boolean caughtUp;
        /** What the last sample concluded about an RPO of zero; read by {@link #mirrorRpo()} of any channel. */
        private volatile boolean rpoProvenZero;
        private volatile int sourceDatabase;
        private volatile String replicationId;
        private volatile long fullRdbBytes;
        private volatile RedisEndpoint sourceEndpoint;
        private volatile SourceReplicationSession source;
        /** This channel's reader only: its source link was dropped by the memory phase's back-pressure (ADR-055). */
        private boolean sourceParked;
        /** This channel's reader only: the memory phase's back-pressure before each read (ADR-055). */
        private final MemoryBackpressure backpressure = new MemoryBackpressure();
        /** This channel's reader only: when each kind of the memory phase's events was last written (ADR-055). */
        private final long[] memoryEventNanos = new long[MemoryEvent.values().length];
        private volatile TargetCommandSession singleTarget;
        /** The source's replication offset as the reader last read it (ADR-043 §2); it decides an RPO of zero. */
        private volatile SourceOffsetWatermark watermark;
        private volatile ClusterTargetRouter routedTarget;
        private volatile Future<?> pipeline;
        private volatile Future<?> reader;
        private volatile TargetFence channelFence;
        private final SpoolPressure spoolPressure = new SpoolPressure();
        private long lastMetricNanos;
        private long lastSummaryNanos;
        private long lastReceivedMetric;
        private long lastAppliedMetric;
        private Instant lastMetricAt = Instant.now();

        private Channel(SourceSpec spec, KeyFilter filter, long spoolLimit, int restoreConcurrency,
                int restoreQueueCapacity, long restoreQueueMaxBytes) {
            this.spec = spec;
            // The persisted channel name embeds the endpoint. Use the anchor slot in timing logs and thread names.
            this.logChannel = "slot-" + spec.slots().nextSetBit(0);
            this.filter = filter;
            this.restoreConcurrency = restoreConcurrency;
            this.restoreQueueCapacity = restoreQueueCapacity;
            this.restoreQueueMaxBytes = restoreQueueMaxBytes;
            this.spoolLimit = spoolLimit;
            this.sourceEndpoint = spec.endpoint();
            this.planner = new CommandPlanner(filter, targetProfile.mode() == WorkerClusterMode.CLUSTER,
                    commandPolicy(), task.sourceDb(), targetSupportsFunctions);
            this.transactionBatcher = commandPolicy().supportsTransactions()
                    ? new SourceExecutionBatcher(replicationLimits.transactionMaxCommands(),
                            replicationLimits.transactionMaxBytes())
                    : null;
            this.transactionPlanner = new SourceTransactionPlanner(filter,
                    targetProfile.mode() == WorkerClusterMode.CLUSTER,
                    commandPolicy(), task.sourceDb());
            this.spool = newSpool(recovery);
            this.inbox = newInbox();
            this.fullProgress = newTracker();
            this.windowReads = meters.summary("sync_cluster_window_source_commands");
            this.confirmedWindowWrites = meters.summary("sync_cluster_window_checkpoint_commands");
            this.windowCursorTime = meters.timer("sync_cluster_window_cursor_time");
            this.splitFallback = meters.counter("sync_split_fallback_total", "channel", spec.channel());
            this.expiryRewritten = meters.counter("sync_absolute_expiry_rewritten_total", "channel",
                    spec.channel());
            this.expiryUnavailable = meters.counter("sync_absolute_expiry_unavailable_total", "channel",
                    spec.channel());
            // No memory phase event as yet: the first of each kind is written whenever it comes.
            Arrays.fill(memoryEventNanos, System.nanoTime() - MEMORY_EVENT_INTERVAL_NANOS);
            this.executor = Executors.newFixedThreadPool(2, runnable -> {
                Thread thread = new Thread(runnable, "redis-cluster-sync-" + task.id() + "-" + logChannel);
                thread.setDaemon(true);
                return thread;
            });
        }

        private void initialize(List<RedisDataEndpointResolver.ClusterMaster> targetMasters) throws IOException {
            spool.prepare();
            // What the process before left of the receive-time index, as far as the spool holds
            // durably (ADR-053): the commands it replays first keep their absolute TTLs.
            inbox.load();
            if (targetProfile.mode() == WorkerClusterMode.CLUSTER)
                routedTarget = new ClusterTargetRouter(targetProfile, endpoints, task.id(), spec.channel(),
                        connectTimeout, fullApplySocketTimeout, this::targetEvent, targetMasters, targetChannels);
            else
                singleTarget = new TargetCommandSession(targetProfile, targetMasters.getFirst().endpoint(),
                        task.targetDb(), task.id(), connectTimeout, fullApplySocketTimeout, spec.channel());
            watermark = new SourceOffsetWatermark(this::watermarkSession,
                    meters.counter("sync_source_watermark_failed_total", "channel", spec.channel()),
                    failure -> {
                        // At most once a minute per channel: it explains a missing RPO without a
                        // task event of any other kind.
                        String line = "SOURCE_OFFSET_WATERMARK_UNREADABLE error="
                                + SourceOffsetWatermark.describe(failure);
                        log.warn("Cluster sync task {} channel {}: {}", task.id(), spec.channel(), line);
                        if (channelFence != null)
                            targetEvent(line);
                    },
                    meters.counter("sync_source_clock_unavailable_total", "channel", spec.channel()));
        }

        private void setFence(TargetFence fence) {
            this.channelFence = fence;
        }

        private void start(boolean resume) {
            // The coordinator moves the task to INCR_SYNCING for the resume (ADR-040 §3, 2026-12-08):
            // the catch-up is reported again from here. A skipped-only backlog (an idle source's PING)
            // would otherwise never leave the flag, and the task stayed in INCR_SYNCING until the next
            // real write.
            if (resume)
                caughtUp = false;
            if (pipeline != null && !pipeline.isDone())
                return;
            pipeline = executor.submit(() -> run(resume || recovery));
        }

        private void run(boolean recover) {
            try {
                TargetCommandSession.FencePublication publication = publishFence();
                if (recover) {
                    runRecovering(publication);
                    return;
                }
                freshFull();
            } catch (Throwable error) {
                stopped.set(true);
                channelFailed(this, error);
            }
        }

        private ReplicationReply.FullResync requestFullSync(String refusal) throws IOException {
            long started = System.nanoTime();
            source = openSource();
            logFullStage("SOURCE_OPEN", started);
            // startFull() includes authentication, REPLCONF, PSYNC and the wait for the RDB bulk header.
            started = System.nanoTime();
            ReplicationReply reply = source.startFull(task.id(), logChannel);
            if (!(reply instanceof ReplicationReply.FullResync full))
                throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC", refusal);
            logFullStage("HANDSHAKE_TO_RDB_HEADER", started);
            return full;
        }

        private void logFullStage(String stage, long startedNanos) {
            log.info("SYNC_FULL_STAGE taskId={} channel={} stage={} elapsedMs={}", task.id(), logChannel,
                    stage, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos));
        }

        /** The pipeline of a start: a FULLRESYNC from the source, then everything behind it. */
        private void freshFull() throws Exception {
            ReplicationReply.FullResync full = requestFullSync("new Cluster channel did not receive FULLRESYNC");
            replicationId = full.replicationId();
            received.set(full.offset());
            applied.set(full.offset());
            persisted = full.offset();
            spoolAndApply(full);
        }

        /**
         * Behind a FULLRESYNC answer: the RDB into the spool and onto the target, then the commands
         * the reader spooled meanwhile, then the live stream.
         */
        private void spoolAndApply(ReplicationReply.FullResync full) throws Exception {
            fullProgress.startReceiving(full.transfer().length());
            long receiveStarted = System.nanoTime();
            fullRdbBytes = source.spoolRdb(full, spool, fullProgress::received);
            fullProgress.rdbReceived(fullRdbBytes);
            spool.saveFullMetadata(full.replicationId(), full.offset());
            logFullStage("RDB_RECEIVE_AND_SPOOL", receiveStarted);
            source.acknowledge(full.offset());
            source.startAckSender(flowMetrics);
            source.readTimeout(Duration.ofSeconds(1));
            reader = executor.submit(this::readLoop);
            applyRdb(full.offset());
            applyLive();
        }

        /**
         * A resume asks the source to continue the channel before anything is applied again
         * (ADR-052): the backlog moves on while an RDB or a spool is replayed, so a link made
         * behind them was refused for a gap the replay itself created. The reader streams from the
         * continuation into the spool meanwhile, and the applier skips what the reader appends
         * behind the replay (ADR-049: a re-delivered command is harmless). The offset asked for is
         * the spool's end, where a replay of the spool would have stopped.
         */
        private void runRecovering(TargetCommandSession.FencePublication publication) throws Exception {
            Optional<TargetCheckpoint> cursor = publication.checkpoint();
            long baseOffset = -1;
            long continuation;
            if (cursor.isPresent()) {
                TargetCheckpoint targetCheckpoint = cursor.get();
                replicationId = targetCheckpoint.replicationId();
                sourceDatabase = targetCheckpoint.sourceDatabase();
                applied.set(targetCheckpoint.appliedOffset());
                persisted = targetCheckpoint.appliedOffset();
                outage.confirmed(targetCheckpoint);
                // Its full sync ended earlier in this epoch: it counts for the phase once every
                // channel does.
                incremental = true;
                continuation = continuationOffset(targetCheckpoint.appliedOffset());
            } else {
                EncryptedSpool.FullMetadata metadata = spool.fullMetadata().orElse(null);
                if (metadata == null) {
                    // Nothing of this channel's full sync is on this disk (the attempt ran on
                    // another worker): the full sync is all there is to do.
                    if (!freshFullOnResume)
                        throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC",
                                "channel has no target checkpoint or local full RDB spool");
                    freshFullOnResume("SPOOL_METADATA_MISSING", -1);
                    return;
                }
                replicationId = metadata.replicationId();
                baseOffset = metadata.baseOffset();
                applied.set(baseOffset);
                persisted = baseOffset;
                continuation = continuationOffset(baseOffset);
            }
            received.set(continuation);
            try {
                connectPartial(continuation, true, "source channel backlog cannot continue at offset " + continuation);
            } catch (SyncBlockedException refused) {
                // A channel without a cursor has nothing to lose but time: its slots on the target
                // are a partial RESTORE of an RDB the source sends whole again.
                if (!"BLOCKED_REQUIRES_FULL_RESYNC".equals(refused.reason()) || cursor.isPresent()
                        || !freshFullOnResume)
                    throw refused;
                freshFullOnResume("SOURCE_BACKLOG_GAP", continuation);
                return;
            }
            if (cursor.isEmpty()) {
                restartFullProgress();
                applyRdb(baseOffset);
            }
            applyLive();
        }

        /**
         * The full sync of a channel without a target cursor starts over inside the same epoch
         * (ADR-052): the source cannot continue the stream the spool ended at, or nothing of the
         * full sync is on this disk. The spool of the earlier attempt is closed and its directory
         * wiped under the lock, as the start that began the epoch wiped it (ADR-047); the fence
         * published above stays, it belongs to this runtime. No FLUSH: the target reset is the
         * start's alone (PRESERVE semantics, see ADR-052).
         */
        private void freshFullOnResume(String reason, long continuationOffset) throws Exception {
            closeQuietly(source);
            source = null;
            closeQuietly(spool);
            spool = newSpool(false);
            spool.prepare();
            inbox = newInbox();
            fullProgress = newTracker();
            sync.deleteFullProgress(task.id(), task.fullSyncEpoch(), spec.channel());
            ReplicationReply.FullResync full = requestFullSync("full resync on resume did not receive FULLRESYNC");
            targetEvent("FULL_RESYNC_STARTED channel=" + spec.channel() + " reason=" + reason
                    + " continuationOffset=" + continuationOffset + " fromReplId=" + replicationId
                    + " toReplId=" + full.replicationId() + " sourceOffset=" + full.offset());
            channelFullRedone();
            replicationId = full.replicationId();
            received.set(full.offset());
            applied.set(full.offset());
            persisted = full.offset();
            spoolAndApply(full);
        }

        /**
         * The rows of the attempt whose RDB is re-applied are dropped first: the upsert keeps the
         * greater count (ADR-052), so the replay would otherwise look like no progress at all. The
         * RDB is already on the disk, so the new attempt starts with all of it received.
         */
        private void restartFullProgress() throws IOException {
            sync.deleteFullProgress(task.id(), task.fullSyncEpoch(), spec.channel());
            fullProgress = newTracker();
            long rdbBytes = spool.rdbBytes();
            fullProgress.startReceiving(rdbBytes);
            fullProgress.rdbReceived(rdbBytes);
            fullRdbBytes = rdbBytes;
        }

        /**
         * Where a resume asks the source to continue the channel: the spool's last durable record and
         * where the target stopped, whichever is further. In the memory phase the disk ends behind
         * the target (ADR-055): what was applied from the queue is not on it, and the source is asked
         * to continue from the cursor then, as from a record.
         */
        private long continuationOffset(long fallback) {
            long durableEnd = spool.durableEndOffset();
            return durableEnd >= 0 ? Math.max(durableEnd, fallback) : fallback;
        }

        private void notifyAck() {
            var session = source;
            if (session != null)
                session.progressChanged();
        }

        private EncryptedSpool newSpool(boolean continuing) {
            EncryptedSpool spool = new EncryptedSpool(dataDirectory, task.id(), spec.channel(),
                    task.fullSyncEpoch(), continuing, spoolKeys.taskKey(task.id()), spoolKeys.encryption(),
                    applyLimits.segmentBytes(), spoolLimit);
            spool.metrics(flowMetrics);
            spool.onDurable(this::notifyAck);
            spool.fsyncPolicy(fsyncIntervalMillis, fsyncBatchBytes);
            spool.limitCommandReads(replicationLimits.spoolRecordReadLimitBytes(),
                    replicationLimits.maxArguments());
            return spool;
        }

        private IncrementalInbox newInbox() {
            var journalFailed = meters.counter("sync_receive_time_journal_failed_total", "channel",
                    spec.channel());
            // The switch may be turned while the task runs, and the watermark is made by initialize(),
            // after the constructor: both are read as they stand at every publish (ADR-053).
            IncrementalInbox inbox = new IncrementalInbox(spool, received, applied::get,
                    () -> absoluteExpiryEnabled, () -> {
                        SourceOffsetWatermark current = watermark;
                        return current == null ? SourceOffsetWatermark.NO_READING : current.clockOffsetMillis();
                    },
                    count -> journalFailed.increment(count));
            // A MEMORY task may leave the disk behind once its applier has caught up (ADR-055); every
            // inbox of the task starts on the disk, whatever a resume finds.
            if (memoryPool != null)
                inbox.enableMemoryPhase(memoryPool, memorySwitchBytes);
            return inbox;
        }

        /**
         * Relative TTLs first, the target dialect after (ADR-053): the dialect may split what the first
         * left. Counts what was rewritten, and the candidates left relative for want of a source time.
         * Each command is dated at its own offset — a transaction's commands each at their own — and
         * at the unit's end where the plan kept no offset.
         */
        private CommandPlan withAbsoluteExpiry(CommandPlan plan, long endOffset) {
            RelativeExpiryRewriter rewriter = absoluteExpiry;
            if (!rewriter.enabled())
                return plan;
            RelativeExpiryRewriter.Outcome outcome = rewriter.rewrite(plan,
                    offset -> sourceTimeFor(offset >= 0 ? offset : endOffset));
            if (outcome.rewritten() > 0)
                expiryRewritten.increment(outcome.rewritten());
            if (outcome.candidates() > outcome.rewritten())
                expiryUnavailable.increment(outcome.candidates() - outcome.rewritten());
            return outcome.plan();
        }

        /**
         * The source's wall clock when the command ending at {@code endOffset} was received, in
         * milliseconds (ADR-053), or {@code -1} when nothing is known of it: a replay from before the
         * oldest note kept — this process's own, or the one the process before left in the spool's
         * directory — or a source whose clock the reader has not read yet.
         */
        private long sourceTimeFor(long endOffset) {
            return inbox.sourceTimeMillis(endOffset);
        }

        private FullSyncProgressTracker newTracker() {
            return new FullSyncProgressTracker(task.id(), task.fullSyncEpoch(), spec.channel(),
                    restoreConcurrency, sync);
        }

        /**
         * The fence and the cursor it is published against come back in one window (ADR-040 §2);
         * the cursor is the recovery entry point, no second read follows. A lost reply costs one
         * more attempt on a fresh session, and a refusal that clears by itself (CLUSTERDOWN while
         * the target Cluster regroups) is waited out, both with {@link FencePublicationRetry}.
         */
        private TargetCommandSession.FencePublication publishFence() {
            leaseGuard.assertValid();
            try {
                return new FencePublicationRetry(this::publishFenceOnce, this::reopenTarget, leaseGuard,
                        this::targetEvent).publish();
            } catch (IOException error) {
                // Unreachable after the retry: block and keep the keys (ADR-040 §2), so a resume
                // continues from the cursor instead of a failed task's fresh full sync.
                throw new SyncBlockedException("BLOCKED_TARGET_UNREACHABLE",
                        "the target cannot be reached to publish the fence", error);
            }
        }

        private TargetCommandSession.FencePublication publishFenceOnce() throws IOException {
            if (routedTarget != null)
                return routedTarget.publishFences(spec.slots(), channelFence, leaseGuard);
            return singleTarget.publishFence(channelFence, leaseGuard);
        }

        /** A Cluster target re-pulls its topology here, so a retry after MOVED / ASK routes to the new owner. */
        private void reopenTarget() throws IOException {
            if (routedTarget != null) {
                routedTarget.reopen();
                return;
            }
            closeQuietly(singleTarget);
            singleTarget = new TargetCommandSession(targetProfile, endpoints.resolvePrimary(targetProfile),
                    task.targetDb(), task.id(), connectTimeout, fullApplySocketTimeout, spec.channel());
        }

        /** Target-protocol events of this channel (resends, refused commands); the actor is the fence owner. */
        private void targetEvent(String line) {
            sync.appendTaskEvent(task.id(), "sync:" + channelFence.workerId(), line);
        }

        private void applyRdb(long baseOffset) throws IOException {
            long applyStarted = System.nanoTime();
            if (routedTarget != null)
                applyClusterRdb();
            else
                applySingleRdb();
            TargetCheckpoint checkpoint = checkpoint(baseOffset);
            TargetCheckpoint confirmed = routedTarget != null
                    ? routedTarget.initializeFullCheckpoint(spec.slots(), checkpoint, channelFence, leaseGuard)
                    : singleTarget.apply(List.of(), checkpoint, channelFence, leaseGuard);
            outage.confirmed(confirmed);
            applied.set(confirmed.appliedOffset());
            notifyAck();
            persisted = confirmed.appliedOffset();
            logFullStage("RDB_APPLY_AND_CHECKPOINT", applyStarted);
            fullProgress.completed();
            spool.discardFullRdb();
            incremental = true;
            updateChannel("INCR_SYNCING");
            channelIncremental();
        }

        private void applyClusterRdb() throws IOException {
            try (var restores = new ClusterFullRestorePool(routedTarget, leaseGuard,
                    restoreConcurrency,
                    restoreQueueCapacity, restoreQueueMaxBytes,
                    applyLimits.fullBatch(limits), applyLimits.fullBatchBytes(),
                    ClusterSyncTaskRunner.this::beforeApply,
                    ClusterSyncTaskRunner.this::afterApply, fullProgress::applied)) {
                try (var input = spool.openRdb()) {
                    // Split events never fire with a null writer: a null options keeps the parser legacy.
                    SplitOptions options = splitOptions();
                    try (SplitKeyRestoreWriter splitWriter = options == null
                            ? null
                            : new SplitKeyRestoreWriter(new ClusterSplitChannel(routedTarget),
                                    task.id(), spec.channel(), channelFence, leaseGuard, splitSettings,
                                    ClusterSyncTaskRunner.this::beforeApply,
                                    ClusterSyncTaskRunner.this::afterApply, fullProgress, sync, meters)) {
                        parseRdb(input, restores::submit, payload -> routedTarget.loadFunction(payload,
                                leaseGuard), splitWriter, options);
                    }
                }
                restores.awaitCompletion();
            }
        }

        private void applySingleRdb() throws IOException {
            try (var restores = new FullRestorePool(targetProfile, endpoints, task.targetDb(), task.id(),
                    spec.channel(), connectTimeout, fullApplySocketTimeout, restoreConcurrency,
                    restoreQueueCapacity, restoreQueueMaxBytes,
                    applyLimits.fullBatch(limits), applyLimits.fullBatchBytes(), channelFence, leaseGuard,
                    ClusterSyncTaskRunner.this::beforeApply, ClusterSyncTaskRunner.this::afterApply,
                    fullProgress::applied)) {
                try (var input = spool.openRdb()) {
                    SplitOptions options = splitOptions();
                    try (SplitKeyRestoreWriter splitWriter = options == null
                            ? null
                            : new SplitKeyRestoreWriter(new StandaloneSplitChannel(targetProfile, endpoints,
                                    task.targetDb(), task.id(), spec.channel(), connectTimeout,
                                    fullApplySocketTimeout),
                                    task.id(), spec.channel(), channelFence, leaseGuard, splitSettings,
                                    ClusterSyncTaskRunner.this::beforeApply,
                                    ClusterSyncTaskRunner.this::afterApply, fullProgress, sync, meters)) {
                        parseRdb(input, restores::submit,
                                payload -> singleTarget.loadFunction(payload, channelFence, leaseGuard),
                                splitWriter, options);
                    }
                }
                restores.awaitCompletion();
            }
        }

        private SplitOptions splitOptions() {
            // Both gates must hold (design doc §3): engine-side threshold and task-side allowSafeSplit.
            return splitSettings.enabled() && commandPolicy().allowSafeSplit()
                    ? splitSettings.toParserOptions()
                    : null;
        }

        private void parseRdb(java.io.InputStream input, RestoreConsumer restores, FunctionConsumer functions,
                SplitKeyRestoreWriter splitWriter, SplitOptions options) throws IOException {
            try {
                RdbStreamParser parser = new RdbStreamParser(input);
                // Asked for the target's version behind the RDB header, when the source is above
                // RDB 9; payloads are then encoded for it (ADR-041 §1).
                parser.parse(event -> {
                    try {
                        boolean accepted = applyRdbEvent(event, restores, functions, splitWriter);
                        fullProgress.parsed(parser.position(), accepted);
                    } catch (IOException error) {
                        throw new UncheckedIOException(error);
                    }
                }, options, new TargetEncodingResolver(targetProfile, endpoints, task.id(), spec.channel()));
                fullProgress.parsingComplete(parser.position());
                if (options != null)
                    splitFallback.increment(parser.decodeFallbacks());
            } catch (UncheckedIOException error) {
                throw error.getCause();
            }
        }

        private boolean applyRdbEvent(RdbEvent event, RestoreConsumer restores, FunctionConsumer functions,
                SplitKeyRestoreWriter splitWriter) throws IOException {
            boolean accepted = false;
            if (event instanceof RdbEvent.KeyValue keyValue
                    && keyValue.database() == task.sourceDb()
                    && filter.accepts(keyValue.key())
                    && sourceOwns(keyValue.key())) {
                restores.accept(new TargetCommandSession.RestoreRequest(keyValue.key(),
                        keyValue.absoluteExpireMillis(), keyValue.dumpPayload()));
                accepted = true;
            } else if (event instanceof RdbEvent.FunctionLibrary function) {
                functions.accept(function.payload());
            } else if (event instanceof RdbEvent.BigKeyValueBegin begin) {
                if (splitWriter == null)
                    throw new IllegalStateException("split begin without a split writer");
                if (begin.database() == task.sourceDb() && filter.accepts(begin.key())
                        && sourceOwns(begin.key()))
                    splitWriter.begin(begin);
                else
                    splitWriter.skipPassively(); // filtered out or another channel's slot
                accepted = true;
            } else if (event instanceof RdbEvent.KeyElement element) {
                splitWriter.element(element);
            } else if (event instanceof RdbEvent.BigKeyValueEnd end) {
                splitWriter.end(end);
            } else if (event instanceof RdbEvent.SkippedKey skipped) {
                splitWriter.skipped(skipped);
            }
            return accepted;
        }

        private boolean sourceOwns(byte[] key) {
            return sourceProfile.mode() != WorkerClusterMode.CLUSTER || spec.slots().get(RedisSlot.of(key));
        }

        private void readLoop() {
            while (!cancelled.get() && !stopped.get()) {
                try {
                    leaseGuard.assertValid();
                    // Finishing exits at the first boundary outside any transaction, rather than
                    // waiting for a 1s stream silence that a busy source never hits. Never cuts
                    // MULTI...EXEC: a MULTI still lying in the spool, not yet seen by the applier's
                    // assembler, is seen here by the stream's own state. What was read is on disk;
                    // the applier hands it all out before it ends (ADR-054).
                    if (finishing && !inbox.insideTransaction()
                            && (transactionBatcher == null || !transactionBatcher.hasOpenTransaction()))
                        return;
                    // The memory phase's budget stands before each read (ADR-055); it also makes a parked
                    // link again. Null ends the reader: finishing with the link down, cancelled or stopped.
                    if (sourceParked || inbox.inMemoryPhase()) {
                        leaseGuard.assertValid();
                        if (!awaitMemoryRoom())
                            return;
                    }
                    ReplicationCommand command = source.readCommand();
                    leaseGuard.assertValid();
                    long publishStart = System.nanoTime();
                    inbox.publish(command);
                    flowMetrics.published(command, publishStart);
                    source.acknowledge(command.endOffset());
                    watermark.read();
                    updateChannelThrottled();
                    // The wait for room ends where the applier can catch up to. Never inside a
                    // transaction: its commands are applied as a whole, so what lies behind an open
                    // MULTI gives no space back until its EXEC is read. The rest of it is read on,
                    // within the tenth of the limit the wait leaves (more than that blocks the channel,
                    // in the spool's append). What the wait seals comes back as soon as it is applied;
                    // the idle applier asks for it. Nine tenths of this channel's own limit, the one
                    // its spool is held to: of the task's, the spool's would have blocked first.
                    if (!inbox.insideTransaction())
                        while (!cancelled.get() && !stopped.get() && !finishing
                                && spool.bytes() >= spoolHighWaterBytes()) {
                            leaseGuard.assertValid();
                            inbox.sealForPressure();
                            Thread.sleep(100);
                        }
                } catch (SocketTimeoutException timeout) {
                    // The connection owns the ACK heartbeat independently of reads.
                    if (finishing)
                        return;
                    // Read-only, and it keeps its failures to itself: nothing of it may end up in
                    // the reader Future and leave the applier waiting on an empty inbox.
                    watermark.read();
                } catch (RespProtocolException | SyncBlockedException unsafe) {
                    stopped.set(true);
                    channelFailed(this, unsafe);
                    return;
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (LeaseGuard.LeaseLostException error) {
                    // Nothing is left to renew the lease: a reader that reconnected here asked the
                    // source for a PSYNC and logged a stack trace every turn, for as long as the
                    // control loop did not notice (2026-12-20, live ⑧ of ADR-055: 7.6 GB of log in
                    // an hour). channelFailed steps aside as every lease loss does.
                    stopped.set(true);
                    channelFailed(this, error);
                    return;
                } catch (Throwable error) {
                    if (cancelled.get() || stopped.get() || finishing)
                        return;
                    log.warn("Cluster sync task {} channel {}: source read interrupted at offset {}, reconnecting",
                            task.id(), spec.channel(), received.get(), error);
                    try {
                        reconnect(received.get(), "source channel backlog cannot continue after disconnect at offset "
                                + received.get());
                        linkRestored();
                    } catch (Exception reconnectFailure) {
                        // reconnect() also raises unchecked failures (PSYNC answered FULLRESYNC or
                        // an error, source topology changed). Escaping readLoop here used to vanish
                        // into the reader Future: dead reader, idle applier, task frozen while the
                        // lease keeps renewing.
                        reconnectFailure.addSuppressed(error);
                        stopped.set(true);
                        channelFailed(this, reconnectFailure);
                        return;
                    }
                }
            }
        }

        private void applyLive() throws Exception {
            // The inbox reads (applied, received] via its ReplayCursor, including an inherited
            // spool or writes received during RESTORE. Keep the initial catch-up on disk.
            long replayThrough = received.get();
            live = true;
            while (!cancelled.get() && !stopped.get()) {
                if (paused.get()) {
                    pausedTurn();
                    continue;
                }
                if (applied.get() >= replayThrough)
                    switchToMemoryIfNeeded();
                List<ReplicationCommand> batch = inbox.next(incrementalBatchSize(),
                        TimeUnit.MILLISECONDS.toNanos(250));
                if (batch.isEmpty()) {
                    flushDeferredCursorIfDue();
                    // The prune behind the last batch may have been throttled, and a reader waiting on
                    // the spool limit for the space of what it sealed has nothing else to wait for.
                    spool.pruneCommandsThrough(persisted);
                } else {
                    do {
                        readAhead = null;
                        applyBatch(batch);
                        batch = readAhead;
                    } while (batch != null);
                }
                if (readerLost()) {
                    // readLoop only returns on its own while finishing, cancelled or stopped. Done
                    // otherwise means its failure escaped the loop: fail the channel instead of
                    // polling an empty inbox forever while the lease keeps renewing.
                    Throwable failure = readerFailure();
                    stopped.set(true);
                    channelFailed(this, failure != null
                            ? failure
                            : new SyncBlockedException(
                                    "BLOCKED_SOURCE_READER_EXITED",
                                    "source reader exited while the channel is running"));
                    return;
                }
                if (finishing && (reader == null || reader.isDone()) && inbox.drained()) {
                    if (transactionBatcher != null) {
                        try {
                            transactionBatcher.endOfInput();
                        } catch (SourceTransactionAssembler.AssemblyException incomplete) {
                            throw new SyncBlockedException(incomplete.reason(), incomplete.detail());
                        } catch (IllegalStateException incomplete) {
                            throw new SyncBlockedException(incomplete.getMessage(), "source ended inside transaction");
                        }
                    }
                    flushDeferredCursor();
                    if (applied.get() >= received.get())
                        return;
                }
                if (!caughtUp && applied.get() == received.get() && inbox.drained()) {
                    caughtUp = true;
                    channelCaughtUp();
                }
                saveMetric();
            }
        }

        /**
         * The applier's switch to the memory phase (ADR-055), once the backlog behind it is below the
         * switch bytes and the stream stands outside a transaction: from here the reader queues what
         * it receives against the task's pool instead of writing it to the disk. Not while finishing -
         * the rest of the stream is the spool's - and once only: the inbox never goes back. The switch
         * point is {@code at}; what is on disk up to it is replayed as before and pruned as it is applied.
         */
        private void switchToMemoryIfNeeded() throws IOException {
            if (memoryPool == null || finishing || inbox.inMemoryPhase())
                return;
            long split = inbox.switchToMemory();
            if (split < 0)
                return;
            targetEvent("INCREMENTAL_BUFFER_SWITCHED channel=" + spec.channel() + " at=" + split + " lagBytes="
                    + inbox.lagBytes() + " budgetBytes=" + memoryPool.budgetBytes());
            // The disk of what was applied so far goes now: the spool takes nothing more.
            spool.pruneCommandsThrough(persisted);
        }

        /**
         * The memory phase's back-pressure, before each read (ADR-055), by {@link MemoryBackpressure}:
         * at the budget, outside a transaction, the reader stops reading; after {@link #memoryParkNanos}
         * of that - counted until the pool is back at half, a read above half does not end it - it
         * drops the link, and makes it again, from what was received, once the pool is half
         * empty - a source whose backlog no longer reaches that far blocks with
         * {@code BLOCKED_REQUIRES_FULL_RESYNC}. While finishing it goes on waiting and never drops the
         * link. Reader's thread.
         *
         * @return whether to read on; false when the reader ends here: cancelled, stopped, or
         *         finishing with the link down
         */
        private boolean awaitMemoryRoom() throws IOException, InterruptedException {
            while (!cancelled.get() && !stopped.get()) {
                switch (backpressure.step(sourceParked, finishing, inbox.insideTransaction(),
                        memoryPool.full(), memoryPool.hasRoomToResume(), System.nanoTime(), memoryParkNanos)) {
                    case READ -> {
                        return true;
                    }
                    case STALLED -> memoryEvent(MemoryEvent.STALLED, "the memory buffer is at its budget ("
                            + MemoryInboxSettings.mib(memoryPool.budgetBytes())
                            + "), the reader stops reading until the applier has made room");
                    case DROP_LINK -> {
                        closeQuietly(source);
                        source = null;
                        sourceParked = true;
                        memoryEvent(MemoryEvent.DISCONNECTED, "the memory buffer stayed at its budget for "
                                + TimeUnit.NANOSECONDS.toMillis(memoryParkNanos)
                                + " ms without falling to half, the source link is dropped at offset "
                                + received.get() + " until the buffer falls to half");
                    }
                    case MAKE_LINK -> {
                        // Dated as of now: the gap in the refusal is what the source has beyond what was received.
                        watermark.read();
                        reconnect(received.get(), memoryRefusal());
                        linkRestored();
                        return true;
                    }
                    case END -> {
                        return false;
                    }
                    case WAIT -> {
                    }
                }
                Thread.sleep(100);
            }
            return false;
        }

        /** The link is made again after the memory phase dropped it: the reads go on from {@code received}. */
        private void linkRestored() {
            if (!sourceParked)
                return;
            sourceParked = false;
            memoryEvent(MemoryEvent.RECONNECTED, "the source link is made again from offset " + received.get()
                    + " as the memory buffer fell to half its budget");
        }

        /** The refusal of a link the memory phase makes again (ADR-055): what the source would have to resend. */
        private String memoryRefusal() {
            SourceOffsetWatermark current = watermark;
            SourceOffsetWatermark.Watermark reading = current == null ? null : current.watermark();
            long at = received.get();
            String gap = "unknown";
            if (reading != null && reading.offset().replicationId().equals(replicationId)) {
                long gapBytes = Math.max(0, reading.offset().offset() - at);
                gap = gapBytes + " (source offset " + reading.offset().offset() + ")";
            }
            return "the source channel backlog cannot continue a memory buffer: bufferMode=MEMORY channel="
                    + spec.channel() + " received=" + at + " gapBytes=" + gap;
        }

        /** One line per kind per channel per minute: a stalled reader polls a hundred times a second. */
        private void memoryEvent(MemoryEvent kind, String line) {
            long now = System.nanoTime();
            if (now - memoryEventNanos[kind.ordinal()] < MEMORY_EVENT_INTERVAL_NANOS)
                return;
            memoryEventNanos[kind.ordinal()] = now;
            if (channelFence != null)
                targetEvent("MEMORY_BUFFER_" + kind.name() + " channel=" + spec.channel() + " " + line);
        }

        /**
         * True once the reader has ended while the channel is still supposed to be replicating, and
         * nothing it received is left to apply: what only the spool holds is drained first (ADR-054).
         */
        private boolean readerLost() {
            Future<?> current = reader;
            return !finishing && current != null && current.isDone() && inbox.drained();
        }

        private Throwable readerFailure() {
            try {
                reader.get();
                return null;
            } catch (ExecutionException error) {
                return error.getCause() != null ? error.getCause() : error;
            } catch (CancellationException error) {
                return error;
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                return error;
            }
        }

        private void applyBatch(List<ReplicationCommand> commands) throws IOException {
            // A pause that lands while a batch is in hand, or between taking a batch and asking for
            // the permission, keeps the applier here until the resume: an idle poll can still return
            // a command for a moment after the pause. Pacing runs outside activeApplies (ADR-051) so
            // a large command under a low bandwidth limit never holds pause() or shutdown drain().
            while (paused.get() && !cancelled.get() && !stopped.get())
                pausedTurn();
            if (targetChannels != null && routedTarget != null && outage.previous() != null
                    && (transactionBatcher == null || !transactionBatcher.hasOpenTransaction())) {
                var writes = windowInput(commands, null);
                if (writes != null) {
                    long bytes = ApplyPacer.encodedBytes(commands);
                    // Inbox batches are owned by this applier. Do not pin their values while a
                    // later reply or the source cursor is outstanding.
                    commands.clear();
                    applyWindow(writes, bytes);
                    return;
                }
            }
            if (transactionBatcher == null) {
                applyOrdinaryBatch(commands);
                return;
            }
            final List<SourceTransactionAssembler.Unit> units;
            try {
                units = transactionBatcher.accept(commands, applied.get(), incrementalBatchSize());
            } catch (SourceTransactionAssembler.AssemblyException invalid) {
                throw new SyncBlockedException(invalid.reason(), invalid.detail());
            } catch (IllegalStateException invalid) {
                throw new SyncBlockedException(invalid.getMessage(), "source transaction cannot be assembled");
            }
            for (var unit : units) {
                if (!unit.transaction()) {
                    applyOrdinaryBatch(unit.commands());
                    continue;
                }
                var result = transactionPlanner.plan(unit, sourceDatabase);
                if (result.plan().disposition() == CommandPlan.Disposition.BLOCK)
                    throw new SyncBlockedException(result.plan().reason(), "source transaction cannot be applied");
                // The unit's end is the late bound of every command in it.
                CommandPlan plan = withAbsoluteExpiry(result.plan(), unit.endOffset());
                plan = TargetEncodingResolver.rewriteForTarget(dialectRewriter, plan);
                var observations = new SyncCommandObservations.Batch();
                observations.transaction(unit, plan);
                paceAndCommit(plan.commands(), unit.endOffset(), result.sourceDatabase(), unit.commands().size(),
                        ApplyPacer.encodedBytes(unit.commands()), observations, true);
            }
        }

        private record WindowInput(List<CommandPlan.PlannedCommand> writes, ReplayFamily family, int rewritten) {
        }

        /** Speculative planning has no effects. An ineligible read stays intact for normal batching. */
        private WindowInput windowInput(List<ReplicationCommand> commands, ReplayFamily family) {
            if (commands.isEmpty() || sourceDatabase != task.sourceDb() || commands.size() > incrementalBatchSize())
                return null;
            var writes = new ArrayList<CommandPlan.PlannedCommand>(commands.size());
            int rewritten = 0;
            for (var command : commands) {
                if (command.endOffset() <= applied.get())
                    return null;
                var plan = planner.plan(command);
                if (plan.disposition() != CommandPlan.Disposition.APPLY || plan.commands().size() != 1)
                    return null;
                // Let the transaction/dialect path report errors in order. A later read
                // cannot invalidate an earlier group whose replies we are still awaiting.
                if (plan.commands().getFirst().replayFamily() == ReplayFamily.NONE
                        && !(absoluteExpiry.enabled() && switch (command.name()) {
                            case "SET", "SETEX", "PSETEX" -> true;
                            default -> false;
                        }))
                    return null;
                var expiry = absoluteExpiry.rewrite(plan, this::sourceTimeFor);
                rewritten += expiry.rewritten();
                var target = TargetEncodingResolver.rewriteForTarget(dialectRewriter, expiry.plan());
                if (target.disposition() != CommandPlan.Disposition.APPLY || target.commands().size() != 1)
                    return null;
                var write = target.commands().getFirst();
                var kind = write.replayFamily();
                if (kind == ReplayFamily.NONE || family != null && kind != family
                        || write.sourceEndOffset() != command.endOffset() || !spec.slots.get(write.slot()))
                    return null;
                family = kind;
                writes.add(write);
            }
            return new WindowInput(writes, family, rewritten);
        }

        private void admitted(WindowInput input) {
            if (input.rewritten() > 0)
                expiryRewritten.increment(input.rewritten());
            windowReads.record(input.writes().size());
        }

        private boolean stopReadAhead() {
            return paused.get() || finishing || stopped.get() || cancelled.get();
        }

        private List<CommandPlan.PlannedCommand> moreWrites(int room, BooleanSupplier repliesReady,
                ReplayFamily family, boolean mayWait) {
            if (readAhead != null || stopReadAhead())
                return List.of();
            leaseGuard.assertValid();
            try {
                var commands = inbox.next(room, mayWait ? TimeUnit.MILLISECONDS.toNanos(250) : 0,
                        () -> repliesReady.getAsBoolean() || stopReadAhead());
                if (commands.isEmpty())
                    return List.of();
                readAhead = commands;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new CancellationException("Cluster applier interrupted");
            } catch (IOException local) {
                // A spool read error must never enter the target transport retry loop.
                throw new UncheckedIOException("cannot read incremental spool", local);
            }
            var input = windowInput(readAhead, family);
            var current = limits;
            // A pacing slot and the first target reply race. A reply wakes the park immediately,
            // so the cursor never waits for the next batch's bandwidth reservation.
            if (input == null || !applyPacer.acquire(input.writes().size(), ApplyPacer.encodedBytes(readAhead),
                    current.rateLimitOps(), current.bandwidthLimitBytesPerSecond(), () -> {
                        leaseGuard.assertValid();
                        return stopReadAhead() || repliesReady.getAsBoolean();
                    }, mayWait))
                return List.of();
            admitted(input);
            readAhead = null;
            return input.writes();
        }

        private void applyWindow(WindowInput input, long bytes)
                throws IOException {
            var family = input.family();
            ClusterWriteWindow.Feed feed = new ClusterWriteWindow.Feed() {
                public List<CommandPlan.PlannedCommand> more(int room, BooleanSupplier ready) {
                    return moreWrites(room, ready, family, true);
                }
                public List<CommandPlan.PlannedCommand> poll(int room) {
                    return moreWrites(room, () -> false, family, false);
                }
            };
            var window = new ClusterWriteWindow(routedTarget, targetChannels,
                    ClusterSyncTaskRunner.this::incrementalBatchSize,
                    this::checkpoint, feed, inbox::wakeApplier, input.writes(), windowCursorTime);
            admitted(input);
            var applier = routedTarget.applier();
            int countIn = input.writes().size();
            input.writes().clear();
            beginPacedApply(countIn, bytes);
            try {
                while (!window.drained()) {
                    var confirmed = applier.apply(window, window.firstCheckpoint(), channelFence, leaseGuard,
                            outage.previous(), memoryPool == null ? (attempt, pending) -> {
                                boolean outstanding = window.awaitSubmitted();
                                awaitTarget(attempt, pending || outstanding);
                            } : null);
                    int count = window.confirmed(confirmed);
                    outage.confirmed(confirmed);
                    persisted = confirmed.appliedOffset();
                    deferredCursor.written(persisted);
                    applied.set(persisted);
                    notifyAck();
                    SyncCommandObservations.confirmedWindowWrites(count);
                    confirmedWindowWrites.record(count);
                    caughtUp = false;
                    updateChannelThrottled();
                    spool.pruneCommandsThrough(persisted);
                    if (!window.drained())
                        saveMetric();
                }
            } finally {
                afterApply();
            }
        }

        private void applyOrdinaryBatch(List<ReplicationCommand> commands) throws IOException {
            int maxCommands = incrementalBatchSize();
            var observations = new SyncCommandObservations.Batch();
            List<CommandPlan.PlannedCommand> planned = new ArrayList<>();
            long pacedSourceBytes = 0;
            int db = sourceDatabase;
            ReplicationCommand last = null;
            for (ReplicationCommand command : commands) {
                if (command.endOffset() <= applied.get())
                    continue;
                CommandPlan plan;
                if ("SELECT".equals(command.name())) {
                    db = selectedDatabase(command);
                    plan = CommandPlan.skip();
                } else if (db == task.sourceDb()) {
                    plan = planner.plan(command);
                } else {
                    plan = CommandPlan.skip();
                }
                if (plan.disposition() == CommandPlan.Disposition.BLOCK)
                    throw new SyncBlockedException(plan.reason() != null && plan.reason().startsWith("BLOCKED_")
                            ? plan.reason()
                            : "BLOCKED_UNSUPPORTED_COMMAND",
                            command.name() + " at offset " + command.endOffset()
                                    + command.argumentCountLabel() + ": " + plan.reason());
                plan = withAbsoluteExpiry(plan, command.endOffset());
                plan = TargetEncodingResolver.rewriteForTarget(dialectRewriter, plan);
                List<CommandPlan.PlannedCommand> cmdPlanned = plan.commands();
                // Commands expanded from one source offset share a single cursor update.
                if (!planned.isEmpty() && planned.size() + cmdPlanned.size() > maxCommands) {
                    paceAndCommit(planned, last.endOffset(), db, planned.size(), pacedSourceBytes, observations, false);
                    planned = new ArrayList<>();
                    pacedSourceBytes = 0;
                    observations = new SyncCommandObservations.Batch();
                    last = null;
                }
                planned.addAll(cmdPlanned);
                observations.ordinary(command, plan);
                if (!cmdPlanned.isEmpty())
                    pacedSourceBytes += ApplyPacer.encodedBytes(command);
                last = command;
                if (planned.size() >= maxCommands) {
                    paceAndCommit(planned, last.endOffset(), db, planned.size(), pacedSourceBytes, observations, false);
                    planned = new ArrayList<>();
                    pacedSourceBytes = 0;
                    observations = new SyncCommandObservations.Batch();
                    last = null;
                }
            }
            if (last != null)
                paceAndCommit(planned, last.endOffset(), db, planned.size(), pacedSourceBytes, observations, false);
        }

        private void paceAndCommit(List<CommandPlan.PlannedCommand> planned, long endOffset, int nextSourceDatabase,
                long paceOps, long paceBytes, SyncCommandObservations.Batch observations, boolean transaction)
                throws IOException {
            beginPacedApply(paceOps, paceBytes);
            try {
                sourceDatabase = nextSourceDatabase;
                boolean deferred = commit(planned, endOffset, transaction);
                observations.confirmed();
                caughtUp &= deferred;
                updateChannelThrottled();
                spool.pruneCommandsThrough(persisted);
            } finally {
                afterApply();
            }
        }

        private void beginPacedApply(long paceOps, long paceBytes) throws IOException {
            while (true) {
                while (paused.get() && !cancelled.get() && !stopped.get())
                    pausedTurn();
                if (cancelled.get() || stopped.get())
                    throw new CancellationException("Cluster channel stopped before target apply");
                leaseGuard.assertValid();
                boolean acquired = applyPacer.acquire(paceOps, paceBytes, limits.rateLimitOps(),
                        limits.bandwidthLimitBytesPerSecond(), () -> {
                            if (paused.get() || cancelled.get() || stopped.get())
                                return true;
                            leaseGuard.assertValid();
                            return false;
                        });
                if (!acquired) {
                    if (paused.get() && !cancelled.get() && !stopped.get()) {
                        pausedTurn();
                        continue;
                    }
                    throw new CancellationException("Cluster channel stopped while pacing target apply");
                }
                if (paused.get() && !cancelled.get() && !stopped.get()) {
                    pausedTurn();
                    continue;
                }
                beforeApply();
                return;
            }
        }

        /**
         * A link to the source: it acknowledges no record that is neither on disk in the spool nor
         * applied on the target (ADR-048 §2).
         */
        private SourceReplicationSession openSource() throws IOException {
            SourceReplicationSession session = new SourceReplicationSession(sourceProfile, sourceEndpoint,
                    connectTimeout);
            session.configureFrameLimits(replicationLimits.maxFrameBytes(), replicationLimits.maxArguments());
            session.acknowledgeUpTo(spool, applied::get, leaseGuard);
            return session;
        }

        /**
         * PSYNC at {@code offset} and switches the session to the command stream; a FULLRESYNC that
         * does not start where the channel stopped blocks with {@code refusal}, one that does has its
         * RDB drained and the stream continued. The reader starts behind the answer when
         * {@code startReader}.
         */
        private void connectPartial(long offset, boolean startReader, String refusal) throws IOException {
            reconnectEndpoint();
            // The link may have moved to another node: the watermark's connection follows on its
            // next reading.
            if (watermark != null)
                watermark.reset();
            source = openSource();
            try {
                ReplicationReply reply = source.startContinuation(replicationId, offset);
                if (reply instanceof ReplicationReply.FullResync full) {
                    // A FULLRESYNC reply already consumed the RDB header: unless it starts where the
                    // channel stopped, the source session drains, the session is closed below so the
                    // master stops streaming an RDB nobody will read.
                    if (!SourceReplicationSession.startsAtOurOffset(full, replicationId, offset))
                        throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC", refusal);
                    log.info(
                            "Cluster sync task {} channel {}: the source offers a full resync at offset {} where the channel stopped, discarded the RDB ({} bytes)",
                            task.id(), spec.channel(), offset, source.drainRdb(full));
                }
                if (reply instanceof ReplicationReply.Continue continued && continued.replicationId() != null)
                    replicationId = continued.replicationId();
                source.startCommands(offset, applied.get());
                source.startAckSender(flowMetrics);
                source.readTimeout(Duration.ofSeconds(1));
            } catch (IOException | RuntimeException failure) {
                closeQuietly(source);
                throw failure;
            }
            if (startReader)
                reader = executor.submit(this::readLoop);
        }

        private void reconnect(long offset, String refusal) throws IOException {
            closeQuietly(source);
            connectPartial(offset, false, refusal);
        }

        private void reconnectEndpoint() throws IOException {
            if (sourceProfile.mode() != WorkerClusterMode.CLUSTER) {
                sourceEndpoint = endpoints.resolvePrimary(sourceProfile);
                return;
            }
            int anchor = spec.slots().nextSetBit(0);
            List<RedisDataEndpointResolver.ClusterMaster> ranges = endpoints.resolveClusterMasters(sourceProfile);
            RedisEndpoint owner = ranges.stream()
                    .filter(range -> range.slotStart() <= anchor && anchor <= range.slotEnd())
                    .map(RedisDataEndpointResolver.ClusterMaster::endpoint).findFirst()
                    .orElseThrow(() -> new SyncBlockedException("BLOCKED_CLUSTER_TOPOLOGY",
                            "source Cluster lost the channel anchor slot"));
            BitSet current = ClusterTargetRouter.slots(ranges, owner);
            if (!current.equals(spec.slots()))
                throw new SyncBlockedException("BLOCKED_CLUSTER_TOPOLOGY_CHANGED",
                        "source Cluster slot ownership changed while the task was running");
            sourceEndpoint = owner;
        }

        /**
         * The watermark's own connection to the source node the channel replicates from. It only
         * reads {@code INFO replication} (ADR-043 §2), so the session's reserved keys are never touched.
         */
        private TargetCommandSession watermarkSession() throws IOException {
            if (sourceProfile.mode() == WorkerClusterMode.CLUSTER)
                return TargetCommandSession.clusterSlot(sourceProfile, sourceEndpoint, task.id(), connectTimeout,
                        fullApplySocketTimeout, spec.channel(), spec.slots().nextSetBit(0));
            return new TargetCommandSession(sourceProfile, sourceEndpoint, task.sourceDb(), task.id(),
                    connectTimeout, fullApplySocketTimeout, spec.channel());
        }

        private int selectedDatabase(ReplicationCommand command) {
            try {
                return Integer.parseInt(new String(command.arguments().get(1), StandardCharsets.US_ASCII));
            } catch (RuntimeException error) {
                throw new SyncBlockedException("BLOCKED_INVALID_SELECT", "invalid SELECT command");
            }
        }

        private TargetCheckpoint checkpoint(long offset) {
            return new TargetCheckpoint(task.fullSyncEpoch(), generation, replicationId, offset, sourceDatabase,
                    Instant.now());
        }

        /**
         * Sends a planned batch and confirms its cursor, or — when every command of it was skipped —
         * only advances the in-memory offset and defers the cursor write (ADR-040 §3). Returns
         * whether the write was deferred.
         */
        private boolean commit(List<CommandPlan.PlannedCommand> planned, long endOffset, boolean transaction)
                throws IOException {
            if (planned.isEmpty()) {
                deferredCursor.mark(endOffset, System.nanoTime());
                applied.set(endOffset);
                notifyAck();
                return true;
            }
            TargetCheckpoint checkpoint = checkpoint(endOffset);
            TargetCheckpoint confirmed = applyIncremental(planned, checkpoint, transaction);
            persisted = confirmed.appliedOffset();
            deferredCursor.written(confirmed.appliedOffset());
            applied.set(confirmed.appliedOffset());
            notifyAck();
            return false;
        }

        private TargetCheckpoint applyIncremental(List<CommandPlan.PlannedCommand> commands,
                TargetCheckpoint next, boolean transaction) throws IOException {
            if (!live || memoryPool != null || outage.previous() == null) {
                var confirmed = routedTarget != null
                        ? routedTarget.apply(commands, next, channelFence, leaseGuard)
                        : new TargetBatchApplier(this::reopenTarget, this::targetEvent, 0).apply(
                                new TargetBatchApplier.SessionBatch(() -> singleTarget, commands, transaction),
                                next, channelFence, leaseGuard);
                outage.confirmed(confirmed);
                return confirmed;
            }

            TargetCheckpoint confirmed;
            if (routedTarget != null) {
                confirmed = routedTarget.apply(commands, next, channelFence, leaseGuard, outage.previous(),
                        this::awaitTarget);
            } else {
                // Cluster to single used to send once. Keep that bound even on a lost business reply.
                var applier = new TargetBatchApplier(this::reopenTarget, this::targetEvent, 0);
                confirmed = applier.apply(
                        new TargetBatchApplier.SessionBatch(() -> singleTarget, commands, transaction),
                        next, channelFence, leaseGuard, outage.previous(), this::awaitTarget);
            }
            outage.confirmed(confirmed);
            return confirmed;
        }

        private void awaitTarget(int attempt, boolean pendingWrite) {
            if (attempt == 1) {
                caughtUp = false;
                rpoProvenZero = false;
                if ("CAUGHT_UP".equals(phase))
                    channelIncremental();
                log.warn("Cluster sync task {} channel {} waiting for target connectivity", task.id(), logChannel);
            }
            outage.await(attempt, pendingWrite);
        }

        private boolean cursorDeferred() {
            return deferredCursor.dirty();
        }

        /** Writes a cursor deferred by skipped batches once it has waited the idle period. */
        private void flushDeferredCursorIfDue() throws IOException {
            if (deferredCursor.due(System.nanoTime()))
                flushDeferredCursor();
        }

        /**
         * The deferred cursor write on the apply thread: one conditional update through the
         * usual recovery loop. Counted as an
         * apply so a pause or drain waits for it.
         */
        private void flushDeferredCursor() throws IOException {
            if (!deferredCursor.dirty())
                return;
            activeApplies.incrementAndGet();
            try {
                TargetCheckpoint checkpoint = checkpoint(deferredCursor.offset());
                TargetCheckpoint confirmed = applyIncremental(List.of(), checkpoint, false);
                persisted = confirmed.appliedOffset();
                deferredCursor.written(confirmed.appliedOffset());
                spool.pruneCommandsThrough(persisted);
            } finally {
                afterApply();
            }
        }

        private void updateChannelThrottled() {
            long now = System.nanoTime();
            if (now - lastSummaryNanos < TimeUnit.SECONDS.toNanos(1))
                return;
            lastSummaryNanos = now;
            updateChannel("RUNNING");
        }

        private void updateChannel(String status) {
            sync.upsertChannel(new WorkerSyncChannelCheckpoint(task.id(), spec.channel(),
                    sourceEndpoint.host() + ":" + sourceEndpoint.port(), slotRangesJson(spec.slots()),
                    replicationId, received.get(), applied.get(), status, Instant.now(), Instant.now()));
        }

        /**
         * One turn of the applier while the channel is paused: the deferred cursor goes out first
         * (ADR-040 §3, it must not wait behind the permission of a drain) and the sampler keeps
         * sampling (ADR-043), because the source moves on while nothing is applied.
         */
        private void pausedTurn() throws IOException {
            flushDeferredCursor();
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(50));
            saveMetric();
        }

        private long spoolHighWaterBytes() {
            return SyncApplyLimits.highWaterBytes(spoolLimit);
        }

        private void saveMetric() {
            long nowNanos = System.nanoTime();
            if (nowNanos - lastMetricNanos < metricInterval.toNanos())
                return;
            lastMetricNanos = nowNanos;
            Instant now = Instant.now();
            long elapsed = Math.max(1, Duration.between(lastMetricAt, now).toMillis());
            long sourceRate = Math.max(0, received.get() - lastReceivedMetric) * 1000 / elapsed;
            long targetRate = Math.max(0, applied.get() - lastAppliedMetric) * 1000 / elapsed;
            // RPO (ADR-043 §2): zero only when the reader's last reading of the source's offset is
            // fresh, is of this replication id and is covered by what the target has applied; the
            // estimate then counts the bytes the source had propagated but the target has not
            // applied, which are more than the reader has taken in so far.
            long receivedNow = received.get();
            long appliedNow = applied.get();
            long gap = Math.max(0, receivedNow - appliedNow);
            SourceOffsetWatermark.Watermark reading = watermark == null ? null : watermark.watermark();
            if (live && !inbox.inMemoryPhase())
                spoolPressure.observe(task.id(), logChannel, spoolHighWaterBytes(), new SpoolPressure.Sample(
                        nowNanos, now, spool.usage(), receivedNow, appliedNow, persisted, replicationId, reading));
            long outstanding = Math.max(gap,
                    SourceOffsetWatermark.outstanding(reading, replicationId, appliedNow));
            boolean provenZero = live
                    && SourceOffsetWatermark.provesZero(reading, replicationId, appliedNow, now);
            Long eta = targetRate > sourceRate ? outstanding / Math.max(1, targetRate - sourceRate) : null;
            sync.saveMetric(new WorkerSyncMetricSnapshot(task.id(), spec.channel(), provenZero ? 0L : null,
                    targetRate == 0 ? null : outstanding / targetRate, gap, outstanding, sourceRate, targetRate, eta,
                    provenZero ? "OFFSET_WATERMARK" : "OFFSET_THROUGHPUT", provenZero ? "HIGH" : "MEDIUM",
                    now));
            lastMetricAt = now;
            lastReceivedMetric = received.get();
            lastAppliedMetric = applied.get();
            rpoProvenZero = provenZero;
            mirrorRpo();
        }

        /**
         * The task's RPO is the latest observation of all its channels (ADR-043): zero only while
         * every channel proves it, empty otherwise. A status transition alone carried it before,
         * which left the zero of the catch-up on the task through backlogs and pauses.
         */
        private void mirrorRpo() {
            long nowNanos = System.nanoTime();
            long last = lastRpoMirrorNanos.get();
            if (nowNanos - last < metricInterval.toNanos() || !lastRpoMirrorNanos.compareAndSet(last, nowNanos))
                return;
            sync.updateTaskRpo(task.id(), channels.stream().allMatch(channel -> channel.rpoProvenZero) ? 0L : null);
        }

        private void finish() {
            try {
                if (source != null)
                    source.readTimeout(Duration.ofSeconds(1));
                // A busy source never idles for the full 1s read timeout, so the reader only
                // observes it once traffic stops on its own. Give the drain a short grace window,
                // then force the reader out by closing the source: readLoop's finishing branch
                // returns on the resulting error, commands are spooled before received advances,
                // and the applied<received check below still guards completeness.
                Future<?> readerFuture = reader;
                if (readerFuture != null) {
                    try {
                        readerFuture.get(3, TimeUnit.SECONDS);
                    } catch (TimeoutException graceExpired) {
                        closeQuietly(source);
                    } catch (ExecutionException | InterruptedException readerFailure) {
                        // The reader ended on its own; the pipeline wait below reports it.
                        if (readerFailure instanceof InterruptedException)
                            Thread.currentThread().interrupt();
                    }
                }
                if (pipeline != null)
                    pipeline.get(60, TimeUnit.SECONDS);
                if (TORN_DOWN_PHASES.contains(phase) || applied.get() < received.get() || deferredCursor.dirty())
                    throw new SyncBlockedException("BLOCKED_FINAL_OFFSET_UNCONFIRMED", "Cluster channel did not drain");
            } catch (TimeoutException error) {
                throw new SyncBlockedException("BLOCKED_FINAL_OFFSET_UNCONFIRMED", "Cluster channel drain timed out",
                        error);
            } catch (SyncBlockedException blocked) {
                throw blocked;
            } catch (Exception error) {
                throw new IllegalStateException("cannot finish Cluster channel " + spec.channel(), error);
            }
        }

        private boolean incremental() {
            return incremental;
        }

        private boolean caughtUp() {
            return caughtUp;
        }

        private long spoolBytes() {
            return spool.bytes();
        }

        @Override
        public void close() {
            stopped.set(true);
            release();
            executor.shutdownNow();
        }

        /** Stops this channel without interrupting its threads: a channel failure is raised on one of them. */
        private void abandon() {
            stopped.set(true);
            release();
            executor.shutdown();
        }

        private void release() {
            closeQuietly(source);
            closeQuietly(singleTarget);
            if (watermark != null)
                watermark.close();
            closeQuietly(routedTarget);
            // Before the spool, whose closing zeroes the key the index is sealed with (ADR-053).
            inbox.close();
            closeQuietly(spool);
        }
    }

    private static String slotRangesJson(BitSet slots) {
        StringJoiner ranges = new StringJoiner(",", "[", "]");
        for (int start = slots.nextSetBit(0); start >= 0;) {
            int end = slots.nextClearBit(start) - 1;
            ranges.add("\"" + (start == end ? Integer.toString(start) : start + "-" + end) + "\"");
            start = slots.nextSetBit(end + 1);
        }
        return ranges.toString();
    }

    @FunctionalInterface
    private interface RestoreConsumer {
        void accept(TargetCommandSession.RestoreRequest request) throws IOException;
    }

    @FunctionalInterface
    private interface FunctionConsumer {
        void accept(byte[] payload) throws IOException;
    }

    private record SourceSpec(String channel, RedisEndpoint endpoint, BitSet slots) {
        private SourceSpec {
            slots = (BitSet) slots.clone();
        }
        @Override
        public BitSet slots() {
            return (BitSet) slots.clone();
        }
    }
    private static final class SourceSpecBuilder {
        private final String channel;
        private final RedisEndpoint endpoint;
        private final BitSet slots = new BitSet(16384);
        private SourceSpecBuilder(String channel, RedisEndpoint endpoint) {
            this.channel = channel;
            this.endpoint = endpoint;
        }
        private SourceSpec build() {
            return new SourceSpec(channel, endpoint, slots);
        }
    }
}
