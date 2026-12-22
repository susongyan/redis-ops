package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncCommandPolicy;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.domain.WorkerRuntimeObservation;
import io.github.susongyan.redisops.worker.domain.WorkerSyncChannelCheckpoint;
import io.github.susongyan.redisops.worker.domain.WorkerSyncMetricSnapshot;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.SocketTimeoutException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

public final class StandaloneSyncTaskRunner implements SyncTaskRunner {
    private static final Logger log = LoggerFactory.getLogger(StandaloneSyncTaskRunner.class);
    private static final String CHANNEL = "standalone";
    private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {
    };
    // fail() stops the pipeline (stoppedByFailure is never reset) but keeps the managed entry
    // warm so the resume finds it; these phases can only continue through a fresh recovery runner.
    private static final Set<String> TORN_DOWN_PHASES = Set.of("BLOCKED", "FAILED", "CANCELLED", "FINISHED",
            "LEASE_LOST");
    /** The least time between two task events of the same kind of the memory phase (ADR-055). */
    private static final long MEMORY_EVENT_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);

    /** The memory phase's back-pressure as the reader sees it (ADR-055), each a task event, throttled. */
    private enum MemoryEvent {
        STALLED, DISCONNECTED, RECONNECTED
    }

    private final WorkerSyncTask originalTask;
    private final boolean recovery;
    private final WorkerRedisConnectionProfilePort profiles;
    private final WorkerSyncExecutionPort sync;
    private final SyncRunnerStateReporter reporter;
    private final SpoolKeyProvider spoolKeys;
    private final RedisDataEndpointResolver endpoints;
    private final ObjectMapper json;
    private final Path dataDirectory;
    private final long segmentBytes;
    private final Duration connectTimeout;
    private final Duration fullApplySocketTimeout;
    private final int fullApplyConcurrency;
    private final int fullApplyQueueCapacity;
    private final int fullApplyPipelineSize;
    private final int incrementalApplyPipelineSize;
    private final long fullApplyTransactionMaxBytes;
    private final long fullApplyQueueMaxBytes;
    private final SplitKeySettings splitSettings;
    private final io.micrometer.core.instrument.MeterRegistry meters;
    private final io.micrometer.core.instrument.Counter splitFallback;
    private final LeaseGuard leaseGuard;
    private final long metricIntervalNanos;
    private final ExecutorService workers;
    /**
     * The reader's handover to the applier (ADR-054): every command on disk, the applier reads its batches from the
     * spool.
     */
    /** Replaced together with the spool when a resume starts the full sync over (ADR-052). */
    private volatile IncrementalInbox inbox;
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final AtomicBoolean stoppedByFailure = new AtomicBoolean();
    private final AtomicBoolean paused = new AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicInteger activeApplies = new java.util.concurrent.atomic.AtomicInteger();
    private final AtomicLong receivedOffset = new AtomicLong(-1);
    private final AtomicLong appliedOffset = new AtomicLong(-1);
    private final Object applyGate = new Object();
    private final ApplyPacer applyPacer = new ApplyPacer();

    private volatile WorkerSyncTask limits;
    private volatile String phase = "CREATED";
    /** Flips true only after the source session and in-flight applies have finished closing (ADR-050). */
    private volatile boolean channelsClosed;
    private volatile boolean finishing;
    private volatile long generation;
    private volatile TargetFence targetFence;
    private volatile Optional<TargetCheckpoint> checkpointAtFence = Optional.empty();
    private volatile int sourceDatabase;
    private volatile String replicationId;
    private volatile Future<?> pipeline;
    private volatile Future<?> reader;
    private volatile String lastFailure;
    private volatile boolean readerStarted;
    private volatile boolean spoolFallback;
    /** When the spool makes an appended record durable (ADR-048 §2); the factory sets it before prepare(). */
    private long fsyncIntervalMillis = EncryptedSpool.DEFAULT_FSYNC_INTERVAL_MILLIS;
    private long fsyncBatchBytes = EncryptedSpool.DEFAULT_FSYNC_BATCH_BYTES;
    /** Incremental frame, argument, transaction, and batch size ceilings (ADR-051); set before prepare(). */
    private ReplicationLimits replicationLimits = ReplicationLimits.defaults();
    /** Whether a resume starts the full sync over for a task the source can no longer continue (ADR-052). */
    private volatile boolean freshFullOnResume = true;
    private volatile SourceReplicationSession source;
    private volatile RedisEndpoint sourceEndpoint;
    private volatile RedisEndpoint targetEndpoint;
    private WorkerRedisConnectionProfile sourceProfile;
    private WorkerRedisConnectionProfile targetProfile;
    private TargetCommandSession target;
    /** The source's replication offset as the reader last read it (ADR-043 §2); it decides an RPO of zero. */
    private volatile SourceOffsetWatermark watermark;
    /** Read from other threads ({@link #spoolBytes()}, {@link #close()}); replaced on a full redo (ADR-052). */
    private volatile EncryptedSpool spool;
    private CommandPlanner planner;
    private SourceExecutionBatcher transactionBatcher;
    private SourceTransactionPlanner transactionPlanner;
    private KeyFilter filter;
    private long lastSummaryNanos;
    private long lastMetricNanos;
    private long lastMetricReceived;
    private long lastMetricApplied;
    private Instant lastMetricAt = Instant.now();
    private long lastSourceMasterCheckNanos;
    /** Cleared by {@link #resume()} from the control thread; the applier is the only one to set it. */
    private volatile boolean caughtUp;
    /**
     * The full data is on the target and the applier works on the stream: only now does {@code appliedOffset}
     * mean what the offset watermark compares it with.
     */
    private volatile boolean live;
    private volatile FullSyncProgressTracker fullProgress;
    private final TargetBatchApplier targetBatches;
    private final SpoolTargetRecovery outage;
    /** Cursor write deferred by fully skipped batches (ADR-040 §3); apply thread only. */
    private final DeferredCursor deferredCursor = new DeferredCursor();
    /** Where the target cursor was last confirmed: the spool is pruned no further than this. */
    private volatile long persistedOffset = -1;
    /** ADR-045 Class A downgrade incremental rewriter; stays NOOP on same-version and upgrade runs. */
    private TargetDialectRewriter dialectRewriter = TargetDialectRewriter.NOOP;
    /**
     * Relative TTLs rewritten into absolute ones on the source's clock (ADR-053); DISABLED until
     * {@link #prepare()} knows what the target takes.
     */
    private volatile RelativeExpiryRewriter absoluteExpiry = RelativeExpiryRewriter.DISABLED;
    /** Whether relative TTLs are rewritten as absolute ones (ADR-053); set before prepare(), on by default. */
    private volatile boolean absoluteExpiryEnabled = true;
    /**
     * The memory phase of a MEMORY task (ADR-055): null for a SPOOL task, whose commands all go to
     * the disk. The pool is the task's; the settings are set before prepare().
     */
    private volatile MemoryInboxPool memoryPool;
    private volatile long memorySwitchBytes;
    private volatile long memoryParkNanos;
    /** Reader's thread only: the source link was dropped by the memory phase's back-pressure (ADR-055). */
    private boolean sourceParked;
    /** Reader's thread only: the memory phase's back-pressure before each read (ADR-055). */
    private final MemoryBackpressure backpressure = new MemoryBackpressure();
    /** Reader's thread only: when each kind of the memory phase's events was last written (ADR-055). */
    private final long[] memoryEventNanos = new long[MemoryEvent.values().length];
    private final io.micrometer.core.instrument.Counter expiryRewritten;
    private final io.micrometer.core.instrument.Counter expiryUnavailable;

    StandaloneSyncTaskRunner(WorkerSyncTask task, boolean recovery, WorkerRedisConnectionProfilePort profiles,
            WorkerSyncExecutionPort sync, SyncRunnerStateReporter reporter, SpoolKeyProvider spoolKeys,
            RedisDataEndpointResolver endpoints, ObjectMapper json,
            Path dataDirectory, long segmentBytes, Duration connectTimeout, Duration fullApplySocketTimeout,
            int fullApplyConcurrency,
            int fullApplyQueueCapacity, int fullApplyPipelineSize, int incrementalApplyPipelineSize,
            long fullApplyTransactionMaxBytes,
            long fullApplyQueueMaxBytes, Duration leaseSafetyMargin, Duration metricInterval,
            SplitKeySettings splitSettings, io.micrometer.core.instrument.MeterRegistry meters) {
        this.originalTask = task;
        this.recovery = recovery;
        this.profiles = profiles;
        this.sync = sync;
        this.reporter = reporter;
        this.spoolKeys = spoolKeys;
        this.endpoints = endpoints;
        this.json = json;
        this.dataDirectory = dataDirectory;
        this.segmentBytes = segmentBytes;
        this.connectTimeout = connectTimeout;
        this.fullApplySocketTimeout = fullApplySocketTimeout;
        this.fullApplyConcurrency = fullApplyConcurrency;
        this.fullApplyQueueCapacity = fullApplyQueueCapacity;
        this.fullApplyPipelineSize = fullApplyPipelineSize;
        this.incrementalApplyPipelineSize = incrementalApplyPipelineSize;
        this.fullApplyTransactionMaxBytes = fullApplyTransactionMaxBytes;
        this.fullApplyQueueMaxBytes = fullApplyQueueMaxBytes;
        this.leaseGuard = new LeaseGuard(leaseSafetyMargin);
        this.splitSettings = splitSettings;
        this.meters = meters;
        // No memory phase event as yet: the first of each kind is written whenever it comes.
        java.util.Arrays.fill(memoryEventNanos, System.nanoTime() - MEMORY_EVENT_INTERVAL_NANOS);
        this.splitFallback = meters.counter("sync_split_fallback_total", "channel", CHANNEL);
        this.expiryRewritten = meters.counter("sync_absolute_expiry_rewritten_total", "channel", CHANNEL);
        this.expiryUnavailable = meters.counter("sync_absolute_expiry_unavailable_total", "channel", CHANNEL);
        if (metricInterval.isZero() || metricInterval.isNegative())
            throw new IllegalArgumentException("metric interval must be positive");
        this.metricIntervalNanos = metricInterval.toNanos();
        this.limits = task;
        this.targetBatches = new TargetBatchApplier(this::reopenTargetSession, this::targetEvent);
        this.outage = new SpoolTargetRecovery(leaseGuard, applyGate, activeApplies, paused,
                () -> finishing || cancelled.get() || stoppedByFailure.get(), this::saveMetricThrottled);
        this.workers = Executors.newFixedThreadPool(2, runnable -> {
            Thread thread = new Thread(runnable, "redis-sync-" + task.id());
            thread.setDaemon(true);
            return thread;
        });
    }

    @Override
    public void prepare() {
        if (originalTask.id() == null)
            throw new IllegalArgumentException("sync task must be persisted");
        if (originalTask.fullSyncEpoch() == null || originalTask.fullSyncEpoch().isBlank())
            throw new IllegalStateException("sync task has no full sync epoch");
        try {
            sourceProfile = profiles.get(originalTask.sourceClusterId());
            targetProfile = profiles.get(originalTask.targetClusterId());
            if (sourceProfile.mode() == WorkerClusterMode.CLUSTER || targetProfile.mode() == WorkerClusterMode.CLUSTER)
                throw new SyncBlockedException("BLOCKED_UNSUPPORTED_TOPOLOGY",
                        "this runner currently supports Standalone and Sentinel data nodes");
            sourceEndpoint = endpoints.resolvePrimary(sourceProfile);
            targetEndpoint = endpoints.resolvePrimary(targetProfile);
            TargetEncodingResolver.TargetDialect dialect = TargetEncodingResolver.resolveTargetDialect(
                    sourceProfile, List.of(sourceEndpoint),
                    targetProfile, List.of(targetEndpoint),
                    endpoints, originalTask.id());
            dialectRewriter = dialect.rewriter();
            absoluteExpiry = new RelativeExpiryRewriter(absoluteExpiryEnabled,
                    dialect.targetSupportsSetAbsoluteTtl());
            filter = new KeyFilter(patterns(originalTask.includePatternsJson()),
                    patterns(originalTask.excludePatternsJson()));
            planner = new CommandPlanner(filter, false, commandPolicy(), originalTask.sourceDb(),
                    dialect.targetSupportsFunctions());
            if (commandPolicy().supportsTransactions()) {
                transactionBatcher = new SourceExecutionBatcher(replicationLimits.transactionMaxCommands(),
                        replicationLimits.transactionMaxBytes());
                transactionPlanner = new SourceTransactionPlanner(filter, false, commandPolicy(),
                        originalTask.sourceDb());
            }
            prepareSpool();
            target = new TargetCommandSession(targetProfile, targetEndpoint, originalTask.targetDb(), originalTask.id(),
                    connectTimeout, fullApplySocketTimeout);
            watermark = new SourceOffsetWatermark(this::openWatermarkSession,
                    meters.counter("sync_source_watermark_failed_total", "channel", CHANNEL),
                    failure -> sync.appendTaskEvent(originalTask.id(), "sync:" + targetFence.workerId(),
                            "SOURCE_OFFSET_WATERMARK_UNREADABLE error="
                                    + SourceOffsetWatermark.describe(failure)),
                    meters.counter("sync_source_clock_unavailable_total", "channel", CHANNEL));
            target.assertReservedNamespaceAvailable();
            if (recovery)
                loadCheckpoint();
            phase = "PREPARED";
        } catch (IOException error) {
            throw new UncheckedIOException("cannot prepare standalone sync runner", error);
        } catch (RuntimeException error) {
            close();
            throw error;
        }
    }

    @Override
    public void prepareFreshTarget() {
        requirePrepared();
        if (recovery || !"PREPARED".equals(phase))
            throw new IllegalStateException("only a fresh full sync can clear target metadata");
        try {
            target.deleteOwnReservedKeys(leaseGuard);
            loadCheckpoint();
        } catch (IOException error) {
            throw new UncheckedIOException("cannot prepare fresh standalone target", error);
        }
    }

    private void loadCheckpoint() throws IOException {
        Optional<TargetCheckpoint> checkpoint = target.checkpoint();
        if (checkpoint.isPresent()) {
            TargetCheckpoint value = checkpoint.get();
            if (!value.epoch().equals(originalTask.fullSyncEpoch()))
                throw new SyncBlockedException("BLOCKED_RESERVED_NAMESPACE",
                        "target checkpoint belongs to another full sync epoch");
            replicationId = value.replicationId();
            appliedOffset.set(value.appliedOffset());
            receivedOffset.set(value.appliedOffset());
            persistedOffset = value.appliedOffset();
            sourceDatabase = value.sourceDatabase();
        }
    }

    @Override
    public void leaseAcquired(WorkerSyncRuntime runtime) {
        generation = runtime.fencingGeneration();
        Duration remaining = Duration.between(Instant.now(), runtime.leaseUntil());
        leaseGuard.grant(remaining.isNegative() || remaining.isZero() ? Duration.ofMillis(1) : remaining);
        targetFence = new TargetFence(originalTask.fullSyncEpoch(), generation, runtime.runtimeId(),
                runtime.leaseOwner(), Instant.now());
        if (recovery)
            publishTargetFence("RECOVERING_PSYNC");
    }

    @Override
    public void leaseRenewed(Duration duration) {
        leaseGuard.renew(duration);
    }

    @Override
    public void revokeLease() {
        leaseGuard.revoke();
    }

    @Override
    public void assertLeaseValid() {
        leaseGuard.assertValid();
    }

    @Override
    public void start() {
        requirePrepared();
        if (recovery)
            throw new IllegalStateException("a recovery runner must be resumed");
        try {
            publishTargetFence("FULL_SYNCING");
            ReplicationReply.FullResync full = requestFullSync("new sync task did not receive FULLRESYNC");
            replicationId = full.replicationId();
            receivedOffset.set(full.offset());
            appliedOffset.set(full.offset());
            phase = "FULL_SYNCING";
            pipeline = workers.submit(() -> runFullPipeline(full));
        } catch (IOException error) {
            throw new UncheckedIOException("cannot start source replication", error);
        }
    }

    @Override
    public void pause() {
        synchronized (applyGate) {
            paused.set(true);
        }
        phase = "PAUSING";
        waitForApplyToStop();
        phase = "PAUSED";
    }

    @Override
    public boolean drain(Duration timeout) {
        // A torn-down runner has nothing in flight a cancel could cut: finish() drains on its own
        // and a failure already closed the source.
        if (cancelled.get() || finishing || TORN_DOWN_PHASES.contains(phase))
            return true;
        synchronized (applyGate) {
            paused.set(true);
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        if (!awaitIdleApplies(timeout) || outage.unconfirmedWrite())
            return false;
        // The paused apply loop writes a cursor a skipped batch deferred before anything else;
        // after the drain the lease is revoked, so this is the last chance (ADR-040 §3).
        while (deferredCursor.dirty() && !cancelled.get() && !stoppedByFailure.get()) {
            if (System.nanoTime() >= deadline)
                return false;
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
        return true;
    }

    @Override
    public void resume() {
        requirePrepared();
        // The coordinator moves the task to INCR_SYNCING for the resume (ADR-040 §3, 2026-12-08):
        // the catch-up is reported again from here. Nothing else made the applier leave its catch-up
        // when the inbox was drained, and the task stayed in INCR_SYNCING until the next command.
        // Both writes precede the un-paused flag the applier waits on, so it sees them.
        phase = "RESUMING";
        caughtUp = false;
        paused.set(false);
        if (pipeline == null || pipeline.isDone()) {
            pipeline = workers.submit(this::runRecoveryPipeline);
        }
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
        SourceReplicationSession current = source;
        if (current != null) {
            try {
                current.readTimeout(Duration.ofSeconds(1));
            } catch (IOException error) {
                throw new UncheckedIOException(error);
            }
        }
        // A busy source never idles for the full 1s read timeout, so the reader only observes
        // finishing once traffic pauses on its own. Give the drain a short grace window, then
        // force the reader out by closing the source: readLoop's finishing branch returns on
        // the resulting error, commands are spooled before received advances, and the offset
        // check below still guards completeness.
        Future<?> pipelineFuture = pipeline;
        if (pipelineFuture != null) {
            try {
                pipelineFuture.get(3, TimeUnit.SECONDS);
            } catch (TimeoutException graceExpired) {
                closeSource();
            } catch (Exception endedOnItsOwn) {
                // The pipeline ended (or the wait was interrupted); waitForPipeline below reports it.
                if (endedOnItsOwn instanceof InterruptedException)
                    Thread.currentThread().interrupt();
            }
        }
        waitForPipeline(Duration.ofSeconds(60));
        if (TORN_DOWN_PHASES.contains(phase))
            throw new IllegalStateException("sync runner ended " + phase + " before finishing: " + lastFailure);
        if (appliedOffset.get() < receivedOffset.get() || deferredCursor.dirty())
            throw new SyncBlockedException("BLOCKED_FINAL_OFFSET_UNCONFIRMED",
                    "target did not reach the final received offset");
        phase = "FINISHED";
    }

    @Override
    public void cancel() {
        leaseGuard.revoke();
        cancelled.set(true);
        paused.set(false);
        closeSource();
        workers.shutdownNow();
        phase = "CANCELLED";
    }

    @Override
    public void updateLimits(WorkerSyncTask task) {
        limits = task;
        applyPacer.limitsUpdated(task.rateLimitOps(), task.bandwidthLimitBytesPerSecond());
    }

    /**
     * Per-frame, transaction, and incremental batch size ceilings (ADR-051). To be called before
     * {@link #prepare()}; the defaults are {@link ReplicationLimits#defaults()}.
     */
    public void configureReplicationLimits(ReplicationLimits replicationLimits) {
        this.replicationLimits = Objects.requireNonNull(replicationLimits, "replication limits are required");
    }

    /**
     * Whether a resume whose source can no longer continue a task without a target cursor starts the
     * full sync over (ADR-052) instead of blocking on {@code BLOCKED_REQUIRES_FULL_RESYNC}. To be
     * called before {@link #prepare()}; the default is on.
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
     * That the task's incremental commands, once the applier has caught up, pass through memory
     * alone (ADR-055): the pool's budget per task, the backlog to switch below and the time a
     * stalled reader waits before it drops the link. To be called before {@link #prepare()}; without
     * it every command goes to the spool.
     */
    public void configureMemoryInbox(MemoryInboxSettings settings) {
        Objects.requireNonNull(settings, "memory inbox settings are required");
        this.memoryPool = new MemoryInboxPool(settings.budgetBytes());
        this.memorySwitchBytes = settings.switchBytes();
        this.memoryParkNanos = TimeUnit.MILLISECONDS.toNanos(settings.parkMillis());
    }

    /**
     * When the spool makes an appended record durable (ADR-048 §2): fdatasync every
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

    @Override
    public String phase() {
        return phase;
    }

    @Override
    public long spoolBytes() {
        return spool == null ? 0 : spool.bytes();
    }

    @Override
    public void close() {
        try {
            leaseGuard.revoke();
            cancelled.set(true);
            closeSource();
            workers.shutdownNow();
            closeQuietly(target);
            if (watermark != null)
                watermark.close();
            // Before the spool, whose closing zeroes the key the index is sealed with (ADR-053).
            IncrementalInbox current = inbox;
            if (current != null)
                current.close();
            closeQuietly(spool);
            closeQuietly(sourceProfile);
            closeQuietly(targetProfile);
        } finally {
            channelsClosed = true;
        }
    }

    private void runFullPipeline(ReplicationReply.FullResync full) {
        try {
            spoolRdb(source, full);
        } catch (Exception error) {
            fail(error);
        }
    }

    private void runRecoveryPipeline() {
        try {
            leaseGuard.assertValid();
            Optional<TargetCheckpoint> existing = checkpointAtFence;
            // The continuation is asked for before anything is re-applied (ADR-052): the source's
            // backlog only moves on while an RDB and a spool are replayed, so a link made behind them
            // was refused for a gap the replay itself created. The reader streams from the
            // continuation into the spool meanwhile; what the reader appends behind the replay, the
            // applier skips (ADR-049: re-delivery is harmless). The offset asked for is the spool's
            // end, the offset the replay would have reached.
            long continuation;
            long baseOffset = -1;
            if (existing.isPresent()) {
                TargetCheckpoint checkpoint = existing.get();
                replicationId = checkpoint.replicationId();
                appliedOffset.set(checkpoint.appliedOffset());
                receivedOffset.accumulateAndGet(checkpoint.appliedOffset(), Math::max);
                sourceDatabase = checkpoint.sourceDatabase();
                TargetCheckpoint adopted = applyTarget(List.of(),
                        new TargetCheckpoint(originalTask.fullSyncEpoch(), generation, replicationId,
                                checkpoint.appliedOffset(), sourceDatabase, Instant.now()));
                appliedOffset.set(adopted.appliedOffset());
                persistedOffset = adopted.appliedOffset();
                receivedOffset.accumulateAndGet(adopted.appliedOffset(), Math::max);
                continuation = continuationOffset(adopted.appliedOffset());
            } else {
                EncryptedSpool.FullMetadata metadata = spool.fullMetadata().orElse(null);
                if (metadata == null) {
                    // Nothing of this full sync is on this disk (a takeover on another worker), and
                    // the target has no cursor: the full sync is all there is to do.
                    if (!freshFullOnResume)
                        throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC",
                                "full sync spool metadata is missing");
                    freshFullOnResume("SPOOL_METADATA_MISSING", -1);
                    return;
                }
                replicationId = metadata.replicationId();
                baseOffset = metadata.baseOffset();
                appliedOffset.set(baseOffset);
                continuation = continuationOffset(baseOffset);
            }
            receivedOffset.accumulateAndGet(continuation, Math::max);
            reportRecovery("RECOVERING_PSYNC", "RECOVERY_FROM_PSYNC");
            try {
                connectPartial(continuation);
            } catch (SyncBlockedException refused) {
                // A task without a cursor has nothing to lose but time: its target is a partial
                // RESTORE of an RDB the source sends whole again.
                if (!"BLOCKED_REQUIRES_FULL_RESYNC".equals(refused.reason()) || existing.isPresent()
                        || !freshFullOnResume)
                    throw refused;
                freshFullOnResume("SOURCE_BACKLOG_GAP", continuation);
                return;
            }
            if (existing.isEmpty()) {
                restartFullProgress();
                applyRdb(baseOffset);
            }
            reportRecovery("RECOVERING_SPOOL", "RECOVERY_FROM_SPOOL");
            replaySpool();
            applyLive();
        } catch (Exception error) {
            fail(error);
        }
    }

    /**
     * Where a resume asks the source to continue: the spool's last durable record and where the target
     * stopped, whichever is further. In the memory phase the disk ends behind the target (ADR-055):
     * what was applied from the queue is not on it, and the source is asked to continue from the
     * cursor then, as from a record.
     */
    private long continuationOffset(long fallback) {
        long durableEnd = spool.durableEndOffset();
        return durableEnd >= 0 ? Math.max(durableEnd, fallback) : fallback;
    }

    /**
     * The full sync of a task without a target cursor starts over inside the same epoch (ADR-052):
     * the source cannot continue the stream the spool ended at ({@code SOURCE_BACKLOG_GAP}), or
     * nothing of the full sync is on this disk ({@code SPOOL_METADATA_MISSING}). The spool of the
     * attempt goes first - its RDB and commands belong to a stream the source no longer offers -
     * then the fresh start's pipeline runs on the wiped directory. The fence stays: it was
     * published for this runtime above.
     */
    private void freshFullOnResume(String reason, long continuationOffset) throws Exception {
        closeSource();
        closeQuietly(spool);
        spool = null;
        // Wiped under its lock, exactly like a start that begins the epoch (ADR-047).
        openSpool(false);
        sync.deleteFullProgress(originalTask.id(), originalTask.fullSyncEpoch(), CHANNEL);
        ReplicationReply.FullResync full = requestFullSync("full resync on resume did not receive FULLRESYNC");
        reportRecovery("FULL_SYNCING", "FULL_RESYNC_STARTED channel=" + CHANNEL + " reason=" + reason
                + " continuationOffset=" + continuationOffset + " fromReplId=" + replicationId
                + " toReplId=" + full.replicationId() + " sourceOffset=" + full.offset());
        replicationId = full.replicationId();
        receivedOffset.set(full.offset());
        appliedOffset.set(full.offset());
        spoolRdb(source, full);
    }

    /**
     * The progress rows of the full sync start over with the attempt that re-applies the spooled
     * RDB (ADR-052): the upsert keeps the greater of old and new, so the first attempt's numbers
     * would hide the re-apply. The RDB is already on disk, so it counts as received.
     */
    private void restartFullProgress() throws IOException {
        sync.deleteFullProgress(originalTask.id(), originalTask.fullSyncEpoch(), CHANNEL);
        fullProgress = new FullSyncProgressTracker(originalTask.id(), originalTask.fullSyncEpoch(), CHANNEL,
                taskFullApplyConcurrency(), sync);
        long rdbBytes = spool.rdbBytes();
        fullProgress.startReceiving(rdbBytes);
        fullProgress.rdbReceived(rdbBytes);
    }

    private ReplicationReply.FullResync requestFullSync(String refusal) throws IOException {
        long started = System.nanoTime();
        source = openSource();
        logFullStage("SOURCE_OPEN", started);
        // start() includes authentication, REPLCONF, PSYNC and the wait for the RDB bulk header.
        started = System.nanoTime();
        ReplicationReply reply = source.start(sourceProfile, null, -1);
        if (!(reply instanceof ReplicationReply.FullResync full))
            throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC", refusal);
        logFullStage("HANDSHAKE_TO_RDB_HEADER", started);
        return full;
    }

    private void logFullStage(String stage, long startedNanos) {
        log.info("SYNC_FULL_STAGE taskId={} channel={} stage={} elapsedMs={}", originalTask.id(), CHANNEL,
                stage, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos));
    }

    private void spoolRdb(SourceReplicationSession session, ReplicationReply.FullResync full) throws Exception {
        leaseGuard.assertValid();
        int restoreConcurrency = taskFullApplyConcurrency();
        fullProgress = new FullSyncProgressTracker(originalTask.id(), originalTask.fullSyncEpoch(), CHANNEL,
                restoreConcurrency, sync);
        fullProgress.startReceiving(full.transfer().length());
        long receiveStarted = System.nanoTime();
        long rdbBytes = session.spoolRdb(full, spool, fullProgress::received);
        fullProgress.rdbReceived(rdbBytes);
        leaseGuard.assertValid();
        spool.saveFullMetadata(full.replicationId(), full.offset());
        logFullStage("RDB_RECEIVE_AND_SPOOL", receiveStarted);
        leaseGuard.assertValid();
        session.acknowledge(full.offset());
        session.readTimeout(Duration.ofSeconds(1));
        reader = workers.submit(this::readLoop);
        applyRdb(full.offset());
        replaySpool();
        applyLive();
    }

    private void applyRdb(long baseOffset) throws IOException {
        long applyStarted = System.nanoTime();
        phase = "FULL_SYNCING";
        int restoreConcurrency = taskFullApplyConcurrency();
        if (fullProgress == null)
            fullProgress = new FullSyncProgressTracker(originalTask.id(), originalTask.fullSyncEpoch(), CHANNEL,
                    restoreConcurrency, sync);
        int restoreQueueCapacity = Math.max(fullApplyQueueCapacity, restoreConcurrency);
        try (var input = spool.openRdb()) {
            try (var restores = new FullRestorePool(targetProfile, endpoints, originalTask.targetDb(),
                    originalTask.id(), connectTimeout, fullApplySocketTimeout, restoreConcurrency,
                    restoreQueueCapacity, fullApplyQueueMaxBytes, taskFullApplyPipelineSize(),
                    fullApplyTransactionMaxBytes, targetFence, leaseGuard,
                    this::waitForApplyPermission, this::targetApplyFinished, fullProgress::applied)) {
                // Split events never fire with a null writer: a null options keeps the parser legacy.
                SplitOptions options = splitEnabled() ? splitSettings.toParserOptions() : null;
                try (SplitKeyRestoreWriter splitWriter = options == null
                        ? null
                        : new SplitKeyRestoreWriter(new StandaloneSplitChannel(targetProfile, endpoints,
                                originalTask.targetDb(), originalTask.id(), CHANNEL, connectTimeout,
                                fullApplySocketTimeout),
                                originalTask.id(), CHANNEL, targetFence, leaseGuard, splitSettings,
                                this::waitForApplyPermission, this::targetApplyFinished, fullProgress,
                                sync, meters)) {
                    try {
                        RdbStreamParser parser = new RdbStreamParser(input);
                        // Asked for the target's version behind the RDB header, when the source is
                        // above RDB 9; payloads are then encoded for it (ADR-041 §1).
                        parser.parse(event -> fullProgress.parsed(parser.position(),
                                applyRdbEvent(event, restores, splitWriter)), options,
                                new TargetEncodingResolver(targetProfile, endpoints, originalTask.id(), CHANNEL));
                        fullProgress.parsingComplete(parser.position());
                        splitFallback.increment(parser.decodeFallbacks());
                        restores.awaitCompletion();
                    } catch (UncheckedIOException error) {
                        throw error.getCause();
                    }
                }
            } catch (UncheckedIOException error) {
                throw error.getCause();
            }
        }
        sourceDatabase = 0;
        TargetCheckpoint checkpoint = applyTarget(List.of(),
                new TargetCheckpoint(originalTask.fullSyncEpoch(), generation, replicationId,
                        baseOffset, sourceDatabase, Instant.now()));
        appliedOffset.set(checkpoint.appliedOffset());
        persistedOffset = checkpoint.appliedOffset();
        logFullStage("RDB_APPLY_AND_CHECKPOINT", applyStarted);
        fullProgress.completed();
        spool.discardFullRdb();
        updateChannel("INCR_SYNCING");
        phase = "INCR_SYNCING";
        reporter.transition(originalTask.id(), SyncContractStatus.INCR_SYNCING, null, null, null,
                "full RDB applied; incremental replication started");
    }

    private boolean applyRdbEvent(RdbEvent event, FullRestorePool restores, SplitKeyRestoreWriter splitWriter) {
        try {
            if (event instanceof RdbEvent.KeyValue keyValue) {
                if (keyValue.database() == originalTask.sourceDb() && filter.accepts(keyValue.key())) {
                    restores.submit(new TargetCommandSession.RestoreRequest(
                            keyValue.key(), keyValue.absoluteExpireMillis(), keyValue.dumpPayload()));
                    return true;
                }
            } else if (event instanceof RdbEvent.FunctionLibrary function) {
                waitForApplyPermission();
                try {
                    loadFunction(function.payload());
                } finally {
                    targetApplyFinished();
                }
            } else if (event instanceof RdbEvent.BigKeyValueBegin begin) {
                if (splitWriter == null)
                    throw new IllegalStateException("split begin without a split writer");
                if (begin.database() == originalTask.sourceDb() && filter.accepts(begin.key()))
                    splitWriter.begin(begin);
                else
                    splitWriter.skipPassively(); // filtered out: swallow until the end event
                return true;
            } else if (event instanceof RdbEvent.KeyElement element) {
                splitWriter.element(element);
            } else if (event instanceof RdbEvent.BigKeyValueEnd end) {
                splitWriter.end(end);
            } else if (event instanceof RdbEvent.SkippedKey skipped) {
                splitWriter.skipped(skipped);
            }
            return false;
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private boolean splitEnabled() {
        return splitSettings.enabled() && commandPolicy().allowSafeSplit();
    }

    private void readLoop() {
        readerStarted = true;
        while (!cancelled.get() && !stoppedByFailure.get()) {
            try {
                SourceReplicationSession currentSource = source;
                // Null is the end of the reader - the task is finishing, closing or cancelled - unless
                // the memory phase's back-pressure dropped the link (ADR-055): then it is made again
                // once the pool is half empty, never while finishing.
                if (currentSource == null && !sourceParked)
                    return;
                leaseGuard.assertValid();
                // Finishing exits at the first boundary outside any transaction, rather than
                // waiting for a 1s stream silence that a busy source never hits. Never cuts
                // MULTI...EXEC: a MULTI still lying in the spool, not yet seen by the applier's
                // assembler, is seen here by the stream's own state. What was read is on disk;
                // the applier hands it all out before it ends (ADR-054).
                if (finishing && !inbox.insideTransaction()
                        && (transactionBatcher == null || !transactionBatcher.hasOpenTransaction()))
                    return;
                // The memory phase's budget stands before each read (ADR-055); it also makes the parked link again.
                if (sourceParked || inbox.inMemoryPhase()) {
                    currentSource = awaitMemoryRoom();
                    if (currentSource == null)
                        return;
                    leaseGuard.assertValid();
                }
                // Checked here, the last wait being over: the inbox never waits for the applier.
                ReplicationCommand command = currentSource.readCommand();
                leaseGuard.assertValid();
                inbox.publish(command);
                currentSource.acknowledge(command.endOffset());
                watermark.read();
                refreshSourceMasterIfNeeded();
                // The wait for room ends where the applier can catch up to. Never inside a transaction:
                // its commands are applied as a whole, so what lies behind an open MULTI gives no space
                // back until its EXEC is read. The rest of it is read on, within the tenth of the limit
                // the wait leaves (more than that blocks the task, in the spool's append). What the wait
                // seals comes back as soon as it is applied; the idle applier asks for it.
                if (!inbox.insideTransaction())
                    while (!cancelled.get() && !stoppedByFailure.get() && !finishing
                            && spool.bytes() >= limits.spoolLimitBytes() * 9 / 10) {
                        leaseGuard.assertValid();
                        spool.sealActiveSegment();
                        Thread.sleep(100);
                    }
                updateChannelThrottled("RUNNING");
            } catch (SocketTimeoutException timeout) {
                // The session already acknowledged the idle link before rethrowing the timeout.
                if (finishing)
                    return;
                // Read-only, and it keeps its failures to itself: only the master refresh may
                // fail the task from here.
                watermark.read();
                try {
                    refreshSourceMasterIfNeeded();
                } catch (IOException refreshFailure) {
                    fail(refreshFailure);
                    return;
                }
            } catch (RespProtocolException | SyncBlockedException unsafe) {
                fail(unsafe);
                return;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (LeaseGuard.LeaseLostException error) {
                // Nothing is left to renew the lease, so a reader that reconnected here would ask
                // the source for a PSYNC every turn until the control loop notices. The failure path
                // steps aside as every lease loss does (2026-12-20, live ⑧ of ADR-055).
                fail(error);
                return;
            } catch (Exception error) {
                if (cancelled.get() || stoppedByFailure.get())
                    return;
                if (finishing)
                    return;
                lastFailure = "source read interrupted: " + safe(error);
                try {
                    reconnect("source backlog cannot continue after disconnect");
                    // A link the memory phase dropped may be the one that could not be made again.
                    linkRestored();
                } catch (Exception reconnectFailure) {
                    fail(reconnectFailure);
                    return;
                }
            }
        }
    }

    private void replaySpool() throws IOException {
        // Every path here has the full data and its checkpoint on the target.
        live = true;
        leaseGuard.assertValid();
        int batchSize = incrementalBatchSize();
        long batchMaxBytes = replicationLimits.incrementalBatchMaxBytes();
        var batch = new java.util.ArrayList<ReplicationCommand>(batchSize);
        long[] batchBytes = {0};
        spool.forEachCommandAfter(appliedOffset.get(),
                command -> {
                    // The byte cap stays: a backlog's replay is bounded by it as a live batch is (ADR-054).
                    if (!batch.isEmpty() && batchBytes[0] + command.encodedBytes() > batchMaxBytes) {
                        applyBatchWhenAllowed(batch);
                        batch.clear();
                        batchBytes[0] = 0;
                    }
                    batch.add(command);
                    batchBytes[0] += command.encodedBytes();
                    if (batch.size() == batchSize) {
                        applyBatchWhenAllowed(batch);
                        batch.clear();
                        batchBytes[0] = 0;
                    }
                });
        if (!batch.isEmpty())
            applyBatchWhenAllowed(batch);
    }

    private void applyLive() throws Exception {
        while (!cancelled.get() && !stoppedByFailure.get()) {
            if (paused.get()) {
                pausedTurn();
                continue;
            }
            switchToMemoryIfNeeded();
            List<ReplicationCommand> batch = inbox.next(incrementalBatchSize(),
                    TimeUnit.MILLISECONDS.toNanos(250));
            if (batch.isEmpty()) {
                flushDeferredCursorIfDue();
                // The prune behind the last batch may have been throttled, and a reader waiting on the
                // spool limit for the space of what it sealed has nothing else to wait for.
                spool.pruneCommandsThrough(persistedOffset);
            } else
                applyBatchWhenAllowed(batch);
            if (finishing && (reader == null || reader.isDone()) && inbox.drained()) {
                assertCompleteTransactionInput();
                flushDeferredCursor();
                if (appliedOffset.get() >= receivedOffset.get())
                    return;
            }
            markCaughtUpIfNeeded();
            saveMetricThrottled();
        }
    }

    /**
     * The applier's switch to the memory phase (ADR-055), once the backlog behind it is below the
     * switch bytes and the stream stands outside a transaction: from here the reader queues what it
     * receives against the pool instead of writing it to the disk. Not while finishing - the rest of
     * the stream is the spool's - and once only: the inbox never goes back. The switch point is
     * {@code at}; what is on disk up to it is replayed as before and pruned as it is applied.
     */
    private void switchToMemoryIfNeeded() throws IOException {
        if (memoryPool == null || finishing || inbox.inMemoryPhase())
            return;
        long split = inbox.switchToMemory();
        if (split < 0)
            return;
        targetEvent("INCREMENTAL_BUFFER_SWITCHED channel=" + CHANNEL + " at=" + split + " lagBytes="
                + inbox.lagBytes() + " budgetBytes=" + memoryPool.budgetBytes());
        // The disk of what was applied so far goes now: the spool takes nothing more.
        spool.pruneCommandsThrough(persistedOffset);
    }

    /**
     * One turn of the applier while the task is paused: the deferred cursor goes out first (ADR-040
     * §3, it must not wait behind the permission gate of a drain) and the sampler keeps sampling
     * (ADR-043), because the source moves on while nothing is applied.
     */
    private void pausedTurn() throws IOException {
        flushDeferredCursor();
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(50));
        saveMetricThrottled();
    }

    private void applyBatchWhenAllowed(List<ReplicationCommand> commands) throws IOException {
        // A pause that lands while a batch is in hand, or between taking a batch and asking for the
        // permission, keeps the applier here until the resume: an idle poll can still return a
        // command for a moment after the pause. Pacing runs outside activeApplies (ADR-051) so a
        // large command under a low bandwidth limit never holds pause() or shutdown drain().
        while (paused.get() && !cancelled.get() && !stoppedByFailure.get())
            pausedTurn();
        applyBatch(commands, true);
    }

    /** Un-gated entry kept for reflection unit tests that invoke applyBatch without a live lease. */
    private void applyBatch(List<ReplicationCommand> commands) throws IOException {
        applyBatch(commands, false);
    }

    private void applyBatch(List<ReplicationCommand> commands, boolean gated) throws IOException {
        if (transactionBatcher == null) {
            applyOrdinaryBatch(commands, gated);
            return;
        }
        final List<SourceTransactionAssembler.Unit> units;
        try {
            units = transactionBatcher.accept(commands, appliedOffset.get(), incrementalBatchSize());
        } catch (SourceTransactionAssembler.AssemblyException invalid) {
            throw new SyncBlockedException(invalid.reason(), invalid.detail());
        } catch (IllegalStateException invalid) {
            throw new SyncBlockedException(invalid.getMessage(), "source transaction cannot be assembled");
        }
        for (var unit : units) {
            if (!unit.transaction()) {
                applyOrdinaryBatch(unit.commands(), gated);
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
                    ApplyPacer.encodedBytes(unit.commands()), observations, gated);
        }
    }

    private void assertCompleteTransactionInput() {
        if (transactionBatcher == null)
            return;
        try {
            transactionBatcher.endOfInput();
        } catch (SourceTransactionAssembler.AssemblyException incomplete) {
            throw new SyncBlockedException(incomplete.reason(), incomplete.detail());
        } catch (IllegalStateException incomplete) {
            throw new SyncBlockedException(incomplete.getMessage(), "source ended inside transaction");
        }
    }

    private void applyOrdinaryBatch(List<ReplicationCommand> commands, boolean gated) throws IOException {
        int maxCommands = incrementalBatchSize();
        long maxBytes = replicationLimits.incrementalBatchMaxBytes();
        var observations = new SyncCommandObservations.Batch();
        var planned = new java.util.ArrayList<CommandPlan.PlannedCommand>();
        long plannedBytes = 0;
        long operations = 0;
        long sourceBytes = 0;
        int db = sourceDatabase;
        ReplicationCommand last = null;
        for (ReplicationCommand command : commands) {
            if (command.endOffset() <= appliedOffset.get())
                continue;
            CommandPlan plan;
            if ("SELECT".equals(command.name())) {
                db = selectedDatabase(command);
                plan = CommandPlan.skip();
            } else if (db == originalTask.sourceDb()) {
                plan = planner.plan(command);
            } else {
                plan = CommandPlan.skip();
            }
            if (plan.disposition() == CommandPlan.Disposition.BLOCK)
                throw new SyncBlockedException(plan.reason() != null && plan.reason().startsWith("BLOCKED_")
                        ? plan.reason()
                        : "BLOCKED_UNSUPPORTED_COMMAND",
                        "command " + command.name() + " at offset " + command.endOffset()
                                + command.argumentCountLabel() + " cannot be applied");
            plan = withAbsoluteExpiry(plan, command.endOffset());
            plan = TargetEncodingResolver.rewriteForTarget(dialectRewriter, plan);
            List<CommandPlan.PlannedCommand> cmdPlanned = plan.commands();
            long cmdPlannedBytes = 0;
            for (CommandPlan.PlannedCommand item : cmdPlanned)
                cmdPlannedBytes += item.encodedBytes();
            if (!cmdPlanned.isEmpty() && !planned.isEmpty()
                    && (planned.size() + cmdPlanned.size() > maxCommands
                            || plannedBytes + cmdPlannedBytes > maxBytes)) {
                paceAndCommit(planned, last.endOffset(), db, operations, sourceBytes, observations, gated);
                planned = new java.util.ArrayList<>();
                plannedBytes = 0;
                observations = new SyncCommandObservations.Batch();
                operations = 0;
                sourceBytes = 0;
                last = null;
            }
            planned.addAll(cmdPlanned);
            plannedBytes += cmdPlannedBytes;
            observations.ordinary(command, plan);
            operations++;
            sourceBytes += ApplyPacer.encodedBytes(command);
            last = command;
            if (!planned.isEmpty() && (planned.size() >= maxCommands || plannedBytes >= maxBytes)) {
                paceAndCommit(planned, last.endOffset(), db, operations, sourceBytes, observations, gated);
                planned = new java.util.ArrayList<>();
                plannedBytes = 0;
                observations = new SyncCommandObservations.Batch();
                operations = 0;
                sourceBytes = 0;
                last = null;
            }
        }
        if (last != null)
            paceAndCommit(planned, last.endOffset(), db, operations, sourceBytes, observations, gated);
    }

    private void paceAndCommit(List<CommandPlan.PlannedCommand> planned, long endOffset, int nextSourceDatabase,
            long operations, long sourceBytes, SyncCommandObservations.Batch observations, boolean gated)
            throws IOException {
        if (!gated) {
            applyPacer.acquire(operations, sourceBytes, limits.rateLimitOps(),
                    limits.bandwidthLimitBytesPerSecond());
            sourceDatabase = nextSourceDatabase;
            commitPlanned(planned, endOffset, observations);
            return;
        }
        while (true) {
            while (paused.get() && !cancelled.get() && !stoppedByFailure.get())
                pausedTurn();
            if (cancelled.get() || stoppedByFailure.get())
                throw new CancellationException("sync runner stopped before target apply");
            leaseGuard.assertValid();
            boolean acquired = applyPacer.acquire(operations, sourceBytes, limits.rateLimitOps(),
                    limits.bandwidthLimitBytesPerSecond(), () -> {
                        if (paused.get() || cancelled.get() || stoppedByFailure.get())
                            return true;
                        leaseGuard.assertValid();
                        return false;
                    });
            if (!acquired) {
                if (paused.get() && !cancelled.get() && !stoppedByFailure.get()) {
                    pausedTurn();
                    continue;
                }
                throw new CancellationException("sync runner stopped while pacing target apply");
            }
            if (paused.get() && !cancelled.get() && !stoppedByFailure.get()) {
                pausedTurn();
                continue;
            }
            waitForApplyPermission();
            try {
                sourceDatabase = nextSourceDatabase;
                commitPlanned(planned, endOffset, observations);
            } finally {
                targetApplyFinished();
            }
            return;
        }
    }

    private void commitPlanned(List<CommandPlan.PlannedCommand> planned, long endOffset,
            SyncCommandObservations.Batch observations)
            throws IOException {
        TargetCheckpoint committed;
        if (planned.isEmpty()) {
            // Nothing reaches the target (source PING, filtered-out keys, other databases): the
            // in-memory offset advances now and the cursor follows with the next carrying batch
            // or the idle flush (ADR-040 §3).
            deferredCursor.mark(endOffset, System.nanoTime());
            committed = new TargetCheckpoint(originalTask.fullSyncEpoch(), generation, replicationId,
                    endOffset, sourceDatabase, Instant.now());
        } else {
            committed = applyTarget(planned, new TargetCheckpoint(originalTask.fullSyncEpoch(), generation,
                    replicationId, endOffset, sourceDatabase, Instant.now()));
            persistedOffset = committed.appliedOffset();
            deferredCursor.written(committed.appliedOffset());
        }
        appliedOffset.set(committed.appliedOffset());
        observations.confirmed();
        if (shouldLeaveCaughtUp(caughtUp, appliedOffset.get(), receivedOffset.get(), inbox.drained())) {
            caughtUp = false;
            phase = "INCR_SYNCING";
            reporter.transition(originalTask.id(), SyncContractStatus.INCR_SYNCING, null, null, null,
                    "incremental backlog detected");
        }
        updateChannelThrottled("RUNNING");
        saveMetricThrottled();
        spool.pruneCommandsThrough(persistedOffset);
    }

    /**
     * Asks the source to continue at {@code continuation} - on a resume, the spool's end, asked for
     * before the backlog is applied (ADR-052) - and starts the reader behind the answer.
     */
    private void connectPartial(long continuation) throws IOException {
        leaseGuard.assertValid();
        closeSource();
        source = openSource();
        continueFrom(source, continuation, "source backlog no longer contains the requested offset");
        reader = workers.submit(this::readLoop);
    }

    private void reconnect(String refusal) throws IOException {
        leaseGuard.assertValid();
        long offset = receivedOffset.get();
        closeSource();
        source = openSource();
        continueFrom(source, offset, refusal);
    }

    /**
     * The memory phase's back-pressure, before each read (ADR-055), by {@link MemoryBackpressure}: at
     * the budget, outside a transaction, the reader stops reading; after {@link #memoryParkNanos} of
     * that - counted until the pool is back at half, a read above half does not end it - it drops
     * the link, and makes it again, from what was received, once the pool is half
     * empty - a source whose backlog no longer reaches that far blocks with
     * {@code BLOCKED_REQUIRES_FULL_RESYNC}. While finishing it goes on waiting and never drops the
     * link. Reader's thread.
     *
     * @return the session to read from, or null when the reader ends here: cancelled, stopped by a
     *         failure, or finishing with the link down
     */
    private SourceReplicationSession awaitMemoryRoom() throws IOException, InterruptedException {
        while (!cancelled.get() && !stoppedByFailure.get()) {
            switch (backpressure.step(sourceParked, finishing, inbox.insideTransaction(), memoryPool.full(),
                    memoryPool.hasRoomToResume(), System.nanoTime(), memoryParkNanos)) {
                case READ -> {
                    return source;
                }
                case STALLED -> memoryEvent(MemoryEvent.STALLED, "the memory buffer is at its budget ("
                        + MemoryInboxSettings.mib(memoryPool.budgetBytes())
                        + "), the reader stops reading until the applier has made room");
                case DROP_LINK -> {
                    closeSource();
                    sourceParked = true;
                    memoryEvent(MemoryEvent.DISCONNECTED, "the memory buffer stayed at its budget for "
                            + TimeUnit.NANOSECONDS.toMillis(memoryParkNanos)
                            + " ms without falling to half, the source link is dropped at offset "
                            + receivedOffset.get() + " until the buffer falls to half");
                }
                case MAKE_LINK -> {
                    // Dated as of now: the gap in the refusal is what the source has beyond what was received.
                    watermark.read();
                    reconnect(memoryRefusal());
                    linkRestored();
                    return source;
                }
                case END -> {
                    return null;
                }
                case WAIT -> {
                }
            }
            Thread.sleep(100);
        }
        return null;
    }

    /** The link is made again after the memory phase dropped it (ADR-055): the reads go on from what was received. */
    private void linkRestored() {
        if (!sourceParked)
            return;
        sourceParked = false;
        memoryEvent(MemoryEvent.RECONNECTED, "the source link is made again from offset "
                + receivedOffset.get() + " as the memory buffer fell to half its budget");
    }

    /** The refusal of a link the memory phase makes again (ADR-055): what the source would have to resend. */
    private String memoryRefusal() {
        SourceOffsetWatermark current = watermark;
        SourceOffsetWatermark.Watermark reading = current == null ? null : current.watermark();
        long received = receivedOffset.get();
        String gap = "unknown";
        if (reading != null && reading.offset().replicationId().equals(replicationId)) {
            long gapBytes = Math.max(0, reading.offset().offset() - received);
            gap = gapBytes + " (source offset " + reading.offset().offset() + ")";
        }
        return "the source backlog cannot continue a memory buffer: bufferMode=MEMORY received=" + received
                + " gapBytes=" + gap;
    }

    /** One line per kind per minute: a stalled reader polls a hundred times a second. */
    private void memoryEvent(MemoryEvent kind, String line) {
        long now = System.nanoTime();
        if (now - memoryEventNanos[kind.ordinal()] < MEMORY_EVENT_INTERVAL_NANOS)
            return;
        memoryEventNanos[kind.ordinal()] = now;
        targetEvent("MEMORY_BUFFER_" + kind.name() + " channel=" + CHANNEL + " " + line);
    }

    /**
     * PSYNC at {@code offset} and switches the session to the command stream. A FULLRESYNC answer
     * past {@code offset} under the replication id the task stopped at is retried for the byte
     * behind it first (see {@link SourceReplicationSession#startContinuation(String, long)}); a
     * FULLRESYNC that remains blocks with {@code refusal} unless it starts at {@code offset} under
     * that id, in which case the session drains the RDB and continues.
     */
    private void continueFrom(SourceReplicationSession session, long offset, String refusal) throws IOException {
        ReplicationReply reply = session.startContinuation(replicationId, offset);
        if (reply instanceof ReplicationReply.FullResync full) {
            if (!SourceReplicationSession.startsAtOurOffset(full, replicationId, offset))
                throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC", refusal);
            log.info(
                    "Standalone sync task {}: the source offers a full resync at offset {} where the task stopped, discarded the RDB ({} bytes)",
                    originalTask.id(), offset, session.drainRdb(full));
        }
        if (reply instanceof ReplicationReply.Continue continued && continued.replicationId() != null)
            replicationId = continued.replicationId();
        session.continueCommands(offset);
        session.readTimeout(Duration.ofSeconds(1));
    }

    private void markCaughtUpIfNeeded() {
        if (!stoppedByFailure.get() && !caughtUp && appliedOffset.get() == receivedOffset.get()
                && inbox.drained()) {
            caughtUp = true;
            phase = "CAUGHT_UP";
            reporter.transition(originalTask.id(), SyncContractStatus.CAUGHT_UP, 0L, null, null,
                    "target checkpoint caught up with received offset");
            saveMetric();
        }
    }

    private void updateChannelThrottled(String status) {
        long now = System.nanoTime();
        if (now - lastSummaryNanos < TimeUnit.SECONDS.toNanos(1))
            return;
        lastSummaryNanos = now;
        updateChannel(status);
    }

    private void updateChannel(String status) {
        sync.upsertChannel(new WorkerSyncChannelCheckpoint(originalTask.id(), CHANNEL,
                sourceEndpoint.host() + ":" + sourceEndpoint.port(), null, replicationId, receivedOffset.get(),
                appliedOffset.get(), status, Instant.now(), Instant.now()));
    }

    private void saveMetricThrottled() {
        long now = System.nanoTime();
        if (now - lastMetricNanos < metricIntervalNanos)
            return;
        lastMetricNanos = now;
        saveMetric();
    }

    private void saveMetric() {
        Instant now = Instant.now();
        long elapsedMillis = Math.max(1, Duration.between(lastMetricAt, now).toMillis());
        long currentReceived = receivedOffset.get();
        long currentApplied = appliedOffset.get();
        long sourceBytesPerSecond = Math.max(0, currentReceived - lastMetricReceived) * 1000 / elapsedMillis;
        long targetBytesPerSecond = Math.max(0, currentApplied - lastMetricApplied) * 1000 / elapsedMillis;
        // RPO (ADR-043 §2): zero only when the reader's last reading of the source's offset is
        // fresh, is of this replication id and is covered by what the target has applied; the
        // estimate then counts the bytes the source had propagated but the target has not
        // applied, which are more than the reader has taken in so far.
        long gap = Math.max(0, currentReceived - currentApplied);
        SourceOffsetWatermark.Watermark reading = watermark == null ? null : watermark.watermark();
        long outstanding = Math.max(gap,
                SourceOffsetWatermark.outstanding(reading, replicationId, currentApplied));
        boolean provenZero = live
                && SourceOffsetWatermark.provesZero(reading, replicationId, currentApplied, now);
        Long estimatedLag = targetBytesPerSecond > 0 ? outstanding / targetBytesPerSecond : null;
        Long eta = calculateCatchUpEta(outstanding, sourceBytesPerSecond, targetBytesPerSecond);
        sync.saveMetric(new WorkerSyncMetricSnapshot(originalTask.id(), CHANNEL,
                provenZero ? 0L : null, estimatedLag, gap, outstanding,
                sourceBytesPerSecond, targetBytesPerSecond, eta,
                provenZero ? "OFFSET_WATERMARK" : "OFFSET_THROUGHPUT", provenZero ? "HIGH" : "MEDIUM",
                now));
        // The task's RPO is the latest observation (ADR-043): a transition alone carried it before,
        // which left the zero of the catch-up on the task through backlogs and pauses.
        sync.updateTaskRpo(originalTask.id(), provenZero ? 0L : null);
        lastMetricReceived = currentReceived;
        lastMetricApplied = currentApplied;
        lastMetricAt = now;
    }

    static Long calculateCatchUpEta(long gap, long sourceBytesPerSecond, long targetBytesPerSecond) {
        if (gap == 0)
            return 0L;
        if (targetBytesPerSecond <= sourceBytesPerSecond)
            return null;
        return gap / Math.max(1, targetBytesPerSecond - sourceBytesPerSecond);
    }

    static boolean shouldLeaveCaughtUp(boolean caughtUp, long appliedOffset, long receivedOffset,
            boolean inboxDrained) {
        return caughtUp && (appliedOffset < receivedOffset || !inboxDrained);
    }

    private int selectedDatabase(ReplicationCommand command) {
        if (command.arguments().size() != 2)
            throw new SyncBlockedException("BLOCKED_INVALID_SELECT", "SELECT has an invalid argument count");
        try {
            int database = Integer.parseInt(new String(
                    command.arguments().get(1), java.nio.charset.StandardCharsets.US_ASCII));
            if (database < 0)
                throw new NumberFormatException();
            return database;
        } catch (NumberFormatException error) {
            throw new SyncBlockedException("BLOCKED_INVALID_SELECT", "SELECT database is invalid");
        }
    }

    private int taskFullApplyConcurrency() {
        int configured = limits.fullApplyConcurrency();
        return configured > 0 ? configured : fullApplyConcurrency;
    }

    private int taskFullApplyPipelineSize() {
        int configured = limits.fullApplyPipelineSize();
        return configured > 0 ? configured : fullApplyPipelineSize;
    }

    /**
     * Commands per incremental target batch (ADR-040 §3), live and replay alike. Read on every batch, so a
     * changed task row applies without a restart; a larger batch is one longer MULTI on the target and a
     * larger replay window after an uncertain result.
     */
    private int incrementalBatchSize() {
        int configured = limits.incrementalApplyPipelineSize();
        int size = configured > 0 ? configured : incrementalApplyPipelineSize;
        long rate = limits.rateLimitOps();
        // A low rate must not park a whole batch for long: 1,000 commands at 1,000 ops/s would hold a pause
        // or a stop for a second. One batch is at most a fifth of a second's allowance.
        return rate > 0 ? (int) Math.max(1, Math.min(size, rate / 5)) : size;
    }

    /** The watermark's own connection to the source; it only reads {@code INFO replication} (ADR-043 §2). */
    private TargetCommandSession openWatermarkSession() throws IOException {
        return new TargetCommandSession(sourceProfile, sourceEndpoint, originalTask.sourceDb(),
                originalTask.id(), connectTimeout, fullApplySocketTimeout);
    }

    private SourceReplicationSession openSource() throws IOException {
        RedisEndpoint previous = sourceEndpoint;
        sourceEndpoint = endpoints.resolvePrimary(sourceProfile);
        if (previous != null && !previous.equals(sourceEndpoint)) {
            sync.appendTaskEvent(originalTask.id(), "sync:" + targetFence.workerId(),
                    "SOURCE_MASTER_CHANGED from=" + address(previous) + " to=" + address(sourceEndpoint));
        }
        return openSourceSession();
    }

    /**
     * A link to the source: it acknowledges no record that is neither on disk in the spool nor
     * applied on the target (ADR-048 §2).
     */
    private SourceReplicationSession openSourceSession() throws IOException {
        SourceReplicationSession session = new SourceReplicationSession(sourceProfile, sourceEndpoint,
                connectTimeout);
        session.configureFrameLimits(replicationLimits.maxFrameBytes(), replicationLimits.maxArguments());
        session.acknowledgeUpTo(spool, appliedOffset::get, leaseGuard);
        return session;
    }

    /** Writes a cursor deferred by skipped batches once it has waited the idle period. */
    private void flushDeferredCursorIfDue() throws IOException {
        if (deferredCursor.due(System.nanoTime()))
            flushDeferredCursor();
    }

    /**
     * The deferred cursor write on the apply thread: read-validate, then the WATCH-protected write
     * (two round trips, through the same recovery loop as every batch). Counted as an apply so a
     * pause or drain waits for it.
     */
    private void flushDeferredCursor() throws IOException {
        if (!deferredCursor.dirty())
            return;
        activeApplies.incrementAndGet();
        try {
            TargetCheckpoint committed = applyTarget(List.of(), new TargetCheckpoint(
                    originalTask.fullSyncEpoch(), generation, replicationId, deferredCursor.offset(),
                    sourceDatabase, Instant.now()));
            persistedOffset = committed.appliedOffset();
            deferredCursor.written(committed.appliedOffset());
            spool.pruneCommandsThrough(persistedOffset);
        } finally {
            targetApplyFinished();
        }
    }

    private TargetCheckpoint applyTarget(List<CommandPlan.PlannedCommand> commands, TargetCheckpoint checkpoint)
            throws IOException {
        TargetCheckpoint previous = live && memoryPool == null ? outage.previous() : null;
        TargetCheckpoint confirmed = targetBatches.apply(new TargetBatchApplier.SessionBatch(() -> target, commands),
                checkpoint, targetFence, leaseGuard, previous, this::awaitTarget);
        outage.confirmed(confirmed);
        return confirmed;
    }

    private void awaitTarget(int attempt, boolean pendingWrite) {
        if (attempt == 1) {
            if (caughtUp && "CAUGHT_UP".equals(phase)) {
                caughtUp = false;
                phase = "INCR_SYNCING";
                reporter.transition(originalTask.id(), SyncContractStatus.INCR_SYNCING, null, null, null,
                        "incremental target disconnected");
            }
            log.warn("Sync task {} waiting for target connectivity", originalTask.id());
        }
        outage.await(attempt, pendingWrite);
    }

    /** ADR-040 §5: the failed session is closed and nothing is written until the fresh one has read the state. */
    private void reopenTargetSession() throws IOException {
        reopenTarget();
    }

    private void targetEvent(String line) {
        sync.appendTaskEvent(originalTask.id(), "sync:" + targetFence.workerId(), line);
    }

    private void loadFunction(byte[] payload) throws IOException {
        try {
            target.loadFunction(payload, targetFence, leaseGuard);
        } catch (IOException | RespProtocolException error) {
            reopenTarget();
            target.loadFunction(payload, targetFence, leaseGuard);
        }
    }

    private void reopenTarget() throws IOException {
        closeQuietly(target);
        RedisEndpoint previous = targetEndpoint;
        targetEndpoint = endpoints.resolvePrimary(targetProfile);
        target = new TargetCommandSession(targetProfile, targetEndpoint, originalTask.targetDb(),
                originalTask.id(), connectTimeout, fullApplySocketTimeout);
        if (previous != null && !previous.equals(targetEndpoint)) {
            sync.appendTaskEvent(originalTask.id(), "sync:" + targetFence.workerId(),
                    "TARGET_MASTER_CHANGED from=" + address(previous) + " to=" + address(targetEndpoint));
        }
    }

    private void refreshSourceMasterIfNeeded() throws IOException {
        if (sourceProfile.mode() != WorkerClusterMode.SENTINEL)
            return;
        long now = System.nanoTime();
        if (now - lastSourceMasterCheckNanos < TimeUnit.SECONDS.toNanos(1))
            return;
        lastSourceMasterCheckNanos = now;
        RedisEndpoint current = endpoints.resolvePrimary(sourceProfile);
        if (current.equals(sourceEndpoint))
            return;
        long offset = receivedOffset.get();
        closeSource();
        RedisEndpoint previous = sourceEndpoint;
        sourceEndpoint = current;
        source = openSourceSession();
        continueFrom(source, offset, "new Sentinel master cannot continue from the current replication offset");
        // The watermark's connection still points at the old master: drop it, the next reading
        // reopens against sourceEndpoint.
        watermark.reset();
        sync.appendTaskEvent(originalTask.id(), "sync:" + targetFence.workerId(),
                "SOURCE_MASTER_CHANGED from=" + address(previous) + " to=" + address(sourceEndpoint));
    }

    private static String address(RedisEndpoint endpoint) {
        return endpoint.host() + ":" + endpoint.port();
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
            return json.readValue(originalTask.commandPolicyJson(), SyncCommandPolicy.class);
        } catch (IOException error) {
            throw new IllegalArgumentException("invalid sync command policy", error);
        }
    }

    private void requirePrepared() {
        if (spool == null || target == null || generation < 1)
            throw new IllegalStateException("sync runner is not prepared and leased");
    }

    private void waitForApplyToStop() {
        if (!awaitIdleApplies(Duration.ofSeconds(30)))
            throw new IllegalStateException("timed out waiting for target checkpoint");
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

    private void waitForApplyPermission() {
        while (!cancelled.get() && !stoppedByFailure.get()) {
            leaseGuard.assertValid();
            synchronized (applyGate) {
                if (!paused.get()) {
                    activeApplies.incrementAndGet();
                    return;
                }
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
        throw new CancellationException("sync runner stopped before target apply");
    }

    private void targetApplyFinished() {
        activeApplies.decrementAndGet();
    }

    private void waitForPipeline(Duration timeout) {
        Future<?> future = pipeline;
        if (future == null)
            return;
        try {
            future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while draining sync task", error);
        } catch (ExecutionException error) {
            throw new IllegalStateException("sync pipeline failed", error.getCause());
        } catch (TimeoutException error) {
            throw new SyncBlockedException("BLOCKED_FINAL_OFFSET_UNCONFIRMED", "timed out draining sync task", error);
        }
    }

    private void fail(Throwable error) {
        if (cancelled.get())
            return;
        if (error instanceof TransientReplicationException transientSource)
            error = new SyncBlockedException("BLOCKED_SOURCE_TRANSIENT", transientSource.getMessage());
        // The phase the failure happened in: every record of it names it (ADR-041 §2).
        String failedIn = phase;
        boolean blocked = error instanceof SyncBlockedException;
        stoppedByFailure.set(true);
        if (fullProgress != null)
            fullProgress.failed();
        lastFailure = FailureDetail.lastError(failedIn, error);
        log.error("Sync task {} channel {} {} in {}: received offset {}, applied offset {}; {}",
                originalTask.id(), CHANNEL, blocked ? "blocked" : "failed", failedIn, receivedOffset.get(),
                appliedOffset.get(), lastFailure, error);
        if (error instanceof TargetCommandSession.FencingException
                || error instanceof LeaseGuard.LeaseLostException) {
            phase = "LEASE_LOST";
            leaseGuard.revoke();
            try {
                sync.updateRuntimeObservation(new WorkerRuntimeObservation(originalTask.id(),
                        targetFence == null ? "" : targetFence.workerId(), "LEASE_LOST",
                        targetFence == null ? null : targetFence.generation(),
                        targetFence == null ? null : targetFence.publishedAt(), null, safe(error)));
                sync.appendTaskEvent(originalTask.id(), "sync:runner",
                        "OLD_WORKER_REJECTED generation=" + generation + " reason=" + safe(error));
            } finally {
                closeSourceAndReleaseSlot();
            }
            return;
        }
        if (blocked) {
            SyncBlockedException reason = (SyncBlockedException) error;
            SyncCommandObservations.blocked();
            phase = "BLOCKED";
            try {
                sync.updateRuntimeObservation(new WorkerRuntimeObservation(originalTask.id(), targetFence.workerId(),
                        "BLOCKED", targetFence.generation(), targetFence.publishedAt(), reason.reason(), safe(error)));
                sync.appendTaskEvent(originalTask.id(), "sync:" + targetFence.workerId(),
                        ("BLOCKED_REQUIRES_FULL_RESYNC".equals(reason.reason()) ? "FULL_RESYNC_REQUIRED" : "BLOCKED")
                                + " generation=" + generation + " reason=" + reason.reason());
                reporter.transition(originalTask.id(), SyncContractStatus.BLOCKED, null, reason.reason(),
                        lastFailure, FailureDetail.event("sync runner blocked (" + failedIn + "): ", error));
            } finally {
                // BLOCKED keeps its keys for resume/restart-full; release the slot only once the
                // source and any in-flight applies have actually closed (ADR-050).
                closeSourceAndReleaseSlot();
            }
            return;
        }
        phase = "FAILED";
        try {
            reporter.transition(originalTask.id(), SyncContractStatus.FAILED, null, null, lastFailure,
                    FailureDetail.event("sync runner failed (" + failedIn + "): ", error));
        } finally {
            try {
                closeSource();
                // The source is closed so no new batch starts; give an apply still in flight a moment to
                // land its checkpoint before the purge, so it cannot write one behind the purge.
                awaitIdleApplies(Duration.ofSeconds(5));
                reporter.purgeTargetIfTerminal(originalTask.id());
            } finally {
                channelsClosed = true;
            }
        }
    }

    private void closeSourceAndReleaseSlot() {
        try {
            closeSource();
            awaitIdleApplies(Duration.ofSeconds(5));
        } finally {
            channelsClosed = true;
        }
    }

    String lastFailure() {
        return lastFailure;
    }

    String diagnostics() {
        return "received=" + receivedOffset.get() + ", applied=" + appliedOffset.get() + ", readerStarted="
                + readerStarted + ", readerDone=" + (reader != null && reader.isDone());
    }

    private void closeSource() {
        SourceReplicationSession current = source;
        source = null;
        closeQuietly(current);
    }

    /**
     * Publishes the fence once per runtime (ADR-040 §2); a lost reply costs one more attempt on a
     * rebuilt session, and a refusal that clears by itself is waited out
     * ({@link FencePublicationRetry}). A publication that cannot succeed ends the runner through
     * {@link #fail} before it is thrown, so the task itself carries the outcome — BLOCKED with its
     * reason, FAILED for a refusal nobody can wait out, or LEASE_LOST for a fence that already
     * belongs to a newer generation. Throwing it raw left a
     * takeover's task at its running status with the runtime released, and the recovery scan
     * claimed it again every cycle to meet the same refusal.
     */
    private void publishTargetFence(String recoveryAction) {
        try {
            leaseGuard.assertValid();
            phase = "FENCE_PUBLISHING";
            TargetCommandSession.FencePublication publication = new FencePublicationRetry(
                    () -> target.publishFence(targetFence, leaseGuard), this::reopenTarget, leaseGuard,
                    this::targetEvent).publish();
            checkpointAtFence = publication.checkpoint();
            String action = spoolFallback ? "RECOVERING_PSYNC" : recoveryAction;
            sync.updateRuntimeObservation(new WorkerRuntimeObservation(originalTask.id(), targetFence.workerId(),
                    "FENCE_PUBLISHED", targetFence.generation(), targetFence.publishedAt(), action, null));
            sync.appendTaskEvent(originalTask.id(), "sync:" + targetFence.workerId(),
                    "FENCE_PUBLISHED generation=" + targetFence.generation()
                            + " runtime=" + targetFence.runtimeId() + " recovery=" + action);
            phase = recovery ? "TAKEOVER_CLAIMED" : "PREPARED";
        } catch (IOException error) {
            throw fencePublicationFailed(new SyncBlockedException("BLOCKED_TARGET_UNREACHABLE",
                    "the target cannot be reached to publish the fence", error));
        } catch (RedisErrorException refused) {
            // Permanent class (ADR-040 §6 table): nothing to wait for, the task fails as before.
            throw fencePublicationFailed(refused);
        } catch (SyncBlockedException | TargetCommandSession.FencingException
                | LeaseGuard.LeaseLostException error) {
            throw fencePublicationFailed(error);
        }
    }

    private RuntimeException fencePublicationFailed(RuntimeException error) {
        fail(error);
        return error;
    }

    private void prepareSpool() throws IOException {
        // The spool directory is bound to the full sync epoch (ADR-047): a fresh full sync never
        // reads the previous epoch's segments, and a recovery continues only its own epoch's.
        openSpool(recovery);
    }

    /**
     * Opens the task's spool and the reader's inbox over it. {@code continuing} false is a start that
     * begins the epoch and also the full sync a resume starts over (ADR-052): the directory is wiped
     * under its lock, and whatever is in it belongs to the attempt that is left behind.
     */
    private void openSpool(boolean continuing) throws IOException {
        EncryptedSpool primary = newSpool(dataDirectory, continuing);
        try {
            primary.prepare();
            spool = primary;
        } catch (EncryptedSpool.SpoolLockedException error) {
            primary.close();
            if (!recovery)
                throw error;
            spoolFallback = true;
            Path takeoverDirectory = dataDirectory.resolve("takeover-" + java.util.UUID.randomUUID());
            spool = newSpool(takeoverDirectory, continuing);
            spool.prepare();
        }
        inbox = newInbox();
        // What the process before left of the receive-time index, as far as the spool holds durably
        // (ADR-053): the commands it replays first keep their absolute TTLs. A wiped directory has none.
        inbox.load();
    }

    private EncryptedSpool newSpool(Path directory, boolean continuing) {
        EncryptedSpool spool = new EncryptedSpool(directory, originalTask.id(), null,
                originalTask.fullSyncEpoch(), continuing, spoolKeys.taskKey(originalTask.id()),
                spoolKeys.encryption(), segmentBytes, originalTask.spoolLimitBytes());
        spool.limitCommandReads(replicationLimits.spoolRecordReadLimitBytes(), replicationLimits.maxArguments());
        spool.fsyncPolicy(fsyncIntervalMillis, fsyncBatchBytes);
        return spool;
    }

    private IncrementalInbox newInbox() {
        var journalFailed = meters.counter("sync_receive_time_journal_failed_total", "channel", CHANNEL);
        // The switch may be turned while the task runs, and the watermark is made after the spool is
        // opened: both are read as they stand at every publish (ADR-053).
        IncrementalInbox inbox = new IncrementalInbox(spool, receivedOffset, appliedOffset::get,
                replicationLimits.incrementalBatchMaxBytes(),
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

    private void reportRecovery(String runtimePhase, String event) {
        phase = runtimePhase;
        sync.updateRuntimeObservation(new WorkerRuntimeObservation(originalTask.id(), targetFence.workerId(),
                runtimePhase, targetFence.generation(), targetFence.publishedAt(), runtimePhase, null));
        sync.appendTaskEvent(originalTask.id(), "sync:" + targetFence.workerId(),
                event + " generation=" + targetFence.generation() + " runtime=" + targetFence.runtimeId());
    }

    /** The failure's cause chain, outer message first (ADR-041 §2). */
    private static String safe(Throwable error) {
        return FailureDetail.describe(error);
    }

    private static void closeQuietly(AutoCloseable resource) {
        if (resource == null)
            return;
        try {
            resource.close();
        } catch (Exception ignored) {
            // Best effort during lifecycle cleanup.
        }
    }
}
