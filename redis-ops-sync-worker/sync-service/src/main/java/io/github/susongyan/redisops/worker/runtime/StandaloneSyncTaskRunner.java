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
    private final boolean streamFull;
    private final boolean spoolIncremental;
    private volatile boolean disconnected;
    private volatile boolean detachedPause;
    private volatile SourceMasterMonitor monitor;
    private static final class InputDetached extends RuntimeException {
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
    private final SyncApplyLimits applyLimits;
    private final Duration connectTimeout;
    private final Duration fullApplySocketTimeout;
    private final int fullApplyQueueCapacity;
    private final long fullApplyQueueMaxBytes;
    private final SplitKeySettings splitSettings;
    private final SyncFlowMetrics flowMetrics;
    private final io.micrometer.core.instrument.MeterRegistry meters;
    private final io.micrometer.core.instrument.Counter splitFallback;
    private final LeaseGuard leaseGuard;
    private final long metricIntervalNanos;
    private final ExecutorService workers;
    /**
     * The reader's handover to the applier (ADR-054): every command on disk, the applier reads its batches from the
     * spool.
     */

    private volatile IncrementalInbox inbox;
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final AtomicBoolean stoppedByFailure = new AtomicBoolean();
    private final AtomicBoolean paused = new AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicInteger activeApplies = new java.util.concurrent.atomic.AtomicInteger();
    private final AtomicLong receivedOffset = new AtomicLong(-1);
    private final AtomicLong appliedOffset = new AtomicLong(-1);
    private final Object applyGate = new Object();
    private final ApplyPacer applyPacer;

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
    /** When the spool makes an appended record durable (ADR-048 §2); the factory sets it before prepare(). */
    private long fsyncIntervalMillis = EncryptedSpool.DEFAULT_FSYNC_INTERVAL_MILLIS;
    private long fsyncBatchBytes = EncryptedSpool.DEFAULT_FSYNC_BATCH_BYTES;
    /** Incremental frame, argument and transaction ceilings (ADR-051); set before prepare(). */
    private ReplicationLimits replicationLimits = ReplicationLimits.defaults();
    private volatile SourceReplicationSession source;
    private volatile RedisEndpoint sourceEndpoint;
    private volatile RedisEndpoint targetEndpoint;
    private WorkerRedisConnectionProfile sourceProfile;
    private WorkerRedisConnectionProfile targetProfile;
    private TargetCommandSession target;
    /** The source's replication offset as the reader last read it (ADR-043 §2); it decides an RPO of zero. */
    private volatile SourceOffsetWatermark watermark;
    /** Read from other threads ({@link #spoolBytes()}, {@link #close()}); replaced after disconnect (ADR-086). */
    private volatile EncryptedSpool spool;
    private CommandPlanner planner;
    private SourceExecutionBatcher transactionBatcher;
    private SourceTransactionPlanner transactionPlanner;
    private KeyFilter filter;
    private long lastSummaryNanos;
    private final SpoolPressure spoolPressure = new SpoolPressure();
    private long lastMetricNanos;
    private long lastMetricReceived;
    private long lastMetricApplied;
    private Instant lastMetricAt = Instant.now();
    /** Cleared by {@link #resume()} from the control thread; the applier is the only one to set it. */
    private volatile boolean caughtUp;
    /** A freshly attached queue starts empty, even when the source has a backlog. Applier only. */
    private boolean awaitingResumeWatermark;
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
        this.streamFull = task.streamFull();
        this.spoolIncremental = task.spoolIncremental();
        this.recovery = recovery;
        this.profiles = profiles;
        this.sync = sync;
        this.reporter = reporter;
        this.spoolKeys = spoolKeys;
        this.endpoints = endpoints;
        this.json = json;
        this.dataDirectory = dataDirectory;
        this.applyLimits = new SyncApplyLimits(fullApplyConcurrency, fullApplyPipelineSize,
                incrementalApplyPipelineSize, fullApplyTransactionMaxBytes, segmentBytes,
                connectTimeout.toMillis(), fullApplySocketTimeout.toMillis());
        this.connectTimeout = connectTimeout;
        this.fullApplySocketTimeout = fullApplySocketTimeout;
        this.fullApplyQueueCapacity = fullApplyQueueCapacity;
        this.fullApplyQueueMaxBytes = fullApplyQueueMaxBytes;
        this.leaseGuard = new LeaseGuard(leaseSafetyMargin);
        this.splitSettings = splitSettings;
        this.meters = meters;
        this.flowMetrics = new SyncFlowMetrics(meters);
        this.applyPacer = new ApplyPacer(meters.timer("sync_apply_pacer_wait"));

        this.splitFallback = meters.counter("sync_split_fallback_total", "channel", CHANNEL);
        this.expiryRewritten = meters.counter("sync_absolute_expiry_rewritten_total", "channel", CHANNEL);
        this.expiryUnavailable = meters.counter("sync_absolute_expiry_unavailable_total", "channel", CHANNEL);
        if (metricInterval.isZero() || metricInterval.isNegative())
            throw new IllegalArgumentException("metric interval must be positive");
        this.metricIntervalNanos = metricInterval.toNanos();
        this.limits = task;
        this.targetBatches = new TargetBatchApplier(this::reopenTargetSession, this::targetEvent);
        this.outage = new SpoolTargetRecovery(leaseGuard, applyGate, activeApplies, paused,
                () -> finishing || disconnected || cancelled.get() || stoppedByFailure.get(),
                this::saveMetricThrottled);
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
            monitor = new SourceMasterMonitor(endpoints, sourceProfile, (primary, ignored) -> {
                if (!cancelled.get() && !stoppedByFailure.get() && !detachedPause && leaseGuard.valid()
                        && !primary.equals(sourceEndpoint)) {
                    if (persistedOffset < 0)
                        fail(new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC",
                                "primary changed during full sync"));
                    else
                        disconnect();
                }
            });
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
            logLimits(limits, false);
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
            monitor.start();
        } catch (IOException error) {
            throw new UncheckedIOException("cannot start source replication", error);
        }
    }

    @Override
    public void pause() {
        synchronized (applyGate) {
            paused.set(true);
            phase = "PAUSING";
        }
        // A pause can race the very last RDB cursor write. Decide only once that write has
        // completed. The same gate prevents a pending full commit from starting after this point.
        waitForApplyToStop();
        detachedPause = (live || recovery) && persistedOffset >= 0;
        if (detachedPause) {
            disconnect();
            waitForPipeline(Duration.ofSeconds(30));
        }
        if (outage.unconfirmedWrite() || stoppedByFailure.get() || cancelled.get()
                || (detachedPause && deferredCursor.dirty()))
            throw new SyncBlockedException("BLOCKED_PAUSE_UNCONFIRMED", "could not confirm the final target cursor");
        leaseGuard.assertValid();
        if (detachedPause)
            SyncRunnerStateReporter.recordRpo(() -> sync.updateTaskRpo(originalTask.id(), null));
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
        phase = "RESUMING";
        caughtUp = false;
        if (detachedPause) {
            detachedPause = false;
            paused.set(false);
            pipeline = workers.submit(() -> {
                try {
                    restartInput();
                    applyLive();
                } catch (Exception error) {
                    fail(error);
                }
            });
            return;
        }
        paused.set(false);
        if (pipeline == null || pipeline.isDone())
            pipeline = workers.submit(this::runRecoveryPipeline);
    }

    @Override
    public boolean pausedDuringFull() {
        return !recovery && paused.get() && !live && persistedOffset < 0;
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
        if (detachedPause || disconnected)
            throw new SyncBlockedException("BLOCKED_FINAL_OFFSET_UNCONFIRMED", "cannot finish a disconnected source");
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
        closeQuietly(monitor);
        paused.set(false);
        closeSource();
        workers.shutdownNow();
        phase = "CANCELLED";
    }

    @Override
    public void updateLimits(WorkerSyncTask task) {
        limits = task;
        applyPacer.limitsUpdated(task.rateLimitOps(), task.bandwidthLimitBytesPerSecond());
        logLimits(task, true);
    }

    private void logLimits(WorkerSyncTask current, boolean update) {
        if (targetProfile != null)
            log.info(applyLimits.logLine(update, current, current, targetProfile.mode(), 1,
                    originalTask.spoolLimitBytes(), current.spoolLimitBytes(), !spoolIncremental, replicationLimits,
                    fsyncIntervalMillis, fsyncBatchBytes));
    }

    /**
     * Per-frame and transaction ceilings (ADR-051). To be called before
     * {@link #prepare()}; the defaults are {@link ReplicationLimits#defaults()}.
     */
    public void configureReplicationLimits(ReplicationLimits replicationLimits) {
        this.replicationLimits = Objects.requireNonNull(replicationLimits, "replication limits are required");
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
    public long observe(SyncFlowMetrics.Reading reading) {
        return reading.value(spool, source, receivedOffset.get(), appliedOffset.get());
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
            closeQuietly(monitor);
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
            TargetCheckpoint previous = checkpointAtFence.orElseThrow(() -> new SyncBlockedException(
                    "BLOCKED_REQUIRES_FULL_RESYNC", "full checkpoint missing; manual restart required"));
            if (!previous.epoch().equals(originalTask.fullSyncEpoch()) || previous.generation() > generation)
                throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC", "invalid target checkpoint");
            TargetCheckpoint adopted = applyTarget(List.of(), new TargetCheckpoint(originalTask.fullSyncEpoch(),
                    generation, previous.replicationId(), previous.appliedOffset(), previous.sourceDatabase(),
                    Instant.now()));
            reportRecovery("RECOVERING_PSYNC", "RECOVERY_FROM_PSYNC");
            attachInput(adopted);
            monitor.start();
            applyLive();
        } catch (Exception error) {
            fail(error);
        }
    }

    private ReplicationReply.FullResync requestFullSync(String refusal) throws IOException {
        long started = System.nanoTime();
        source = openSource();
        logFullStage("SOURCE_OPEN", started);
        // startFull() includes authentication, REPLCONF, PSYNC and the wait for the RDB bulk header.
        started = System.nanoTime();
        ReplicationReply reply = source.startFull(originalTask.id(), CHANNEL);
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
        int restoreConcurrency = applyLimits.fullConcurrency(limits);
        fullProgress = new FullSyncProgressTracker(originalTask.id(), originalTask.fullSyncEpoch(), CHANNEL,
                restoreConcurrency, sync);
        fullProgress.startReceiving(full.transfer().length());
        long receiveStarted = System.nanoTime();
        if (streamFull) {
            applyRdb(full.offset(), session.streamRdb(full, fullProgress::received));
            logFullStage("RDB_STREAM_AND_CHECKPOINT", receiveStarted);
            session.continueCommands(full.offset());
            try {
                session.acknowledge(full.offset());
                startInput(session);
            } catch (IOException lostAck) {
                // The target baseline is already durable. Never erase it or re-run the full.
                disconnect();
            }
            applyLive();
            return;
        }
        long rdbBytes = session.spoolRdb(full, spool, fullProgress::received);
        fullProgress.rdbReceived(rdbBytes);
        leaseGuard.assertValid();
        spool.saveFullMetadata(full.replicationId(), full.offset());
        logFullStage("RDB_RECEIVE_AND_SPOOL", receiveStarted);
        leaseGuard.assertValid();
        session.acknowledge(full.offset());
        startInput(session);
        applyRdb(full.offset(), null);
        applyLive();
    }

    private void applyRdb(long baseOffset, RdbTransferInput transfer) throws IOException {
        long applyStarted = System.nanoTime();
        phase = "FULL_SYNCING";
        int restoreConcurrency = applyLimits.fullConcurrency(limits);
        if (fullProgress == null)
            fullProgress = new FullSyncProgressTracker(originalTask.id(), originalTask.fullSyncEpoch(), CHANNEL,
                    restoreConcurrency, sync);
        int restoreQueueCapacity = Math.max(fullApplyQueueCapacity, restoreConcurrency);
        try (var input = transfer == null ? spool.openRdb() : transfer) {
            try (var restores = new FullRestorePool(targetProfile, endpoints, originalTask.targetDb(),
                    originalTask.id(), connectTimeout, fullApplySocketTimeout, restoreConcurrency,
                    restoreQueueCapacity, fullApplyQueueMaxBytes, applyLimits.fullBatch(limits),
                    applyLimits.fullBatchBytes(), targetFence, leaseGuard,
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
                        if (transfer != null)
                            fullProgress.rdbReceived(transfer.finish(parser.position()));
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
        waitForApplyPermission();
        try {
            sourceDatabase = 0;
            TargetCheckpoint checkpoint = applyTarget(List.of(),
                    new TargetCheckpoint(originalTask.fullSyncEpoch(), generation, replicationId,
                            baseOffset, sourceDatabase, Instant.now()));
            appliedOffset.set(checkpoint.appliedOffset());
            persistedOffset = checkpoint.appliedOffset();
            live = true;
        } finally {
            targetApplyFinished();
        }
        notifyAck();
        logFullStage("RDB_APPLY_AND_CHECKPOINT", applyStarted);
        fullProgress.completed();
        if (!streamFull)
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

    private void checkRole() {
        if (!watermark.demoted())
            return;
        if (sourceProfile.mode() != WorkerClusterMode.SENTINEL)
            throw new SyncBlockedException("BLOCKED_SOURCE_TRANSIENT",
                    "directly configured source is no longer primary");
        monitor.refresh();
        disconnect();
    }

    private void readLoop() {
        readerStarted = true;
        try {
            while (!cancelled.get() && !stoppedByFailure.get() && !disconnected) {
                SourceReplicationSession current = source;
                if (current == null)
                    return;
                leaseGuard.assertValid();
                if (finishing && !inbox.insideTransaction())
                    return;
                ReplicationCommand command;
                try {
                    command = current.readCommand();
                } catch (SocketTimeoutException timeout) {
                    if (finishing)
                        return;
                    watermark.read();
                    checkRole();
                    continue;
                } catch (IOException failure) {
                    if (finishing || disconnected || cancelled.get())
                        return;
                    if (persistedOffset < 0)
                        throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC",
                                "source lost before full confirmation", failure);
                    disconnect();
                    return;
                }
                leaseGuard.assertValid();
                long started = System.nanoTime();
                inbox.publish(command);
                flowMetrics.published(command, started);
                current.published(command.endOffset());
                watermark.read();
                checkRole();
                if (!inbox.insideTransaction())
                    while (!cancelled.get() && !stoppedByFailure.get() && !finishing && !disconnected
                            && spool.bytes() >= spoolHighWaterBytes()) {
                        leaseGuard.assertValid();
                        inbox.sealForPressure();
                        Thread.sleep(100);
                    }
                updateChannelThrottled("RUNNING");
            }
        } catch (Exception failure) {
            if (!cancelled.get() && !stoppedByFailure.get() && !disconnected)
                fail(failure);
        }
    }

    /** Only the applier may change the input generation, after all writes from the old one. */
    private void disconnect() {
        synchronized (applyGate) {
            disconnected = true;
        }
        closeSource();
        inbox.wakeApplier();
    }

    private void stopInput() throws Exception {
        closeSource();
        if (reader != null) {
            reader.get(15, TimeUnit.SECONDS);
            reader = null;
        }
        if (outage.unconfirmedWrite())
            throw new SyncBlockedException("BLOCKED_PAUSE_UNCONFIRMED", "target outcome is unknown");
        flushDeferredCursor();
        if (inbox != null)
            inbox.close();
        closeQuietly(spool);
        watermark.retireInput();
        if (transactionBatcher != null)
            transactionBatcher = new SourceExecutionBatcher(replicationLimits.transactionMaxCommands(),
                    replicationLimits.transactionMaxBytes());
    }

    private void restartInput() throws IOException {
        leaseGuard.assertValid();
        TargetCommandSession.ControlState state;
        try {
            reopenTarget(); // readControlState caches the last CAS on a live connection.
            state = target.readControlState(leaseGuard);
        } catch (IOException | RespProtocolException unavailable) {
            throw new SyncBlockedException("BLOCKED_TARGET_UNREACHABLE",
                    "cannot verify the confirmed target checkpoint", unavailable);
        }
        if (state.fence().isEmpty() || !state.fence().get().ownedBy(targetFence))
            throw new TargetCommandSession.FencingException("target fence changed before source reconnect");
        TargetCheckpoint c = state.cursor().orElseThrow(() -> new SyncBlockedException(
                "BLOCKED_REQUIRES_FULL_RESYNC", "missing confirmed target checkpoint"));
        TargetCheckpoint expected = outage.previous();
        if (expected == null || !c.epoch().equals(targetFence.epoch()) || c.generation() != generation
                || !c.replicationId().equals(expected.replicationId())
                || c.sourceDatabase() != expected.sourceDatabase()
                || c.appliedOffset() != persistedOffset)
            throw new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC",
                    "target checkpoint changed during reconnect");
        prepareSpool();
        attachInput(c);
    }

    private void attachInput(TargetCheckpoint cursor) throws IOException {
        replicationId = cursor.replicationId();
        sourceDatabase = cursor.sourceDatabase();
        persistedOffset = cursor.appliedOffset();
        appliedOffset.set(persistedOffset);
        receivedOffset.set(persistedOffset);
        caughtUp = false;
        synchronized (applyGate) {
            if (detachedPause)
                return;
            disconnected = false;
        }
        try {
            SourceReplicationSession next = openSource();
            source = next;
            if (disconnected || cancelled.get() || stoppedByFailure.get()) {
                closeSource();
                return;
            }
            var reply = next.resumeFrom(replicationId, persistedOffset);
            if (reply.replicationId() != null)
                replicationId = reply.replicationId();
            awaitingResumeWatermark = true;
            next.startCommands(persistedOffset, persistedOffset);
            startInput(next);
        } catch (IOException | RespProtocolException failure) {
            if (detachedPause)
                return;
            throw new SyncBlockedException("BLOCKED_SOURCE_TRANSIENT", "incremental source unreachable", failure);
        }
    }

    private void startInput(SourceReplicationSession session) throws IOException {
        session.startAckSender(flowMetrics);
        session.readTimeout(Duration.ofSeconds(1));
        if (spoolIncremental)
            reader = workers.submit(this::readLoop);
    }

    private void applyLive() throws Exception {
        live = true;
        while (!cancelled.get() && !stoppedByFailure.get()) {
            try {
                consumeInput();
                return;
            } catch (SpoolGapException gap) {
                disconnect();
                log.warn("Sync task {} retiring incomplete incremental spool: {}", originalTask.id(), gap.getMessage());
            } catch (InputDetached detached) {
                // Source disconnect and missing spool data both retire the entire input generation.
            }
            if (!detachedPause && !finishing) {
                leaseGuard.assertValid();
                SyncRunnerStateReporter.recordRpo(() -> sync.updateTaskRpo(originalTask.id(), null));
                leaveCaughtUp("incremental source disconnected");
            }
            stopInput();
            if (detachedPause)
                return;
            if (finishing)
                throw new SyncBlockedException("BLOCKED_FINAL_OFFSET_UNCONFIRMED", "source changed during finish");
            restartInput();
        }
    }

    private void checkInput() {
        if (disconnected)
            throw new InputDetached();
    }

    private void consumeInput() throws Exception {
        if (!spoolIncremental)
            readerStarted = true;
        while (!cancelled.get() && !stoppedByFailure.get()) {
            checkInput();
            if (paused.get()) {
                pausedTurn();
                continue;
            }
            List<ReplicationCommand> batch = !spoolIncremental
                    ? StreamingCommands.read(source, incrementalBatchSize(), true,
                            () -> stoppedByFailure.get() || cancelled.get() || paused.get()
                                    || (finishing && !inbox.insideTransaction()),
                            inbox, flowMetrics, leaseGuard, watermark,
                            this::disconnect, () -> {
                            })
                    : inbox.next(incrementalBatchSize(), TimeUnit.MILLISECONDS.toNanos(250), () -> disconnected);
            if (!spoolIncremental)
                checkRole();
            checkInput();
            if (batch.isEmpty()) {
                flushDeferredCursorIfDue();
                // The prune behind the last batch may have been throttled, and a reader waiting on the
                // spool limit for the space of what it sealed has nothing else to wait for.
                if (spoolIncremental)
                    spool.pruneCommandsThrough(persistedOffset);
            } else
                applyBatchWhenAllowed(batch);
            if (finishing && (reader == null || reader.isDone()) && inbox.drained()
                    && (spoolIncremental || !inbox.insideTransaction())) {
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
     * One turn of the applier while the task is paused: the deferred cursor goes out first (ADR-040
     * §3, it must not wait behind the permission gate of a drain) and the sampler keeps sampling
     * (ADR-043), because the source moves on while nothing is applied.
     */
    private void pausedTurn() throws IOException {
        checkInput();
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
                    ApplyPacer.encodedBytes(unit.commands()), observations, gated, true);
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
        var observations = new SyncCommandObservations.Batch();
        var planned = new java.util.ArrayList<CommandPlan.PlannedCommand>();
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
            // Commands expanded from one source offset share a single cursor update.
            if (!planned.isEmpty() && planned.size() + cmdPlanned.size() > maxCommands) {
                paceAndCommit(planned, last.endOffset(), db, operations, sourceBytes, observations, gated, false);
                planned = new java.util.ArrayList<>();
                observations = new SyncCommandObservations.Batch();
                operations = 0;
                sourceBytes = 0;
                last = null;
            }
            planned.addAll(cmdPlanned);
            observations.ordinary(command, plan);
            operations++;
            sourceBytes += ApplyPacer.encodedBytes(command);
            last = command;
            if (planned.size() >= maxCommands) {
                paceAndCommit(planned, last.endOffset(), db, operations, sourceBytes, observations, gated, false);
                planned = new java.util.ArrayList<>();
                observations = new SyncCommandObservations.Batch();
                operations = 0;
                sourceBytes = 0;
                last = null;
            }
        }
        if (last != null)
            paceAndCommit(planned, last.endOffset(), db, operations, sourceBytes, observations, gated, false);
    }

    private void paceAndCommit(List<CommandPlan.PlannedCommand> planned, long endOffset, int nextSourceDatabase,
            long operations, long sourceBytes, SyncCommandObservations.Batch observations, boolean gated,
            boolean transaction)
            throws IOException {
        if (!gated) {
            applyPacer.acquire(operations, sourceBytes, limits.rateLimitOps(),
                    limits.bandwidthLimitBytesPerSecond());
            sourceDatabase = nextSourceDatabase;
            commitPlanned(planned, endOffset, observations, transaction);
            return;
        }
        while (true) {
            while (paused.get() && !cancelled.get() && !stoppedByFailure.get())
                pausedTurn();
            checkInput();
            if (cancelled.get() || stoppedByFailure.get())
                throw new CancellationException("sync runner stopped before target apply");
            leaseGuard.assertValid();
            boolean acquired = applyPacer.acquire(operations, sourceBytes, limits.rateLimitOps(),
                    limits.bandwidthLimitBytesPerSecond(), () -> {
                        checkInput();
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
                commitPlanned(planned, endOffset, observations, transaction);
            } finally {
                targetApplyFinished();
            }
            return;
        }
    }

    private void commitPlanned(List<CommandPlan.PlannedCommand> planned, long endOffset,
            SyncCommandObservations.Batch observations, boolean transaction)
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
                    replicationId, endOffset, sourceDatabase, Instant.now()), transaction);
            persistedOffset = committed.appliedOffset();
            deferredCursor.written(committed.appliedOffset());
        }
        appliedOffset.set(committed.appliedOffset());
        notifyAck();
        observations.confirmed();
        if (shouldLeaveCaughtUp(caughtUp, appliedOffset.get(), receivedOffset.get(), inbox.drained())) {
            caughtUp = false;
            phase = "INCR_SYNCING";
            reporter.transition(originalTask.id(), SyncContractStatus.INCR_SYNCING, null, null, null,
                    "incremental backlog detected");
        }
        updateChannelThrottled("RUNNING");
        saveMetricThrottled();
        if (spoolIncremental)
            spool.pruneCommandsThrough(persistedOffset);
    }

    private void markCaughtUpIfNeeded() {
        if (!stoppedByFailure.get() && !disconnected && !paused.get() && !caughtUp
                && appliedOffset.get() == receivedOffset.get()
                && inbox.drained() && (spoolIncremental || !inbox.insideTransaction())) {
            if (awaitingResumeWatermark && !SourceOffsetWatermark.provesZero(
                    watermark.watermark(), replicationId, appliedOffset.get(), Instant.now()))
                return;
            awaitingResumeWatermark = false;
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

    private long spoolHighWaterBytes() {
        return SyncApplyLimits.highWaterBytes(limits.spoolLimitBytes());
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
        if (live && spoolIncremental)
            spoolPressure.observe(originalTask.id(), CHANNEL, spoolHighWaterBytes(), new SpoolPressure.Sample(
                    System.nanoTime(), now, spool.usage(), currentReceived, currentApplied, persistedOffset,
                    replicationId, reading));
        long outstanding = Math.max(gap,
                SourceOffsetWatermark.outstanding(reading, replicationId, currentApplied));
        boolean provenZero = live
                && SourceOffsetWatermark.provesZero(reading, replicationId, currentApplied, now);
        Long estimatedLag = targetBytesPerSecond > 0 ? outstanding / targetBytesPerSecond : null;
        Long eta = calculateCatchUpEta(outstanding, sourceBytesPerSecond, targetBytesPerSecond);
        var sample = new WorkerSyncMetricSnapshot(originalTask.id(), CHANNEL,
                provenZero ? 0L : null, estimatedLag, gap, outstanding,
                sourceBytesPerSecond, targetBytesPerSecond, eta,
                provenZero ? "OFFSET_WATERMARK" : "OFFSET_THROUGHPUT", provenZero ? "HIGH" : "MEDIUM",
                now);
        // The task's RPO is the latest observation (ADR-043): a transition alone carried it before,
        // which left the zero of the catch-up on the task through backlogs and pauses.
        SyncRunnerStateReporter.recordRpo(() -> {
            sync.saveMetric(sample);
            sync.updateTaskRpo(originalTask.id(), provenZero ? 0L : null);
        });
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

    /**
     * Commands per incremental target batch (ADR-040 §3), live and replay alike. Read on every batch, so a
     * changed task row applies without a restart; a larger batch also means a
     * larger replay window after an uncertain result.
     */
    private int incrementalBatchSize() {
        return applyLimits.incrementalBatch(limits);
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

    /** Incremental ACKs follow the persisted target cursor, never the local log tail (ADR-086). */
    private SourceReplicationSession openSourceSession() throws IOException {
        SourceReplicationSession session = new SourceReplicationSession(sourceProfile, sourceEndpoint,
                connectTimeout);
        session.configureFrameLimits(replicationLimits.maxFrameBytes(), replicationLimits.maxArguments());
        session.acknowledgeUpTo(spool, () -> persistedOffset, leaseGuard);
        return session;
    }

    /** Writes a cursor deferred by skipped batches once it has waited the idle period. */
    private void flushDeferredCursorIfDue() throws IOException {
        if (deferredCursor.due(System.nanoTime()))
            flushDeferredCursor();
    }

    /**
     * The deferred cursor write on the apply thread: one conditional update through the usual
     * recovery loop. Counted as an apply so a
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
            if (spoolIncremental)
                spool.pruneCommandsThrough(persistedOffset);
        } finally {
            targetApplyFinished();
        }
    }

    private TargetCheckpoint applyTarget(List<CommandPlan.PlannedCommand> commands, TargetCheckpoint checkpoint)
            throws IOException {
        return applyTarget(commands, checkpoint, false);
    }

    private TargetCheckpoint applyTarget(List<CommandPlan.PlannedCommand> commands, TargetCheckpoint checkpoint,
            boolean transaction) throws IOException {
        TargetCheckpoint previous = live && spoolIncremental ? outage.previous() : null;
        TargetCheckpoint confirmed = targetBatches.apply(
                new TargetBatchApplier.SessionBatch(() -> target, commands, transaction),
                checkpoint, targetFence, leaseGuard, previous, this::awaitTarget);
        outage.confirmed(confirmed);
        return confirmed;
    }

    private void leaveCaughtUp(String reason) {
        synchronized (applyGate) {
            if (!caughtUp || !"CAUGHT_UP".equals(phase))
                return;
            caughtUp = false;
            phase = "INCR_SYNCING";
        }
        reporter.transition(originalTask.id(), SyncContractStatus.INCR_SYNCING, null, null, null, reason);
    }

    private void awaitTarget(int attempt, boolean pendingWrite) {
        if (attempt == 1) {
            leaveCaughtUp("incremental target disconnected");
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
        if ((spoolIncremental && spool == null) || target == null || generation < 1)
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
                checkInput();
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
        if (cancelled.get() || !stoppedByFailure.compareAndSet(false, true))
            return;
        closeQuietly(monitor);
        if (!recovery && persistedOffset < 0 && ("FULL_SYNCING".equals(phase) || paused.get())
                && !(error instanceof LeaseGuard.LeaseLostException)
                && !(error instanceof TargetCommandSession.FencingException))
            error = new SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC",
                    "full import failed; manual restart required", error);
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
                || error instanceof LeaseGuard.LeaseLostException || generation > 0 && !leaseGuard.valid()) {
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
            String action = recoveryAction;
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
        if (spoolIncremental) {
            spool = newSpool();
            spool.prepare();
        }
        inbox = newInbox();
    }

    private void notifyAck() {
        var session = source;
        if (session != null)
            session.progressChanged();
    }

    private EncryptedSpool newSpool() {
        EncryptedSpool spool = new EncryptedSpool(dataDirectory, originalTask.id(), null,
                originalTask.fullSyncEpoch(), false, spoolKeys.taskKey(originalTask.id()),
                spoolKeys.encryption(), applyLimits.segmentBytes(), originalTask.spoolLimitBytes()).runtimeOnly();
        spool.limitCommandReads(replicationLimits.spoolRecordReadLimitBytes(), replicationLimits.maxArguments());
        spool.metrics(flowMetrics);
        spool.onDurable(this::notifyAck);
        spool.fsyncPolicy(fsyncIntervalMillis, fsyncBatchBytes);
        return spool;
    }

    private IncrementalInbox newInbox() {
        var journalFailed = meters.counter("sync_receive_time_journal_failed_total", "channel", CHANNEL);
        // The switch may be turned while the task runs, and the watermark is made after the spool is
        // opened: both are read as they stand at every publish (ADR-053).
        IncrementalInbox inbox = new IncrementalInbox(spool, receivedOffset, appliedOffset::get,
                () -> absoluteExpiryEnabled, () -> {
                    SourceOffsetWatermark current = watermark;
                    return current == null ? SourceOffsetWatermark.NO_READING : current.clockOffsetMillis();
                },
                count -> journalFailed.increment(count));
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
