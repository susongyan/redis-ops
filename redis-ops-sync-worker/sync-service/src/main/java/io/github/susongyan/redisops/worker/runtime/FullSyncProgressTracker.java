package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.domain.WorkerSyncFullProgress;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;

import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicBoolean;

final class FullSyncProgressTracker {
    private static final long REPORT_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final long taskId;
    private final String epoch;
    private final String channel;
    private final WorkerSyncExecutionPort repository;
    private final Instant startedAt = Instant.now();
    private final AtomicLong receivedBytes = new AtomicLong();
    private final AtomicLong parsedBytes = new AtomicLong();
    private final AtomicLong parsedKeys = new AtomicLong();
    private final AtomicLongArray laneKeys;
    private final AtomicLongArray laneBytes;
    private final AtomicLong appliedViaSplitKeys = new AtomicLong(); // parse-thread split finals, no lane
    private final AtomicLong appliedViaSplitBytes = new AtomicLong();
    private final AtomicLong splitKeys = new AtomicLong();
    private final AtomicLong splitBytes = new AtomicLong();
    private final AtomicLong splitSkippedKeys = new AtomicLong();
    private final AtomicLong splitSkippedBytes = new AtomicLong();
    private final AtomicLong lastAggregateReport = new AtomicLong();
    private final AtomicLongArray lastLaneReport;
    private final AtomicBoolean completed = new AtomicBoolean();
    /**
     * Whether a full sync attempt reported on this tracker at all. A runner that takes a task over
     * owns a fresh tracker per channel, also for a channel whose full sync ended earlier in the
     * epoch: a failure elsewhere in that runner must not turn the completed channel's rows into
     * FAILED (ADR-052).
     */
    private volatile boolean attemptStarted;
    private volatile boolean splitting;
    private volatile Long totalBytes;
    private volatile Long totalKeys;
    private volatile String stage = "RECEIVING_RDB";
    private volatile String status = "RUNNING";

    FullSyncProgressTracker(long taskId, String epoch, String channel, int lanes, WorkerSyncExecutionPort repository) {
        this.taskId = taskId;
        this.epoch = epoch;
        this.channel = channel;
        this.repository = repository;
        this.laneKeys = new AtomicLongArray(lanes);
        this.laneBytes = new AtomicLongArray(lanes);
        this.lastLaneReport = new AtomicLongArray(lanes);
    }

    void startReceiving(long expectedBytes) {
        attemptStarted = true;
        totalBytes = expectedBytes >= 0 ? expectedBytes : null;
        stage = "RECEIVING_RDB";
        reportAggregate(true);
    }

    void received(long bytes) {
        receivedBytes.accumulateAndGet(bytes, Math::max);
        reportAggregate(false);
    }

    void rdbReceived(long bytes) {
        attemptStarted = true;
        receivedBytes.accumulateAndGet(bytes, Math::max);
        if (totalBytes == null)
            totalBytes = bytes;
        if ("RECEIVING_RDB".equals(stage))
            stage = "PARSING_RDB";
        reportAggregate(true);
    }

    void parsed(long bytes, boolean accepted) {
        parsedBytes.accumulateAndGet(bytes, Math::max);
        if (accepted)
            parsedKeys.incrementAndGet();
        if (!splitting)
            stage = "RESTORING";
        reportAggregate(false);
    }

    /**
     * Marks that one key is being rebuilt element-by-element (design doc §9). Split callbacks run
     * inline on the parse thread, so while a split is open the per-event {@link #parsed} reports
     * keep the SPLITTING_KEY stage instead of flipping back to RESTORING.
     */
    void splittingStart() {
        splitting = true;
        stage = "SPLITTING_KEY";
        reportAggregate(true);
    }

    void splittingEnd() {
        splitting = false;
        stage = "RESTORING";
        reportAggregate(false);
    }

    void parsingComplete(long bytes) {
        parsedBytes.accumulateAndGet(bytes, Math::max);
        totalKeys = parsedKeys.get();
        stage = "RESTORING";
        reportAggregate(true);
    }

    void applied(int lane, long keys, long bytes) {
        laneKeys.addAndGet(lane, keys);
        laneBytes.addAndGet(lane, bytes);
        reportLane(lane, false);
        reportAggregate(false);
    }

    /**
     * One oversized key was rebuilt element-by-element and renamed into place (wire payloadBytes).
     * The key IS written to the target, so it also counts toward the channel's applied totals —
     * without it a pure-split channel would forever read "written 0" while data flows.
     */
    void splitKeyDone(long payloadBytes) {
        splitKeys.incrementAndGet();
        splitBytes.addAndGet(payloadBytes);
        appliedViaSplitKeys.incrementAndGet();
        appliedViaSplitBytes.addAndGet(payloadBytes);
        reportAggregate(false);
    }

    /** One oversized key was dropped with a SPLIT_KEY_SKIPPED event (wire payloadBytes). */
    void splitKeySkipped(long payloadBytes) {
        splitSkippedKeys.incrementAndGet();
        splitSkippedBytes.addAndGet(payloadBytes);
        reportAggregate(false);
    }

    void completed() {
        completed.set(true);
        totalKeys = parsedKeys.get();
        stage = "COMPLETED";
        status = "COMPLETED";
        for (int lane = 0; lane < laneKeys.length(); lane++)
            reportLane(lane, true);
        reportAggregate(true);
    }

    void failed() {
        if (completed.get() || !attemptStarted)
            return;
        status = "FAILED";
        for (int lane = 0; lane < laneKeys.length(); lane++)
            reportLane(lane, true);
        reportAggregate(true);
    }

    private void reportAggregate(boolean force) {
        long now = System.nanoTime();
        if (!force && now - lastAggregateReport.get() < REPORT_INTERVAL_NANOS)
            return;
        lastAggregateReport.set(now);
        long appliedKeys = 0;
        long appliedBytes = 0;
        for (int lane = 0; lane < laneKeys.length(); lane++) {
            appliedKeys += laneKeys.get(lane);
            appliedBytes += laneBytes.get(lane);
        }
        persist(row(-1, appliedKeys + appliedViaSplitKeys.get(), appliedBytes + appliedViaSplitBytes.get()));
    }

    private void reportLane(int lane, boolean force) {
        long now = System.nanoTime();
        if (!force && now - lastLaneReport.get(lane) < REPORT_INTERVAL_NANOS)
            return;
        lastLaneReport.set(lane, now);
        persist(row(lane, laneKeys.get(lane), laneBytes.get(lane)));
    }

    private WorkerSyncFullProgress row(int lane, long appliedKeys, long appliedBytes) {
        return new WorkerSyncFullProgress(taskId, epoch, channel, lane, stage, totalBytes,
                receivedBytes.get(), parsedBytes.get(), totalKeys, parsedKeys.get(), appliedKeys,
                appliedBytes, splitKeys.get(), splitBytes.get(), splitSkippedKeys.get(),
                splitSkippedBytes.get(), status, startedAt, Instant.now());
    }

    private void persist(WorkerSyncFullProgress progress) {
        try {
            repository.upsertFullProgress(progress);
        } catch (RuntimeException ignored) {
            // Progress is observational. Lease renewal remains the fail-closed control for MySQL outages.
        }
    }
}
