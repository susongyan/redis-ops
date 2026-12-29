package io.github.susongyan.redisops.platform.application.sync;
import io.github.susongyan.redisops.platform.application.audit.AuditDetails;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.platform.application.relation.ClusterRelationService;
import io.github.susongyan.redisops.platform.common.BusinessException;
import io.github.susongyan.redisops.platform.common.PageResult;
import io.github.susongyan.redisops.platform.domain.asset.*;
import io.github.susongyan.redisops.platform.domain.audit.AuditRepository;
import io.github.susongyan.redisops.platform.domain.job.JobRepository;
import io.github.susongyan.redisops.platform.domain.relation.*;
import io.github.susongyan.redisops.platform.domain.sync.*;
import io.github.susongyan.redisops.sync.contract.SyncCommandPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

@Service
public class SyncService {
    private static final Logger log = LoggerFactory.getLogger(SyncService.class);
    private final SyncRepository sync;
    private final ClusterRelationRepository relations;
    private final ClusterRelationService relationService;
    private final ClusterRepository clusters;
    private final JobRepository jobs;
    private final AuditRepository audits;
    private final ObjectMapper json;
    private final long workerHeartbeatStaleSeconds;
    private final long workerRegistryRetentionSeconds;
    private final WorkerLoadPort workerLoads;
    private final List<String> selectableBufferModes;

    public SyncService(SyncRepository sync, ClusterRelationRepository relations,
            ClusterRelationService relationService, ClusterRepository clusters,
            JobRepository jobs, AuditRepository audits, ObjectMapper json,
            @Value("${sync.worker.heartbeat-stale-seconds:60}") long workerHeartbeatStaleSeconds,
            @Value("${sync.worker.registry-retention-seconds:1800}") long workerRegistryRetentionSeconds,
            WorkerLoadPort workerLoads, @Value("${sync.hybrid-enabled:false}") boolean hybridEnabled) {
        this.sync = sync;
        this.relations = relations;
        this.relationService = relationService;
        this.clusters = clusters;
        this.jobs = jobs;
        this.audits = audits;
        this.json = json;
        this.workerHeartbeatStaleSeconds = workerHeartbeatStaleSeconds;
        this.workerRegistryRetentionSeconds = workerRegistryRetentionSeconds;
        this.workerLoads = workerLoads;
        this.selectableBufferModes = hybridEnabled
                ? List.of(SyncTask.BUFFER_MODE_SPOOL, SyncTask.BUFFER_MODE_MEMORY, SyncTask.BUFFER_MODE_HYBRID)
                : List.of(SyncTask.BUFFER_MODE_SPOOL, SyncTask.BUFFER_MODE_MEMORY);
    }

    public List<String> selectableBufferModes() {
        return selectableBufferModes;
    }

    private void requireSelectableBufferMode(String mode) {
        if (!selectableBufferModes.contains(mode))
            throw invalid("当前未开放 HYBRID，请选择其他同步缓冲模式");
    }

    @Transactional
    public SyncTask create(Long relationId, Long sourceId, Long targetId, SyncPurpose purpose, SyncMode mode,
            Integer sourceDb, Integer targetDb, List<String> includes, List<String> excludes,
            Long rateLimitOps, Long bandwidthLimit, Long spoolLimit, Integer fullApplyConcurrency,
            Integer fullApplyPipelineSize, String operator) {
        return create(relationId, sourceId, targetId, purpose, mode, sourceDb, targetDb, includes, excludes,
                rateLimitOps, bandwidthLimit, spoolLimit, fullApplyConcurrency, fullApplyPipelineSize,
                null, null, null, operator);
    }

    @Transactional
    public SyncTask create(Long relationId, Long sourceId, Long targetId, SyncPurpose purpose, SyncMode mode,
            Integer sourceDb, Integer targetDb, List<String> includes, List<String> excludes,
            Long rateLimitOps, Long bandwidthLimit, Long spoolLimit, Integer fullApplyConcurrency,
            Integer fullApplyPipelineSize, Boolean allowDestructiveCommands, Boolean allowSafeSplit,
            Set<String> additionalBlockedCommands, String operator) {
        return create(relationId, sourceId, targetId, purpose, mode, sourceDb, targetDb, includes, excludes,
                rateLimitOps, bandwidthLimit, spoolLimit, fullApplyConcurrency, fullApplyPipelineSize,
                allowDestructiveCommands, allowSafeSplit, additionalBlockedCommands, null, operator);
    }

    @Transactional
    public SyncTask create(Long relationId, Long sourceId, Long targetId, SyncPurpose purpose, SyncMode mode,
            Integer sourceDb, Integer targetDb, List<String> includes, List<String> excludes,
            Long rateLimitOps, Long bandwidthLimit, Long spoolLimit, Integer fullApplyConcurrency,
            Integer fullApplyPipelineSize, Boolean allowDestructiveCommands, Boolean allowSafeSplit,
            Set<String> additionalBlockedCommands, String policyVersion, String operator) {
        return create(relationId, sourceId, targetId, purpose, mode, sourceDb, targetDb, includes, excludes,
                rateLimitOps, bandwidthLimit, spoolLimit, fullApplyConcurrency, fullApplyPipelineSize, null,
                allowDestructiveCommands, allowSafeSplit, additionalBlockedCommands, policyVersion, operator);
    }

    @Transactional
    public SyncTask create(Long relationId, Long sourceId, Long targetId, SyncPurpose purpose, SyncMode mode,
            Integer sourceDb, Integer targetDb, List<String> includes, List<String> excludes,
            Long rateLimitOps, Long bandwidthLimit, Long spoolLimit, Integer fullApplyConcurrency,
            Integer fullApplyPipelineSize, Integer incrementalApplyPipelineSize, Boolean allowDestructiveCommands,
            Boolean allowSafeSplit, Set<String> additionalBlockedCommands, String policyVersion, String operator) {
        return create(relationId, sourceId, targetId, purpose, mode, sourceDb, targetDb, includes, excludes,
                rateLimitOps, bandwidthLimit, spoolLimit, fullApplyConcurrency, fullApplyPipelineSize,
                incrementalApplyPipelineSize, null, allowDestructiveCommands, allowSafeSplit,
                additionalBlockedCommands, policyVersion, operator);
    }

    /** Buffer mode determines both the full transfer and the current run's incremental queue. */
    @Transactional
    public SyncTask create(Long relationId, Long sourceId, Long targetId, SyncPurpose purpose, SyncMode mode,
            Integer sourceDb, Integer targetDb, List<String> includes, List<String> excludes,
            Long rateLimitOps, Long bandwidthLimit, Long spoolLimit, Integer fullApplyConcurrency,
            Integer fullApplyPipelineSize, Integer incrementalApplyPipelineSize, String bufferMode,
            Boolean allowDestructiveCommands, Boolean allowSafeSplit, Set<String> additionalBlockedCommands,
            String policyVersion, String operator) {
        long source, target;
        SyncPurpose actualPurpose;
        if (relationId != null) {
            var relation = relationService.get(relationId);
            if (relation.status() != RelationStatus.ACTIVE)
                throw invalid("relation must be active");
            source = relation.primaryClusterId();
            target = relation.standbyClusterId();
            actualPurpose = SyncPurpose.DISASTER_RECOVERY;
        } else {
            if (sourceId == null || targetId == null)
                throw invalid("sourceClusterId and targetClusterId are required without relationId");
            source = sourceId;
            target = targetId;
            actualPurpose = purpose == null ? SyncPurpose.ADHOC : purpose;
        }
        guardSingleDirection(relationId, source, target);
        if (mode != null && mode != SyncMode.FULL_AND_INCREMENTAL)
            throw invalid("new tasks only support FULL_AND_INCREMENTAL; INCREMENTAL is reserved for checkpoint resume");
        if (relationId == null)
            relationService.validatePair(source, target);
        else
            relationService.validateDisasterRecoveryPair(source, target);
        RedisCluster sourceCluster = cluster(source), targetCluster = cluster(target);
        int actualSourceDb = validateDb("sourceDb", sourceCluster.mode(), sourceDb);
        int actualTargetDb = validateDb("targetDb", targetCluster.mode(), targetDb);
        List<String> actualIncludes = patterns(includes, true), actualExcludes = patterns(excludes, false);
        long ops = rateOrDefault(rateLimitOps, SyncTask.DEFAULT_RATE_LIMIT_OPS, "rateLimitOps");
        long bandwidth = rateOrDefault(bandwidthLimit, SyncTask.DEFAULT_BANDWIDTH_LIMIT,
                "bandwidthLimitBytesPerSecond");
        long spool = positiveOrDefault(spoolLimit, SyncTask.DEFAULT_SPOOL_LIMIT, "spoolLimitBytes");
        int concurrency = boundedOrDefault(fullApplyConcurrency, SyncTask.DEFAULT_FULL_APPLY_CONCURRENCY,
                1, 64, "fullApplyConcurrency");
        int pipelineSize = boundedOrDefault(fullApplyPipelineSize, SyncTask.DEFAULT_FULL_APPLY_PIPELINE_SIZE,
                1, 10_000, "fullApplyPipelineSize");
        int incrementalPipelineSize = boundedOrDefault(incrementalApplyPipelineSize,
                SyncTask.DEFAULT_INCREMENTAL_APPLY_PIPELINE_SIZE, 1, 10_000, "incrementalApplyPipelineSize");
        String buffer = normalizeBufferMode(bufferMode);
        var commandPolicy = new SyncCommandPolicy(Boolean.TRUE.equals(allowDestructiveCommands),
                allowSafeSplit == null || allowSafeSplit, additionalBlockedCommands,
                policyVersion == null || policyVersion.isBlank()
                        ? SyncCommandPolicy.TRANSACTION_VERSION
                        : policyVersion);
        var task = newTask(relationId, source, target, actualPurpose, actualSourceDb, actualTargetDb,
                toJson(actualIncludes), toJson(actualExcludes), toJson(commandPolicy), ops, bandwidth, spool,
                concurrency, pipelineSize, incrementalPipelineSize, buffer);
        var saved = sync.saveTask(task, operator, "native Java sync task created");
        audits.append(operator, "SYNC_TASK_CREATE", "SYNC_TASK", saved.id().toString(), "SUCCESS",
                AuditDetails.change("创建同步任务：" + saved.taskNo(), Map.of(), AuditDetails.sync(saved), null));
        return saved;
    }

    public SyncTask get(long id) {
        return sync.findTask(id).orElseThrow(() -> BusinessException.notFound("sync task", id));
    }
    public List<SyncTask> list(Long relationId) {
        if (relationId != null)
            relationService.get(relationId);
        return sync.findTasks(relationId);
    }
    public PageResult<SyncTaskEvent> events(long id, int page, int size) {
        get(id);
        if (page < 1)
            throw invalid("page must be at least 1");
        int actualSize = Math.max(1, Math.min(size, 100));
        int offset = Math.multiplyExact(page - 1, actualSize);
        return new PageResult<>(sync.findEvents(id, offset, actualSize), sync.countEvents(id), page, actualSize);
    }

    /** Big-key split skip list (§5.3) for the task detail drawer; skips are rare, cap is generous. */
    public List<SyncTaskEvent> skippedKeys(long id) {
        get(id);
        return sync.findSplitSkips(id, 200);
    }
    public Optional<SyncRuntime> runtime(long id) {
        get(id);
        return sync.findRuntime(id);
    }

    public List<SyncWorkerAssignment> workerAssignments(List<Long> taskIds) {
        if (taskIds == null || taskIds.isEmpty() || taskIds.size() > 100
                || taskIds.stream().anyMatch(id -> id == null || id < 1))
            throw invalid("taskIds must contain between 1 and 100 positive IDs");
        return sync.findWorkerAssignments(taskIds.stream().distinct().toList());
    }

    /** Worker heartbeat registry with computed liveness; exposed for the assignment UI. */
    public List<SyncWorkerInstance> workers() {
        return sync.findWorkers(workerHeartbeatStaleSeconds);
    }

    /** Live leases across all workers, for the worker page's per-instance task list. */
    public List<SyncWorkerRuntimeRow> workerRuntimes() {
        return sync.findWorkerRuntimes();
    }

    /**
     * Pulls the machine snapshot live from the worker's /actuator/workerload. On-demand only —
     * nothing is stored. Offline workers are still worth a try; their JVM may simply have lost
     * DB access while still serving actuator.
     */
    public WorkerLoad workerLoad(String instanceName) {
        String name = normalizeWorker(instanceName);
        var worker = sync.findWorker(name, workerHeartbeatStaleSeconds)
                .orElseThrow(() -> new BusinessException("SYNC_WORKER_NOT_FOUND", "worker 实例不存在：" + name));
        if (worker.workerIp() == null || worker.workerPort() == null)
            throw new BusinessException("WORKER_ADDRESS_UNREPORTED", "该 worker 未上报 ip/端口，无法获取负载");
        try {
            return workerLoads.fetch(worker.workerIp(), worker.workerPort());
        } catch (RuntimeException error) {
            log.warn("worker load fetch failed instance={} ip={} port={}", name, worker.workerIp(),
                    worker.workerPort(), error);
            throw new BusinessException("WORKER_LOAD_UNAVAILABLE", "获取 worker 负载失败：" + error.getMessage());
        }
    }

    /**
     * Drops registry rows whose last heartbeat is older than the retention window. Purely cosmetic
     * garbage collection — a purged instance is already claim-stealable (missing row and stale
     * heartbeat mean the same thing to the worker claim escape hatch) and re-registers itself with
     * the same stable name if it ever comes back.
     */
    public int purgeOfflineWorkers() {
        return sync.purgeOfflineWorkers(workerRegistryRetentionSeconds);
    }

    private static String normalizeWorker(String instanceName) {
        return instanceName == null || instanceName.isBlank() ? null : instanceName.trim();
    }

    private void requireOnlineWorker(String instanceName) {
        requireOnlineWorker(instanceName, false);
    }

    private void requireOnlineWorker(String instanceName, boolean inheritedFromPrecheck) {
        if (instanceName.length() > 128)
            throw new BusinessException("WORKER_UNAVAILABLE", "worker instance name is too long: " + instanceName);
        var worker = sync.findWorker(instanceName, workerHeartbeatStaleSeconds)
                .orElseThrow(() -> new BusinessException("WORKER_UNAVAILABLE", inheritedFromPrecheck
                        ? "precheck assigned worker is not registered: " + instanceName
                                + "; choose another online worker or set clearWorkerAssignment=true"
                        : "worker instance is not registered: " + instanceName));
        if (!worker.online())
            throw new BusinessException("WORKER_UNAVAILABLE", inheritedFromPrecheck
                    ? "precheck assigned worker is offline (heartbeat stale): " + instanceName
                            + "; choose another online worker or set clearWorkerAssignment=true"
                    : "worker instance heartbeat is stale: " + instanceName);
    }

    public void appendEngineEvent(long id, String message, String engine) {
        get(id);
        sync.appendTaskEvent(id, engine, message);
    }
    public List<SyncChannelCheckpoint> channels(long id) {
        get(id);
        return sync.findChannels(id);
    }
    public Optional<SyncPrecheckReport> precheck(long id) {
        get(id);
        return sync.findLatestPrecheck(id);
    }
    public List<SyncMetricSnapshot> metrics(long id, int limit) {
        get(id);
        return sync.findMetrics(id, limit);
    }
    public List<SyncFullProgress> fullProgress(long id) {
        get(id);
        return sync.findFullProgress(id);
    }

    @Transactional
    public SyncTask requestPrecheck(long id, long version, String workerInstance, String operator,
            String requestKey) {
        return requestPrecheck(id, version, workerInstance, null, operator, requestKey);
    }

    @Transactional
    public SyncTask requestPrecheck(long id, long version, String workerInstance, String resetMode, String operator,
            String requestKey) {
        var old = get(id);
        if (!(old.status() == SyncTaskStatus.CREATED || old.status() == SyncTaskStatus.FAILED ||
                old.status() == SyncTaskStatus.BLOCKED || old.status() == SyncTaskStatus.READY))
            throw invalid("precheck is not allowed from " + old.status());
        // The worker reads the policy from the CHECKING row. A new round must never inherit
        // permission to flush from a previous attempt. START still requires explicit consent.
        String mode = normalizeResetMode(resetMode);
        String worker = normalizeWorker(workerInstance);
        if (worker != null)
            requireOnlineWorker(worker);
        var updated = replace(old, SyncTaskStatus.CHECKING, SyncAction.PRECHECK.name(), false, null, null, null, null)
                .withResetMode(mode).withAssignedWorker(worker);
        update(updated, version, operator, worker == null
                ? "precheck requested; worker assignment cleared"
                : "precheck requested; assigned to worker " + worker);
        enqueue(SyncAction.PRECHECK, id, requestKey, Map.of("taskId", id));
        audit(operator, "SYNC_PRECHECK_REQUEST", "SYNC_TASK", id);
        return get(id);
    }

    @Transactional
    public SyncTask requestStart(long id, long version, boolean writeFenced, String writeFenceNote,
            String resetMode, boolean allowTargetFlush, String workerInstance, String operator, String requestKey) {
        return requestStart(id, version, writeFenced, writeFenceNote, resetMode, allowTargetFlush, workerInstance,
                false, operator, requestKey);
    }

    @Transactional
    public SyncTask requestStart(long id, long version, boolean writeFenced, String writeFenceNote,
            String resetMode, boolean allowTargetFlush, String workerInstance, boolean clearWorkerAssignment,
            String operator, String requestKey) {
        return requestStart(id, version, writeFenced, writeFenceNote, resetMode, allowTargetFlush,
                workerInstance, clearWorkerAssignment, null, operator, requestKey);
    }

    @Transactional
    public SyncTask requestStart(long id, long version, boolean writeFenced, String writeFenceNote,
            String resetMode, boolean allowTargetFlush, String workerInstance, boolean clearWorkerAssignment,
            String confirmTaskNo, String operator, String requestKey) {
        var old = get(id);
        if (old.status() != SyncTaskStatus.READY)
            throw invalid("task must be READY");
        var report = sync.findLatestPrecheck(id).orElseThrow(() -> invalid("a successful precheck is required"));
        if (!report.validAt(Instant.now()))
            throw invalid("precheck report is missing, failed or older than 10 minutes");
        if (!writeFenced)
            throw invalid("请确认目标写入已隔离");
        if ((old.fullSyncEpoch() != null || confirmTaskNo != null) && !old.taskNo().equals(confirmTaskNo))
            throw invalid("请准确输入任务号，确认启动新的全量轮次");
        if (old.fullSyncEpoch() != null && (resetMode == null || resetMode.isBlank()))
            throw invalid("启动新轮次需要明确选择目标数据处理方式");
        String mode = normalizeResetMode(resetMode);
        if (!mode.equals(old.resetMode()))
            throw invalid("启动时的目标数据处理方式与预检不一致，请按本轮策略重新预检");
        boolean flush = SyncTask.RESET_MODE_FLUSH.equals(mode);
        if (flush && !allowTargetFlush)
            throw invalid("FLUSH reset mode requires allowTargetFlush=true");
        // 契约 3: workerInstance=null keeps the assignment chosen at precheck time; clearing requires
        // explicit clearWorkerAssignment=true. Whenever an assignment remains effective (explicit or
        // inherited), verify that worker is currently online so start fails fast instead of waiting 60s.
        String worker = normalizeWorker(workerInstance);
        if (clearWorkerAssignment && worker != null)
            throw invalid("cannot specify both workerInstance and clearWorkerAssignment");
        String previousAssigned = normalizeWorker(old.assignedWorker());
        String assigned = clearWorkerAssignment ? null : (worker != null ? worker : previousAssigned);
        if (assigned != null)
            requireOnlineWorker(assigned, !clearWorkerAssignment && worker == null);
        // A new round must retain the direction check previously enforced by RESTART_FULL.
        if (old.fullSyncEpoch() != null)
            guardSingleDirection(old.relationId(), old.sourceClusterId(), old.targetClusterId());
        guardTargetFlush(old, flush);
        String epoch = UUID.randomUUID().toString();
        var updated = replace(old, SyncTaskStatus.STARTING, SyncAction.START.name(), writeFenced, writeFenceNote,
                null, epoch, null).withAssignedWorker(assigned);
        String baseMessage = flush
                ? "full sync start confirmed; target reset authorized"
                : "full sync start confirmed; target data preserved";
        String eventMessage;
        if (clearWorkerAssignment && previousAssigned != null) {
            eventMessage = baseMessage + "; cleared previous assigned worker " + previousAssigned
                    + " (precheck ran on " + previousAssigned + ")";
        } else if (previousAssigned != null && assigned != null && !previousAssigned.equals(assigned)) {
            eventMessage = baseMessage + "; reassigned worker from " + previousAssigned + " to " + assigned
                    + " (precheck ran on " + previousAssigned + ")";
        } else {
            eventMessage = baseMessage;
        }
        update(updated, version, operator, eventMessage);
        enqueue(SyncAction.START, id, requestKey,
                Map.of("taskId", id, "resetMode", mode, "allowTargetFlush", flush, "fullSyncEpoch", epoch));
        audit(operator, "SYNC_START_REQUEST", "SYNC_TASK", id);
        return get(id);
    }

    @Transactional
    public SyncTask requestPause(long id, long version, String operator, String requestKey) {
        var old = get(id);
        if (!(old.status() == SyncTaskStatus.FULL_SYNCING || old.status() == SyncTaskStatus.INCR_SYNCING ||
                old.status() == SyncTaskStatus.CAUGHT_UP))
            throw invalid("task is not running");
        update(replace(old, SyncTaskStatus.PAUSING, SyncAction.PAUSE.name(), old.writeFenced(),
                old.writeFenceNote(), null, null, null), version, operator, "pause requested");
        enqueue(SyncAction.PAUSE, id, requestKey, Map.of("taskId", id));
        return get(id);
    }

    @Transactional
    public SyncTask requestResume(long id, long version, String operator, String requestKey) {
        var old = get(id);
        if (!(old.status() == SyncTaskStatus.PAUSED || old.status() == SyncTaskStatus.BLOCKED))
            throw invalid("task must be PAUSED or BLOCKED");
        if (old.fullSyncEpoch() == null || old.fullSyncEpoch().isBlank()
                || "BLOCKED_REQUIRES_FULL_RESYNC".equals(old.blockedReason())
                || "BLOCKED_CLUSTER_TOPOLOGY_CHANGED".equals(old.blockedReason()))
            throw invalid("无法恢复本轮同步，请核对目标数据，重新预检并确认启动新一轮全量同步");
        guardSingleDirection(old.relationId(), old.sourceClusterId(), old.targetClusterId());
        guardTargetFlush(old, false);
        update(replace(old, SyncTaskStatus.RESUMING, SyncAction.RESUME.name(), old.writeFenced(),
                old.writeFenceNote(), null, null, null), version, operator, "resume requested");
        enqueue(SyncAction.RESUME, id, requestKey, Map.of("taskId", id));
        return get(id);
    }

    @Transactional
    public SyncTask requestRestartFull(long id, long version, String resetMode, boolean allowTargetFlush,
            Boolean writeFenced, String writeFenceNote, String operator, String requestKey) {
        // ADR-085: retain a clear rejection for old clients. START is the only full authorization.
        throw invalid("请先重新预检，再核对目标数据并确认启动新一轮全量同步");
    }

    @Transactional
    public SyncTask requestFinish(long id, long version, boolean sourceWriteFenced, String note,
            String operator, String requestKey) {
        var old = get(id);
        if (!(old.status() == SyncTaskStatus.CAUGHT_UP || old.status() == SyncTaskStatus.INCR_SYNCING))
            throw invalid("task must be caught up or incrementally syncing");
        boolean noted = note != null && !note.isBlank();
        update(replace(old, SyncTaskStatus.STOPPING, SyncAction.FINISH.name(), old.writeFenced(),
                old.writeFenceNote(), null, null, null), version, operator,
                noted ? "received data drain requested: " + note : "received data drain requested");
        enqueue(SyncAction.FINISH, id, requestKey, noted
                ? Map.of("taskId", id, "sourceWriteFenced", sourceWriteFenced, "note", note)
                : Map.of("taskId", id, "sourceWriteFenced", sourceWriteFenced));
        return get(id);
    }

    @Transactional
    public SyncTask requestCancel(long id, long version, String operator, String requestKey) {
        var old = get(id);
        if (old.status().terminal())
            throw invalid("task is already terminal");
        update(replace(old, SyncTaskStatus.CANCELLED, SyncAction.CANCEL.name(), old.writeFenced(),
                old.writeFenceNote(), null, null, "cancelled by operator"), version, operator, "cancel requested");
        enqueue(SyncAction.CANCEL, id, requestKey, Map.of("taskId", id));
        return get(id);
    }

    /**
     * Asks every worker to delete its local spool directory for this task. No async job is involved:
     * the marker column is picked up by each worker's retention sweep, so all copies are reclaimed
     * regardless of which instance happened to run the task. Idempotent by design (the marker write
     * is a plain UPDATE and becomes inert once no directory is left anywhere).
     */
    @Transactional
    public SyncTask requestSpoolCleanup(long id, String operator) {
        var old = get(id);
        if (!(old.status() == SyncTaskStatus.FINISHED || old.status() == SyncTaskStatus.CANCELLED
                || old.status() == SyncTaskStatus.FAILED))
            throw invalid("task must be FINISHED, CANCELLED or FAILED to clean up spool");
        sync.requestSpoolCleanup(id, operator);
        audit(operator, "SYNC_SPOOL_CLEANUP_REQUEST", "SYNC_TASK", id);
        return get(id);
    }

    /** Omission keeps the previous mode. A completed precheck or prior run locks it. */
    @Transactional
    public SyncTask updateLimits(long id, long version, long rateLimit, long bandwidth, long spoolLimit,
            Integer fullApplyConcurrency, Integer fullApplyPipelineSize, Integer incrementalApplyPipelineSize,
            String bufferMode, String operator, String requestKey) {
        var old = get(id);
        long ops = rateOrDefault(rateLimit, 0, "rateLimitOps");
        long bytes = rateOrDefault(bandwidth, 0, "bandwidthLimitBytesPerSecond");
        long spool = positiveOrDefault(spoolLimit, 0, "spoolLimitBytes");
        int concurrency = boundedOrDefault(fullApplyConcurrency, old.fullApplyConcurrency(),
                1, 64, "fullApplyConcurrency");
        int pipelineSize = boundedOrDefault(fullApplyPipelineSize, old.fullApplyPipelineSize(),
                1, 10_000, "fullApplyPipelineSize");
        // The incremental batch size is read from the task row on every batch, so it may change at any
        // time; only the full-apply tuning is frozen once synchronization has started.
        int incrementalPipelineSize = boundedOrDefault(incrementalApplyPipelineSize,
                old.incrementalApplyPipelineSize(), 1, 10_000, "incrementalApplyPipelineSize");
        if ((concurrency != old.fullApplyConcurrency() || pipelineSize != old.fullApplyPipelineSize())
                && running(old.status()))
            throw invalid("full apply tuning cannot be changed after synchronization has started");
        String buffer = old.bufferMode();
        String requestedBuffer = bufferMode == null || bufferMode.isBlank() ? null : normalizeBufferMode(bufferMode);
        if (requestedBuffer != null && !requestedBuffer.equals(buffer)) {
            if (old.fullSyncEpoch() != null)
                throw invalid("buffer mode cannot be changed after synchronization has started; create a new task");
            if (old.status() == SyncTaskStatus.CHECKING)
                throw invalid("buffer mode cannot be changed while the precheck runs");
            if (old.status() == SyncTaskStatus.READY)
                throw invalid("buffer mode cannot be changed after the precheck, which was made for "
                        + buffer + "; start the task as it is or cancel it");
            requireSelectableBufferMode(requestedBuffer);
            buffer = requestedBuffer;
        }
        // Keep the pending control action intact when a limit update races a transition.
        String desired = switch (old.status()) {
            case CHECKING, STARTING, PAUSING, RESUMING, STOPPING -> old.desiredAction();
            default -> SyncAction.RATE_LIMIT.name();
        };
        var changed = new SyncTask(old.id(), old.taskNo(), old.relationId(), old.sourceClusterId(),
                old.targetClusterId(),
                old.purpose(), old.syncMode(), old.status(), old.toolType(), old.sourceDb(), old.targetDb(),
                old.includePatternsJson(), old.excludePatternsJson(), old.commandPolicyJson(), old.resetMode(),
                ops, bytes, spool,
                concurrency, pipelineSize, incrementalPipelineSize, buffer,
                desired,
                old.writeFenced(), old.writeFenceNote(), old.blockedReason(), old.assignedWorker(),
                old.fullSyncEpoch(), old.lastRpoSeconds(),
                old.lastError(), old.version(), old.createdAt(), Instant.now(), old.finishedAt());
        update(changed, version, operator, "sync limits updated");
        if (runnerActive(old.status()))
            enqueue(SyncAction.RATE_LIMIT, id, requestKey, Map.of("taskId", id, "rateLimitOps", ops,
                    "bandwidthLimitBytesPerSecond", bytes, "spoolLimitBytes", spool,
                    "fullApplyConcurrency", concurrency, "fullApplyPipelineSize", pipelineSize,
                    "incrementalApplyPipelineSize", incrementalPipelineSize));
        return get(id);
    }

    @Transactional
    public SyncTask engineTransition(long id, long version, SyncTaskStatus target, Long rpo, String blockedReason,
            String error, String message, String engine) {
        var old = get(id);
        if (!old.status().canTransitionTo(target))
            throw invalid("illegal engine transition: " + old.status() + " -> " + target);
        if (target == SyncTaskStatus.CAUGHT_UP && rpo == null)
            throw invalid("RPO is required when caught up");
        var changed = replace(old, target, null, old.writeFenced(), old.writeFenceNote(), blockedReason, null, error);
        if (rpo != null)
            changed = new SyncTask(changed.id(), changed.taskNo(), changed.relationId(), changed.sourceClusterId(),
                    changed.targetClusterId(), changed.purpose(), changed.syncMode(), changed.status(),
                    changed.toolType(),
                    changed.sourceDb(), changed.targetDb(), changed.includePatternsJson(),
                    changed.excludePatternsJson(), changed.commandPolicyJson(), changed.resetMode(),
                    changed.rateLimitOps(), changed.bandwidthLimitBytesPerSecond(), changed.spoolLimitBytes(),
                    changed.fullApplyConcurrency(), changed.fullApplyPipelineSize(),
                    changed.incrementalApplyPipelineSize(), changed.bufferMode(),
                    changed.desiredAction(), changed.writeFenced(), changed.writeFenceNote(),
                    changed.blockedReason(), changed.assignedWorker(), changed.fullSyncEpoch(), rpo,
                    changed.lastError(), changed.version(), changed.createdAt(), changed.updatedAt(),
                    changed.finishedAt());
        update(changed, version, engine, message);
        if (target == SyncTaskStatus.FINISHED)
            completeDrain(id);
        return get(id);
    }

    /**
     * @deprecated V3 主备互换模型已被 V46 灾备切换取代:角色永不互换,active_side 指针翻转,
     *             见 {@link io.github.susongyan.redisops.platform.application.relation.RelationFailoverService}。
     *             保留至前端迁移到新 API 后移除。
     */
    @Deprecated
    @Transactional
    public Switchover startSwitchover(long relationId, String operator) {
        var relation = relationService.get(relationId);
        if (relation.status() != RelationStatus.ACTIVE)
            throw invalid("relation must be active");
        if (sync.countActiveSwitchovers(relationId) > 0)
            throw inUse("relation already has an active switchover");
        var task = sync.findLatestTask(relationId).orElseThrow(() -> invalid("relation has no sync task"));
        if (task.status() != SyncTaskStatus.CAUGHT_UP)
            throw invalid("latest sync task must be CAUGHT_UP");
        verifyStableRpo(task, relation.desiredRpoSeconds());
        var switching = new ClusterRelation(relation.id(), relation.name(), relation.relationType(),
                relation.primaryClusterId(), relation.standbyClusterId(), RelationStatus.SWITCHING,
                relation.desiredRpoSeconds(), relation.description(), relation.version(), relation.createdAt(),
                Instant.now(), relation.activeSide(), relation.serviceDomain());
        if (!relations.update(switching, relation.version()))
            concurrent();
        var result = sync.saveSwitchover(new Switchover(null, relationId, relation.primaryClusterId(),
                relation.standbyClusterId(), task.id(), null, SwitchoverStatus.WAITING_SOURCE_FENCE,
                operator, false, null, null, 0, Instant.now(), Instant.now(), null));
        audit(operator, "SWITCHOVER_START", "SWITCHOVER", result.id());
        return result;
    }

    /** @deprecated V3 互换流程,随 {@link #startSwitchover} 一并移除。 */
    @Deprecated
    @Transactional
    public Switchover confirmSourceFence(long id, long version, String note, String operator, String requestKey) {
        var sw = getSwitchover(id);
        if (sw.status() != SwitchoverStatus.WAITING_SOURCE_FENCE)
            throw invalid("switchover is not waiting for source fence");
        if (note == null || note.isBlank())
            throw invalid("source fence note is required");
        var task = get(sw.stoppedTaskId());
        requestFinish(task.id(), task.version(), true, note, operator, requestKey);
        var draining = new Switchover(sw.id(), sw.relationId(), sw.oldPrimaryClusterId(), sw.oldStandbyClusterId(),
                sw.stoppedTaskId(), sw.reverseTaskId(), SwitchoverStatus.DRAINING, sw.operator(),
                true, note, null, version, sw.createdAt(), Instant.now(), null);
        if (!sync.updateSwitchover(draining, version))
            concurrent();
        audit(operator, "SWITCHOVER_SOURCE_FENCE", "SWITCHOVER", id);
        return getSwitchover(id);
    }

    public Switchover getSwitchover(long id) {
        return sync.findSwitchover(id).orElseThrow(() -> BusinessException.notFound("switchover", id));
    }
    public List<Switchover> switchovers(long relationId) {
        relationService.get(relationId);
        return sync.findSwitchovers(relationId);
    }

    /** @deprecated V3 互换流程,随 {@link #startSwitchover} 一并移除。 */
    @Deprecated
    @Transactional
    public Switchover confirm(long id, long version, String operator) {
        var sw = getSwitchover(id);
        waitingExternal(sw);
        var relation = relationService.get(sw.relationId());
        if (relation.status() != RelationStatus.SWITCHING || relation.primaryClusterId() != sw.oldPrimaryClusterId() ||
                relation.standbyClusterId() != sw.oldStandbyClusterId())
            throw invalid("relation direction changed unexpectedly");
        var swapped = new ClusterRelation(relation.id(), relation.name(), relation.relationType(),
                relation.standbyClusterId(), relation.primaryClusterId(), RelationStatus.ACTIVE,
                relation.desiredRpoSeconds(), relation.description(), relation.version(), relation.createdAt(),
                Instant.now(), relation.activeSide(), relation.serviceDomain());
        if (!relations.update(swapped, relation.version()))
            concurrent();
        var oldTask = get(sw.stoppedTaskId());
        var reverse = sync.saveTask(newTask(relation.id(), relation.standbyClusterId(), relation.primaryClusterId(),
                SyncPurpose.DISASTER_RECOVERY, oldTask.targetDb(), oldTask.sourceDb(), oldTask.includePatternsJson(),
                oldTask.excludePatternsJson(), oldTask.commandPolicyJson(), oldTask.rateLimitOps(),
                oldTask.bandwidthLimitBytesPerSecond(),
                oldTask.spoolLimitBytes(), oldTask.fullApplyConcurrency(), oldTask.fullApplyPipelineSize(),
                oldTask.incrementalApplyPipelineSize(), oldTask.bufferMode()), operator,
                "reverse full-sync task created; requires precheck and target flush confirmation");
        var done = new Switchover(sw.id(), sw.relationId(), sw.oldPrimaryClusterId(), sw.oldStandbyClusterId(),
                sw.stoppedTaskId(), reverse.id(), SwitchoverStatus.CONFIRMED, sw.operator(),
                sw.sourceWriteFenced(), sw.sourceFenceNote(), null, version, sw.createdAt(), Instant.now(),
                Instant.now());
        if (!sync.updateSwitchover(done, version))
            concurrent();
        audit(operator, "SWITCHOVER_CONFIRM", "SWITCHOVER", id);
        return getSwitchover(id);
    }

    /** @deprecated V3 互换流程,随 {@link #startSwitchover} 一并移除。 */
    @Deprecated
    @Transactional
    public Switchover cancel(long id, long version, String operator) {
        var sw = getSwitchover(id);
        if (!(sw.status() == SwitchoverStatus.WAITING_SOURCE_FENCE || sw.status() == SwitchoverStatus.DRAINING ||
                sw.status() == SwitchoverStatus.WAITING_EXTERNAL_SWITCH))
            throw invalid("switchover cannot be cancelled from " + sw.status());
        var relation = relationService.get(sw.relationId());
        var restored = new ClusterRelation(relation.id(), relation.name(), relation.relationType(),
                sw.oldPrimaryClusterId(), sw.oldStandbyClusterId(), RelationStatus.ACTIVE,
                relation.desiredRpoSeconds(), relation.description(), relation.version(), relation.createdAt(),
                Instant.now(), relation.activeSide(), relation.serviceDomain());
        if (!relations.update(restored, relation.version()))
            concurrent();
        var cancelled = new Switchover(sw.id(), sw.relationId(), sw.oldPrimaryClusterId(), sw.oldStandbyClusterId(),
                sw.stoppedTaskId(), null, SwitchoverStatus.CANCELLED, sw.operator(), sw.sourceWriteFenced(),
                sw.sourceFenceNote(), null, version, sw.createdAt(), Instant.now(), null);
        if (!sync.updateSwitchover(cancelled, version))
            concurrent();
        audit(operator, "SWITCHOVER_CANCEL", "SWITCHOVER", id);
        return getSwitchover(id);
    }

    private void completeDrain(long taskId) {
        sync.findActiveSwitchoverByTask(taskId).filter(x -> x.status() == SwitchoverStatus.DRAINING).ifPresent(sw -> {
            var waiting = new Switchover(sw.id(), sw.relationId(), sw.oldPrimaryClusterId(), sw.oldStandbyClusterId(),
                    sw.stoppedTaskId(), sw.reverseTaskId(), SwitchoverStatus.WAITING_EXTERNAL_SWITCH,
                    sw.operator(), sw.sourceWriteFenced(), sw.sourceFenceNote(), null, sw.version(),
                    sw.createdAt(), Instant.now(), null);
            if (!sync.updateSwitchover(waiting, sw.version()))
                concurrent();
        });
    }

    private void verifyStableRpo(SyncTask task, long desiredRpo) {
        List<SyncMetricSnapshot> recent = sync.findMetrics(task.id(), 100);
        Map<String, List<SyncMetricSnapshot>> byChannel = recent.stream()
                .filter(x -> x.channelId() != null).collect(Collectors.groupingBy(SyncMetricSnapshot::channelId));
        if (byChannel.isEmpty() || byChannel.values().stream().anyMatch(x -> x.size() < 3))
            throw invalid("every sync channel needs three recent RPO samples");
        Instant freshAfter = Instant.now().minusSeconds(5);
        boolean invalid = byChannel.values().stream().anyMatch(samples -> {
            List<SyncMetricSnapshot> latest = samples.stream()
                    .sorted(Comparator.comparing(SyncMetricSnapshot::collectedAt).reversed())
                    .limit(3).toList();
            if (latest.stream().anyMatch(x -> x.collectedAt().isBefore(freshAfter)
                    || x.timestampLagSeconds() == null
                    || x.timestampLagSeconds() < -2
                    || x.timestampLagSeconds() > desiredRpo))
                return true;
            for (int i = 1; i < latest.size(); i++)
                if (Duration.between(latest.get(i).collectedAt(), latest.get(i - 1).collectedAt()).toMillis() > 2500)
                    return true;
            return false;
        });
        if (invalid)
            throw invalid("RPO is stale or exceeds relation target");
    }

    private SyncTask newTask(Long relationId, long source, long target, SyncPurpose purpose, int sourceDb, int targetDb,
            String includes, String excludes, String commandPolicy, long ops, long bandwidth, long spool,
            int fullApplyConcurrency, int fullApplyPipelineSize, int incrementalApplyPipelineSize,
            String bufferMode) {
        requireSelectableBufferMode(bufferMode);
        var now = Instant.now();
        return new SyncTask(null,
                "SYNC-" + UUID.randomUUID().toString().replace("-", "").substring(0, 20).toUpperCase(),
                relationId, source, target, purpose, SyncMode.FULL_AND_INCREMENTAL, SyncTaskStatus.CREATED,
                "NATIVE_JAVA",
                sourceDb, targetDb, includes, excludes, commandPolicy, SyncTask.RESET_MODE_PRESERVE, ops, bandwidth,
                spool, fullApplyConcurrency,
                fullApplyPipelineSize, incrementalApplyPipelineSize, bufferMode, null, false, null, null, null,
                null, null, null, 0, now, now, null);
    }

    private SyncTask replace(SyncTask old, SyncTaskStatus status, String desired, boolean fenced, String fenceNote,
            String blocked, String epoch, String error) {
        return new SyncTask(old.id(), old.taskNo(), old.relationId(), old.sourceClusterId(), old.targetClusterId(),
                old.purpose(), old.syncMode(), status, old.toolType(), old.sourceDb(), old.targetDb(),
                old.includePatternsJson(), old.excludePatternsJson(), old.commandPolicyJson(), old.resetMode(),
                old.rateLimitOps(),
                old.bandwidthLimitBytesPerSecond(), old.spoolLimitBytes(), old.fullApplyConcurrency(),
                old.fullApplyPipelineSize(), old.incrementalApplyPipelineSize(), old.bufferMode(), desired, fenced,
                fenceNote, blocked, old.assignedWorker(),
                epoch == null ? old.fullSyncEpoch() : epoch, old.lastRpoSeconds(), error, old.version(),
                old.createdAt(),
                Instant.now(), status.terminal() ? Instant.now() : null);
    }

    private void update(SyncTask task, long version, String operator, String message) {
        var previous = get(task.id());
        if (!sync.updateTask(task, version, operator, message))
            concurrent();
        audits.append(operator, "SYNC_TASK_" + task.status().name(), "SYNC_TASK", task.id().toString(), "SUCCESS",
                AuditDetails.change("同步任务：" + task.taskNo(), AuditDetails.sync(previous), AuditDetails.sync(task),
                        null));
    }

    private void enqueue(SyncAction action, long taskId, String requestKey, Object payload) {
        jobs.enqueue("SYNC_" + action.name(), taskId, toJson(payload),
                "sync:" + taskId + ":" + action + ":" + requestKey);
    }

    private RedisCluster cluster(long id) {
        return clusters.findById(id).orElseThrow(() -> BusinessException.notFound("cluster", id));
    }

    /**
     * 单向守卫(灾备切换设计·二②):同对集群同一时刻只允许一个方向的活态任务。
     * 活态=非终态(FAILED 可经 precheck 复活,计入)。挂关系的任务先锁关系行——
     * 与同关系的创建/恢复串行化,消除"检查反向→插入新任务"之间的竞态窗口。
     */
    private void guardSingleDirection(Long relationId, long source, long target) {
        if (relationId != null)
            relations.lock(relationId)
                    .orElseThrow(() -> BusinessException.notFound("cluster relation", relationId));
        sync.findReverseActiveTaskId(source, target).ifPresent(reverse -> {
            throw inUse("cluster pair already has an active task in the opposite direction (task " + reverse
                    + "); only one direction may sync at a time — cancel or finish it first");
        });
    }
    private void guardTargetFlush(SyncTask task, boolean flush) {
        sync.lockTargetAndFindFlushConflict(task.id(), task.targetClusterId(), task.targetDb(), flush)
                .ifPresent(conflict -> {
                    throw inUse("FLUSH conflict on target cluster " + task.targetClusterId() + " DB " + task.targetDb()
                            + " with sync task " + conflict + ". Check its status and target data before retrying. "
                            + (flush
                                    ? "Finish or cancel that task first, or use a separate target database."
                                    : "Wait for its target reset to finish before retrying."));
                });
    }
    private static int validateDb(String field, ClusterMode mode, Integer value) {
        if (mode == ClusterMode.CLUSTER) {
            if (value != null && value != 0)
                throw invalid(field + " must be 0 when the cluster mode is CLUSTER");
            return 0;
        }
        if (value == null)
            throw invalid(field + " must be selected for Standalone or Sentinel");
        if (value < 0)
            throw invalid(field + " cannot be negative");
        return value;
    }
    private static List<String> patterns(List<String> value, boolean include) {
        List<String> result = value == null || value.isEmpty()
                ? (include ? List.of("*") : List.of())
                : value;
        if (result.size() > 100)
            throw invalid("include/exclude patterns support at most 100 entries");
        if (result.stream().anyMatch(x -> x == null || x.isBlank()
                || x.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 1024))
            throw invalid("key patterns must be nonblank and at most 1024 UTF-8 bytes");
        return List.copyOf(result);
    }
    private static String normalizeResetMode(String value) {
        try {
            return SyncTask.normalizeResetMode(value);
        } catch (IllegalArgumentException invalidMode) {
            throw invalid("resetMode must be PRESERVE or FLUSH");
        }
    }

    private static String normalizeBufferMode(String value) {
        try {
            return SyncTask.normalizeBufferMode(value);
        } catch (IllegalArgumentException unknown) {
            throw invalid("bufferMode must be SPOOL, MEMORY or HYBRID");
        }
    }
    private static long rateOrDefault(Long value, long fallback, String field) {
        if (value == null)
            return fallback;
        if (value < 0)
            throw invalid(field + " must be nonnegative");
        return value;
    }
    private static long positiveOrDefault(Long value, long fallback, String field) {
        if (value == null)
            return fallback;
        if (value <= 0)
            throw invalid(field + " must be positive");
        return value;
    }
    private static int boundedOrDefault(Integer value, int fallback, int minimum, int maximum, String field) {
        int result = value == null ? fallback : value;
        if (result < minimum || result > maximum)
            throw invalid(field + " must be between " + minimum + " and " + maximum);
        return result;
    }
    private static boolean running(SyncTaskStatus status) {
        return !(status == SyncTaskStatus.CREATED || status == SyncTaskStatus.CHECKING ||
                status == SyncTaskStatus.READY || status == SyncTaskStatus.FAILED ||
                status == SyncTaskStatus.BLOCKED);
    }
    private static boolean runnerActive(SyncTaskStatus status) {
        return status == SyncTaskStatus.STARTING || status == SyncTaskStatus.FULL_SYNCING ||
                status == SyncTaskStatus.INCR_SYNCING || status == SyncTaskStatus.CAUGHT_UP ||
                status == SyncTaskStatus.PAUSING || status == SyncTaskStatus.PAUSED ||
                status == SyncTaskStatus.RESUMING || status == SyncTaskStatus.STOPPING;
    }
    private String toJson(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot serialize sync payload", e);
        }
    }
    private void audit(String op, String action, String type, long id) {
        audits.append(op, action, type, Long.toString(id), "SUCCESS");
    }
    private static void waitingExternal(Switchover x) {
        if (x.status() != SwitchoverStatus.WAITING_EXTERNAL_SWITCH)
            throw invalid("switchover is not waiting for external switch");
    }
    private static BusinessException invalid(String m) {
        return new BusinessException("INVALID_ARGUMENT", m);
    }
    private static BusinessException inUse(String m) {
        return new BusinessException("RESOURCE_IN_USE", m);
    }
    private static void concurrent() {
        throw new BusinessException("CONCURRENT_MODIFICATION", "resource was modified, reload and retry");
    }
}
