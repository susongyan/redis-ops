package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncCommandCapabilities;
import io.github.susongyan.redisops.sync.contract.SyncCommandCapability;
import io.github.susongyan.redisops.sync.contract.SyncCommandPolicy;
import io.github.susongyan.redisops.worker.domain.WorkerSyncPrecheckReport;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.domain.WorkerClusterView;
import io.github.susongyan.redisops.worker.protocol.DowngradeRefusals;
import io.github.susongyan.redisops.worker.protocol.KeyFilter;
import io.github.susongyan.redisops.worker.protocol.RdbTarget;
import io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncStatePort;
import io.github.susongyan.redisops.worker.persistence.WorkerTopologyPort;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;

@Component
public class SyncPrecheckExecutor {
    private final WorkerAssetReadPort clusters;
    private final WorkerRedisConnectionProfilePort profiles;
    private final WorkerTopologyPort topology;
    private final WorkerSyncStatePort state;
    private final WorkerSyncExecutionPort execution;
    private final ObjectMapper json;
    private final RedisDataEndpointResolver endpoints;
    private final SplitKeySettingsConfig split;
    private final Path dataDirectory;
    private final long segmentBytes;
    /**
     * Read timeout of every command of the precheck, its own and not the full-apply 5 minutes: a
     * precheck runs on a worker control thread, and a node that accepts the connection but never
     * answers costs this much per check instead of five minutes per check.
     */
    private final java.time.Duration socketTimeout;
    private final boolean downgradeMigration;
    /** What a MEMORY task may hold in memory (ADR-055): the source's backlog is held against its budget. */
    private final MemoryInboxSettings memoryInbox;

    public SyncPrecheckExecutor(WorkerAssetReadPort clusters, WorkerRedisConnectionProfilePort profiles,
            WorkerTopologyPort topology, WorkerSyncStatePort state, WorkerSyncExecutionPort execution,
            ObjectMapper json, RedisDataEndpointResolver endpoints, SplitKeySettingsConfig split,
            @Value("${sync.engine.data-dir:./data/sync}") Path dataDirectory,
            @Value("${sync.engine.segment-bytes:268435456}") long segmentBytes,
            @Value("${sync.engine.precheck-socket-timeout-ms:30000}") long socketTimeoutMillis,
            @Value("${sync.engine.precheck-downgrade-migration:false}") boolean downgradeMigration,
            MemoryInboxConfig memoryInboxConfig) {
        this.clusters = clusters;
        this.profiles = profiles;
        this.topology = topology;
        this.state = state;
        this.execution = execution;
        this.json = json;
        this.endpoints = endpoints;
        this.split = split;
        this.dataDirectory = dataDirectory;
        this.segmentBytes = segmentBytes;
        this.socketTimeout = java.time.Duration.ofMillis(socketTimeoutMillis);
        this.downgradeMigration = downgradeMigration;
        this.memoryInbox = Objects.requireNonNull(memoryInboxConfig, "memory inbox config is required").settings();
    }

    public WorkerSyncPrecheckReport execute(WorkerSyncTask task) {
        List<Map<String, Object>> checks = new ArrayList<>();
        boolean passed = true;
        passed &= check(checks, "DISTINCT_CLUSTERS", () -> distinct(task));
        passed &= check(checks, "SOURCE_ASSET", () -> active(task.sourceClusterId()));
        passed &= check(checks, "TARGET_ASSET", () -> active(task.targetClusterId()));
        VersionVerdict version = versionCheck(checks, task);
        passed &= !version.failed();
        passed &= check(checks, "DATABASE_MAPPING", () -> validDatabases(task));
        passed &= check(checks, "RUNNER_TOPOLOGY", () -> supportedTopology(task));
        passed &= check(checks, "COMMAND_POLICY", () -> commandPolicySummary(task));
        passed &= check(checks, "SOURCE_CONNECTION", () -> discover(task.sourceClusterId()));
        passed &= check(checks, "TARGET_CONNECTION", () -> discover(task.targetClusterId()));
        passed &= check(checks, "RESERVED_NAMESPACE", () -> reservedNamespace(task));
        passed &= check(checks, "TARGET_RESET_MODE", () -> targetResetMode(task));
        passed &= check(checks, "WORKER_SPOOL_STORAGE", this::spoolStorage);
        SourceCommands source = sourceCommands(task);
        commandHistoryRisk(checks, task, source);
        downgradeRisk(checks, version, source);
        targetDataRisk(checks, task);
        passed &= check(checks, "TARGET_BULK_LIMIT", () -> targetBulkLimit(task));
        sourceReplicationBufferRisk(checks, task);
        sourceKeySampleRisk(checks, task, version);
        Instant checked = Instant.now();
        String report;
        try {
            report = json.writeValueAsString(Map.of("passed", passed, "checks", checks));
        } catch (Exception e) {
            throw new IllegalStateException("cannot serialize precheck report", e);
        }
        return execution.savePrecheck(new WorkerSyncPrecheckReport(task.id(), passed ? "PASSED" : "FAILED", report,
                checked, checked.plusSeconds(600)));
    }
    private String active(long id) {
        WorkerClusterView cluster = clusters.get(id);
        if (!cluster.active())
            throw new IllegalStateException(cluster.label() + " is not ACTIVE");
        return cluster.label() + " " + cluster.mode() + " " + cluster.redisVersion();
    }
    private String discover(long id) {
        WorkerClusterView cluster = clusters.get(id);
        try (WorkerRedisConnectionProfile ignored = profiles.get(id)) {
            return cluster.label() + ": " + topology.discover(cluster).size() + " nodes";
        }
    }
    private String distinct(WorkerSyncTask task) {
        if (task.sourceClusterId() == task.targetClusterId())
            throw new IllegalStateException("source and target clusters must differ");
        return clusters.get(task.sourceClusterId()).label() + " -> " + clusters.get(task.targetClusterId()).label();
    }
    /** VERSION_COMPATIBILITY; the live version pair also feeds DOWNGRADE_RISK and SOURCE_KEY_SAMPLE. */
    private VersionVerdict versionCheck(List<Map<String, Object>> checks, WorkerSyncTask task) {
        VersionVerdict verdict;
        try {
            verdict = compatibleVersions(task);
            checks.add(Map.of("name", "VERSION_COMPATIBILITY", "status", "PASSED", "message", verdict.message()));
            return verdict;
        } catch (Exception e) {
            checks.add(Map.of("name", "VERSION_COMPATIBILITY", "status", "FAILED", "message", safe(describe(e))));
            return VersionVerdict.FAILED;
        }
    }

    /**
     * Both sides must stay inside the certified range and the command policy's multi-key range.
     * Disaster recovery requires matching major.minor versions. A migration whose source is newer
     * than its target passes only with {@code sync.engine.precheck-downgrade-migration} (ADR-042):
     * the full sync is then re-encoded for the target version (ADR-041) and what the incremental
     * phase can carry depends on the writes, which DOWNGRADE_RISK lists. Such a downgrade to a
     * target before 7.0 may not carry a Redis Function library: it is stored in the RDB ahead of
     * every key, so the full sync would fail on a target that the FLUSH reset mode has by then
     * already emptied.
     */
    VersionVerdict compatibleVersions(WorkerSyncTask task) throws Exception {
        List<String> sourceVersions = liveVersions(task.sourceClusterId(), "source");
        List<String> targetVersions = liveVersions(task.targetClusterId(), "target");
        var policy = commandPolicy(task);
        for (var entry : Map.of("source", sourceVersions, "target", targetVersions).entrySet()) {
            for (String value : entry.getValue()) {
                int[] candidate = version(value);
                supportedVersion(candidate, entry.getKey());
                if (policy.supportsMultiKey() && !policy.supportsMultiKeyRedisVersion(candidate[0], candidate[1]))
                    throw new IllegalStateException(entry.getKey() + " Redis " + value
                            + " is outside the selected command policy compatibility range");
            }
        }
        boolean downgrade = false;
        for (String source : sourceVersions) {
            for (String target : targetVersions) {
                int comparison = compare(version(source), version(target));
                if (task.relationId() != null && comparison != 0)
                    throw new IllegalStateException("disaster recovery requires matching Redis major.minor versions: "
                            + source + " -> " + target);
                if (task.relationId() == null && comparison > 0) {
                    if (!downgradeMigration)
                        throw new IllegalStateException(
                                "migration from newer Redis to older Redis is not certified: " + source + " -> "
                                        + target);
                    downgrade = true;
                }
            }
        }
        VersionVerdict verdict = new VersionVerdict(
                "INFO server: source=" + sourceVersions + " -> target=" + targetVersions,
                false, downgrade, highest(sourceVersions), lowest(targetVersions));
        if (!downgrade)
            return verdict;
        // FUNCTION exists from 7.0: a source before it cannot carry a library.
        if (verdict.targetBelow(7, 0) && verdict.sourceAtLeast(7, 0))
            requireNoFunctionLibrary(task, verdict);
        return verdict.withMessage(verdict.message()
                + "（降级迁移：全量按目标端版本重编码，增量阶段的风险见 DOWNGRADE_RISK）");
    }

    /**
     * The live version pair of one precheck. {@code downgrade} is what brings DOWNGRADE_RISK and
     * the stream finding of SOURCE_KEY_SAMPLE into the report; the versions are the highest source
     * and the lowest target, so nothing a node of the pair would refuse is missed.
     */
    record VersionVerdict(String message, boolean failed, boolean downgrade, String highestSource,
            String lowestTarget) {
        static final VersionVerdict FAILED = new VersionVerdict("", true, false, "0.0", "0.0");

        VersionVerdict withMessage(String message) {
            return new VersionVerdict(message, failed, downgrade, highestSource, lowestTarget);
        }

        boolean targetBelow(int major, int minor) {
            return compare(version(lowestTarget), new int[]{major, minor}) < 0;
        }

        boolean sourceAtLeast(int major, int minor) {
            return compare(version(highestSource), new int[]{major, minor}) >= 0;
        }

        /** Major.minor of the lowest target, e.g. {@code 5.0}. */
        String targetLabel() {
            return label(lowestTarget);
        }

        String sourceLabel() {
            return label(highestSource);
        }

        private static String label(String value) {
            int[] parsed = version(value);
            return parsed[0] + "." + parsed[1];
        }
    }

    private static String highest(List<String> versions) {
        return versions.stream().max((left, right) -> compare(version(left), version(right))).orElseThrow();
    }

    private static String lowest(List<String> versions) {
        return versions.stream().min((left, right) -> compare(version(left), version(right))).orElseThrow();
    }

    private void requireNoFunctionLibrary(WorkerSyncTask task, VersionVerdict verdict) throws Exception {
        List<String> found = new ArrayList<>();
        try (WorkerRedisConnectionProfile profile = profiles.get(task.sourceClusterId())) {
            if (profile.mode() == WorkerClusterMode.CLUSTER) {
                for (RedisEndpoint master : sourceMasters(profile))
                    found.addAll(readFunctionLibraries(profile, master, task.sourceDb(), task.id()));
            } else {
                found.addAll(readFunctionLibraries(profile, endpoints.resolvePrimary(profile), task.sourceDb(),
                        task.id()));
            }
        }
        if (!found.isEmpty())
            throw new IllegalStateException("source carries a Redis Function library ("
                    + String.join(", ", found.stream().distinct().toList()) + "), which target Redis "
                    + verdict.targetLabel() + " does not support: Functions need Redis 7.0");
    }

    /** One source master's answer, or a failure that names the node: the reader must not guess. */
    private List<String> readFunctionLibraries(WorkerRedisConnectionProfile profile, RedisEndpoint node,
            int database, long taskId) {
        try {
            return functionLibraries(profile, node, database, taskId);
        } catch (Exception error) {
            throw new IllegalStateException("source node " + node.host() + ":" + node.port()
                    + " Function library cannot be read: " + safe(describe(error)));
        }
    }

    /** Package-private so tests can stand in for the round trip. */
    List<String> functionLibraries(WorkerRedisConnectionProfile profile, RedisEndpoint node, int database,
            long taskId) throws java.io.IOException {
        if (profile.mode() == WorkerClusterMode.CLUSTER)
            try (TargetCommandSession source = TargetCommandSession.clusterSlot(profile, node, taskId,
                    java.time.Duration.ofSeconds(10), socketTimeout, "precheck-source", 0)) {
                return source.functionLibraries();
            }
        try (TargetCommandSession source = new TargetCommandSession(profile, node, database, taskId,
                java.time.Duration.ofSeconds(10), socketTimeout)) {
            return source.functionLibraries();
        }
    }

    private Set<RedisEndpoint> sourceMasters(WorkerRedisConnectionProfile profile) throws Exception {
        Set<RedisEndpoint> masters = new LinkedHashSet<>();
        for (RedisDataEndpointResolver.ClusterMaster master : endpoints.resolveClusterMasters(profile))
            masters.add(master.endpoint());
        return masters;
    }

    private List<String> liveVersions(long clusterId, String side) throws Exception {
        WorkerRedisConnectionProfile loaded;
        try {
            loaded = profiles.get(clusterId);
        } catch (Exception error) {
            throw new IllegalStateException(side + " version probe could not load credentials");
        }
        try (WorkerRedisConnectionProfile profile = loaded) {
            Set<RedisEndpoint> masters = new LinkedHashSet<>();
            if (profile.mode() == WorkerClusterMode.CLUSTER)
                endpoints.resolveClusterMasters(profile).forEach(master -> masters.add(master.endpoint()));
            else
                masters.add(endpoints.resolvePrimary(profile));
            if (masters.isEmpty() || masters.size() > 256)
                throw new IllegalStateException(side + " version probe requires 1..256 master nodes");
            List<String> versions = new ArrayList<>();
            for (RedisEndpoint master : masters) {
                try {
                    versions.add(endpoints.readServerVersion(profile, master));
                } catch (Exception error) {
                    // Do not include raw Redis responses or credential-related exception details.
                    String reason = error instanceof io.github.susongyan.redisops.worker.protocol.RespProtocolException
                            ? error.getMessage()
                            : "connection failed or timed out";
                    throw new IllegalStateException(side + " node " + master.host() + ":" + master.port()
                            + " version probe failed: " + reason);
                }
            }
            return List.copyOf(versions);
        } catch (IllegalStateException error) {
            throw error;
        } catch (Exception error) {
            throw new IllegalStateException(side + " version probe failed; check credentials and topology");
        }
    }
    private String validDatabases(WorkerSyncTask task) {
        WorkerClusterView source = clusters.get(task.sourceClusterId());
        WorkerClusterView target = clusters.get(task.targetClusterId());
        validateDatabase(source.mode(), task.sourceDb(), "sourceDb");
        validateDatabase(target.mode(), task.targetDb(), "targetDb");
        return task.sourceDb() + " -> " + task.targetDb();
    }
    private String supportedTopology(WorkerSyncTask task) throws Exception {
        WorkerClusterView source = clusters.get(task.sourceClusterId());
        WorkerClusterView target = clusters.get(task.targetClusterId());
        int sourceMasters = clusterMasters(task.sourceClusterId(), source.mode());
        int targetMasters = clusterMasters(task.targetClusterId(), target.mode());
        return source.mode() + " (" + sourceMasters + " channels) -> " + target.mode()
                + " (" + targetMasters + " targets)";
    }
    private int clusterMasters(long clusterId, WorkerClusterMode mode) throws Exception {
        if (mode != WorkerClusterMode.CLUSTER)
            return 1;
        try (WorkerRedisConnectionProfile profile = profiles.get(clusterId)) {
            return new HashSet<>(endpoints.resolveClusterMasters(profile).stream()
                    .map(RedisDataEndpointResolver.ClusterMaster::endpoint).toList()).size();
        }
    }
    private String reservedNamespace(WorkerSyncTask task) throws Exception {
        try (WorkerRedisConnectionProfile profile = profiles.get(task.targetClusterId())) {
            List<TargetCommandSession> sessions = new ArrayList<>();
            try {
                if (profile.mode() == WorkerClusterMode.CLUSTER) {
                    Set<RedisEndpoint> masters = new LinkedHashSet<>();
                    for (RedisDataEndpointResolver.ClusterMaster master : endpoints.resolveClusterMasters(profile))
                        masters.add(master.endpoint());
                    for (RedisEndpoint master : masters)
                        sessions.add(TargetCommandSession.clusterSlot(profile, master, task.id(),
                                java.time.Duration.ofSeconds(10), socketTimeout, "precheck", 0));
                } else {
                    sessions.add(new TargetCommandSession(profile, endpoints.resolvePrimary(profile),
                            task.targetDb(), task.id(), java.time.Duration.ofSeconds(10), socketTimeout));
                }
                return reconcileReservedKeys(task, sessions);
            } finally {
                for (TargetCommandSession session : sessions)
                    session.close();
            }
        }
    }

    /**
     * Foreign reserved keys whose owning task is gone from the control table or already terminal
     * (FAILED/FINISHED/CANCELLED) are stale garbage from an interrupted or completed sync; they are
     * deleted so rebuilding a task never stays blocked on its predecessor's leftovers. Keys owned by
     * tasks that may still recover (any other status) keep blocking, as do keys whose owner cannot be
     * parsed. DELETE is limited to keys matching __redis_ops_sync_* with an attributed, dead owner.
     */
    private String reconcileReservedKeys(WorkerSyncTask task, List<TargetCommandSession> sessions) throws Exception {
        Map<Long, Optional<WorkerSyncTask>> alive = new HashMap<>();
        List<String> conflicts = new ArrayList<>();
        int inspected = 0;
        int cleaned = 0;
        for (TargetCommandSession target : sessions) {
            Map<Long, List<byte[]>> byOwner = new LinkedHashMap<>();
            for (byte[] key : target.foreignReservedKeys()) {
                OptionalLong owner = TargetCommandSession.ownerTaskId(key);
                byOwner.computeIfAbsent(owner.isPresent() ? owner.getAsLong() : Long.MIN_VALUE,
                        id -> new ArrayList<>()).add(key);
            }
            for (Map.Entry<Long, List<byte[]>> entry : byOwner.entrySet()) {
                long owner = entry.getKey();
                if (owner == Long.MIN_VALUE) { // unparsable: never delete, keep blocking
                    conflicts.add("unattributed reserved key(s) on node " + inspected);
                    continue;
                }
                Optional<WorkerSyncTask> liveOwner = alive.computeIfAbsent(owner, this::liveOwner);
                if (liveOwner.isPresent()) {
                    conflicts.add("task " + owner + " (" + liveOwner.get().taskNo() + ")");
                    continue;
                }
                cleaned += target.deleteKeys(entry.getValue());
            }
            inspected++;
        }
        if (!conflicts.isEmpty())
            throw new SyncBlockedException("BLOCKED_RESERVED_NAMESPACE",
                    "target contains reserved keys owned by active task(s): " + String.join(", ",
                            conflicts.stream().distinct().toList())
                            + "; cancel or finish that task first");
        return cleaned == 0
                ? "no conflicting __redis_ops_sync_* keys on " + inspected + " target node(s)"
                : "cleaned " + cleaned + " stale __redis_ops_sync_* key(s) left by finished task(s) on "
                        + inspected + " target node(s)";
    }

    /** The owning task while it still exists and is not terminal; a purged task row counts as dead. */
    private Optional<WorkerSyncTask> liveOwner(long taskId) {
        return state.findTasks(List.of(taskId)).stream().filter(found -> switch (found.status()) {
            case FAILED, FINISHED, CANCELLED -> false;
            default -> true;
        }).findFirst();
    }
    private String spoolStorage() throws Exception {
        Files.createDirectories(dataDirectory);
        long usable = Files.getFileStore(dataDirectory).getUsableSpace();
        if (usable < segmentBytes)
            throw new IllegalStateException("worker data volume cannot hold one configured spool segment");
        return "usableBytes=" + usable + ", segmentBytes=" + segmentBytes;
    }

    private String targetResetMode(WorkerSyncTask task) throws Exception {
        if (!task.flushTarget())
            return "resetMode=PRESERVE; target data is kept";
        try (WorkerRedisConnectionProfile profile = profiles.get(task.targetClusterId())) {
            int inspected = 0;
            if (profile.mode() == WorkerClusterMode.CLUSTER) {
                Set<RedisEndpoint> masters = new LinkedHashSet<>();
                for (RedisDataEndpointResolver.ClusterMaster master : endpoints.resolveClusterMasters(profile))
                    masters.add(master.endpoint());
                for (RedisEndpoint master : masters) {
                    try (TargetCommandSession target = TargetCommandSession.clusterSlot(profile, master, task.id(),
                            java.time.Duration.ofSeconds(10), socketTimeout, "precheck", 0)) {
                        requireFlushdbAvailable(target, master);
                        inspected++;
                    }
                }
            } else {
                RedisEndpoint primary = endpoints.resolvePrimary(profile);
                try (TargetCommandSession target = new TargetCommandSession(profile, primary, task.targetDb(),
                        task.id(), java.time.Duration.ofSeconds(10), socketTimeout)) {
                    requireFlushdbAvailable(target, primary);
                    inspected = 1;
                }
            }
            return "resetMode=FLUSH; FLUSHDB available on " + inspected + " target node(s)";
        }
    }

    private void requireFlushdbAvailable(TargetCommandSession target, RedisEndpoint endpoint)
            throws java.io.IOException {
        if (!target.commandAvailable("FLUSHDB"))
            throw new IllegalStateException("FLUSHDB is unavailable on target " + endpoint.host() + ":"
                    + endpoint.port() + " (renamed or disabled); use PRESERVE reset mode or enable the command");
    }

    private void targetDataRisk(List<Map<String, Object>> checks, WorkerSyncTask task) {
        if (task.flushTarget()) {
            checks.add(Map.of("name", "TARGET_DATA_POLICY", "status", "PASSED",
                    "message", "resetMode=FLUSH；任务启动时将清空目标整库（不区分同步范围）"));
            return;
        }
        try {
            long keys = targetKeyCount(task);
            if (keys > 0)
                checks.add(Map.of("name", "TARGET_DATA_POLICY", "status", "WARNING",
                        "message", "目标端已有 " + keys + " 个 key；PRESERVE 模式不会清理目标已有数据，"
                                + "源端在任务开始前已删除的 key 将残留在目标上，切换前请自行核对或清理"));
            else
                checks.add(Map.of("name", "TARGET_DATA_POLICY", "status", "PASSED",
                        "message", "目标端为空库；PRESERVE 模式收敛后目标与源一致"));
        } catch (Exception error) {
            checks.add(Map.of("name", "TARGET_DATA_POLICY", "status", "WARNING",
                    "message", "无法探测目标库是否为空，不影响预检查通过：" + safe(error.getMessage())));
        }
    }

    private long targetKeyCount(WorkerSyncTask task) throws Exception {
        try (WorkerRedisConnectionProfile profile = profiles.get(task.targetClusterId())) {
            if (profile.mode() == WorkerClusterMode.CLUSTER) {
                long total = 0;
                Set<RedisEndpoint> masters = new LinkedHashSet<>();
                for (RedisDataEndpointResolver.ClusterMaster master : endpoints.resolveClusterMasters(profile))
                    masters.add(master.endpoint());
                for (RedisEndpoint master : masters) {
                    try (TargetCommandSession target = TargetCommandSession.clusterSlot(profile, master, task.id(),
                            java.time.Duration.ofSeconds(10), socketTimeout, "precheck", 0)) {
                        total += target.dbsize();
                    }
                }
                return total;
            }
            RedisEndpoint primary = endpoints.resolvePrimary(profile);
            try (TargetCommandSession target = new TargetCommandSession(profile, primary, task.targetDb(),
                    task.id(), java.time.Duration.ofSeconds(10), socketTimeout)) {
                return target.dbsize();
            }
        }
    }

    /**
     * Design doc §5.2 hard invariant: {@code full-apply-split-hard-cap-bytes} must stay below every
     * target node's live {@code proto-max-bulk-len} — otherwise a fallback RESTORE or a split element
     * can never be sent. Not gated by the sampling switch: a misconfiguration fails the precheck.
     */
    private String targetBulkLimit(WorkerSyncTask task) throws Exception {
        if (!splitEnabled(task))
            return "splitting disabled (maxRestoreBytes=0 or policy allowSafeSplit=false); "
                    + "proto-max-bulk-len validation skipped, every key goes through single-key RESTORE";
        long hardCap = split.settings().hardCapBytes();
        long minLimit = Long.MAX_VALUE;
        int nodes = 0;
        int defaulted = 0;
        try (WorkerRedisConnectionProfile profile = profiles.get(task.targetClusterId())) {
            List<TargetCommandSession> sessions = new ArrayList<>();
            try {
                if (profile.mode() == WorkerClusterMode.CLUSTER) {
                    Set<RedisEndpoint> masters = new LinkedHashSet<>();
                    for (RedisDataEndpointResolver.ClusterMaster master : endpoints.resolveClusterMasters(profile))
                        masters.add(master.endpoint());
                    for (RedisEndpoint master : masters)
                        sessions.add(TargetCommandSession.clusterSlot(profile, master, task.id(),
                                java.time.Duration.ofSeconds(10), socketTimeout, "precheck", 0));
                } else {
                    sessions.add(new TargetCommandSession(profile, endpoints.resolvePrimary(profile),
                            task.targetDb(), task.id(), java.time.Duration.ofSeconds(10), socketTimeout));
                }
                for (TargetCommandSession target : sessions) {
                    nodes++;
                    try {
                        minLimit = Math.min(minLimit, target.protoMaxBulkLen());
                    } catch (Exception unreadable) {
                        // Design doc §5.2: an unreadable CONFIG falls back to the Redis default.
                        defaulted++;
                        minLimit = Math.min(minLimit, 536870912L);
                    }
                }
            } finally {
                for (TargetCommandSession session : sessions)
                    session.close();
            }
        }
        if (hardCap >= minLimit)
            throw new IllegalStateException("full-apply-split-hard-cap-bytes (" + hardCap
                    + ") must stay below the target proto-max-bulk-len (min " + minLimit + " on "
                    + nodes + " node(s)); lower the hard cap or raise proto-max-bulk-len");
        return "proto-max-bulk-len min=" + minLimit + " over " + nodes + " target node(s) > hard-cap "
                + hardCap + (defaulted > 0
                        ? "; " + defaulted + " node(s) unreadable, assumed the Redis default 512MB"
                        : "")
                + "; rebuilt collections may use a different encoding than the source"
                + " (functionally equivalent, memory footprint may differ)";
    }

    /**
     * ADR-055: a MEMORY task resumes from what was applied, not from the disk, so what a crash loses
     * of the pool and what the source writes until the restart must be in the source's replication
     * backlog. Read on every source master; one below the memory budget can never cover a full pool,
     * which is a WARNING: the backlog is the source's configuration, not the task's, and the task is
     * right as long as it keeps up. Nothing is added for a SPOOL task, whose backlog is on the disk.
     */
    void sourceReplicationBufferRisk(List<Map<String, Object>> checks, WorkerSyncTask task) {
        if (!WorkerSyncTask.BUFFER_MODE_MEMORY.equals(task.bufferMode()))
            return;
        long budget = memoryInbox.budgetBytes();
        long minBacklog = Long.MAX_VALUE;
        int nodes = 0;
        int defaulted = 0;
        boolean unreadable = false;
        try (WorkerRedisConnectionProfile profile = profiles.get(task.sourceClusterId())) {
            List<RedisEndpoint> sources = new ArrayList<>();
            if (profile.mode() == WorkerClusterMode.CLUSTER) {
                Set<RedisEndpoint> masters = new LinkedHashSet<>();
                for (RedisDataEndpointResolver.ClusterMaster master : endpoints.resolveClusterMasters(profile))
                    masters.add(master.endpoint());
                sources.addAll(masters);
            } else {
                sources.add(endpoints.resolvePrimary(profile));
            }
            List<TargetCommandSession> sessions = new ArrayList<>();
            try {
                for (RedisEndpoint node : sources) {
                    // The session is made inside the count: a node that cannot be reached is a node
                    // whose backlog is not known, not the end of the count.
                    nodes++;
                    try {
                        TargetCommandSession session = profile.mode() == WorkerClusterMode.CLUSTER
                                ? TargetCommandSession.clusterSlot(profile, node, task.id(),
                                        java.time.Duration.ofSeconds(10), socketTimeout, "precheck", 0)
                                : new TargetCommandSession(profile, node, task.sourceDb(), task.id(),
                                        java.time.Duration.ofSeconds(10), socketTimeout);
                        sessions.add(session);
                        minBacklog = Math.min(minBacklog, session.configBytes("repl-backlog-size"));
                    } catch (Exception failure) {
                        // The Redis default: 1 MB, which no MEMORY task's restart fits into.
                        defaulted++;
                        minBacklog = Math.min(minBacklog, 1048576L);
                    }
                }
            } finally {
                for (TargetCommandSession session : sessions)
                    session.close();
            }
        } catch (Exception failure) {
            // SOURCE_CONNECTION reports it; here it only leaves the backlog unknown.
            unreadable = true;
        }
        String sizes = "repl-backlog-size min=" + (nodes == 0 ? "unknown" : minBacklog) + " over " + nodes
                + " source node(s)"
                + (defaulted > 0 ? "; " + defaulted + " node(s) unreadable, assumed the Redis default 1MB" : "")
                + (unreadable ? "; the source nodes could not be listed" : "");
        if (unreadable || minBacklog < budget)
            checks.add(Map.of("name", "SOURCE_REPLICATION_BUFFER", "status", "WARNING", "message",
                    sizes + " < memory budget " + budget + ": a MEMORY task resumes from the applied offset, the"
                            + " source backlog must cover the pool lost at a crash and the writes until the"
                            + " restart; raise repl-backlog-size on the source or keep the task on SPOOL"));
        else
            checks.add(Map.of("name", "SOURCE_REPLICATION_BUFFER", "status", "PASSED", "message",
                    sizes + " >= memory budget " + budget + "; it still has to cover the writes of a restart"
                            + " or a long pause on top"));
    }

    /**
     * Design doc §5.4: informational source sampling ahead of the run. Findings (module types,
     * memory estimates over the hard cap) only surface as a WARNING — the runtime
     * skip+alert+list behaviour of §5.3 remains the correctness backstop — and a sampling failure
     * degrades to a "sample unavailable" notice instead of failing the precheck. On a downgrade
     * whose target cannot load the source's streams a sampled stream is a finding of another
     * kind: it is not skipped, it fails the full sync (ADR-042 §3).
     */
    private void sourceKeySampleRisk(List<Map<String, Object>> checks, WorkerSyncTask task,
            VersionVerdict version) {
        try {
            if (!splitEnabled(task)) {
                checks.add(Map.of("name", "SOURCE_KEY_SAMPLE", "status", "PASSED",
                        "message", "拆分未启用；跳过源库大 key 采样"));
                return;
            }
            if (split.precheckSampleKeys() == 0) {
                checks.add(Map.of("name", "SOURCE_KEY_SAMPLE", "status", "PASSED",
                        "message", "采样已关闭（full-apply-precheck-sample-keys=0）；"
                                + "运行期跳过+告警+清单兜底仍然生效"));
                return;
            }
            checks.add(sampleSourceKeys(task, version));
        } catch (Exception error) {
            checks.add(Map.of("name", "SOURCE_KEY_SAMPLE", "status", "WARNING",
                    "message", "样本不可用，不影响预检查通过：" + safe(error.getMessage())));
        }
    }

    /**
     * The sampled entry. A sample only reaches the keys within its budget, so when
     * {@link #streamUnsupported(VersionVerdict)} holds the message says so whether or not a
     * stream was found. The budget is small and the probe estimates on purpose: a sample of a
     * keyspace in the millions only ever finds dense properties, so a bigger, exact sample bought
     * no detection, while on production data it ran the precheck to minutes on a control thread.
     */
    private Map<String, Object> sampleSourceKeys(WorkerSyncTask task, VersionVerdict version)
            throws Exception {
        boolean streamFailsFull = streamUnsupported(version);
        KeyFilter filter = new KeyFilter(patterns(task.includePatternsJson()),
                patterns(task.excludePatternsJson()));
        long maxRestoreBytes = split.settings().maxRestoreBytes();
        long hardCapBytes = split.settings().hardCapBytes();
        int budget = split.precheckSampleKeys();
        long scannedKeys = 0;
        long inScopeKeys = 0;
        long splitPath = 0;
        long fallback = 0;
        Map<String, long[]> findings = new LinkedHashMap<>(); // "kind|type" -> {count, maxBytes}
        int nodes = 0;
        try (WorkerRedisConnectionProfile profile = profiles.get(task.sourceClusterId())) {
            List<TargetCommandSession> sessions = new ArrayList<>();
            try {
                if (profile.mode() == WorkerClusterMode.CLUSTER) {
                    Set<RedisEndpoint> masters = new LinkedHashSet<>();
                    for (RedisDataEndpointResolver.ClusterMaster master : endpoints.resolveClusterMasters(profile))
                        masters.add(master.endpoint());
                    for (RedisEndpoint master : masters)
                        sessions.add(TargetCommandSession.clusterSlot(profile, master, task.id(),
                                java.time.Duration.ofSeconds(10), socketTimeout, "precheck-source", 0));
                } else {
                    sessions.add(new TargetCommandSession(profile, endpoints.resolvePrimary(profile),
                            task.sourceDb(), task.id(), java.time.Duration.ofSeconds(10), socketTimeout));
                }
                for (TargetCommandSession source : sessions) {
                    nodes++;
                    long nodeScanned = 0;
                    String cursor = "0";
                    do {
                        TargetCommandSession.ScanPage page = source.scanPage(cursor, 1000);
                        cursor = page.nextCursor();
                        nodeScanned += page.keys().size();
                        List<byte[]> inScope = new ArrayList<>();
                        for (byte[] key : page.keys())
                            if (filter.accepts(key))
                                inScope.add(key);
                        if (inScope.isEmpty())
                            continue;
                        inScopeKeys += inScope.size();
                        for (TargetCommandSession.KeyProbe probe : source.probeKeys(inScope)) {
                            SampleClass kind = classifySample(probe.type(), probe.memoryBytes(),
                                    maxRestoreBytes, hardCapBytes, split.settings().streamHardCapBytes(),
                                    streamFailsFull);
                            switch (kind) {
                                case UNSUPPORTED_TYPE, OVER_HARD_CAP -> {
                                    long[] aggregate = findings.computeIfAbsent(kind + "|" + probe.type(),
                                            ignored -> new long[2]);
                                    aggregate[0]++;
                                    aggregate[1] = Math.max(aggregate[1],
                                            probe.memoryBytes() == null ? 0L : probe.memoryBytes());
                                }
                                case SPLIT_PATH -> splitPath++;
                                case FALLBACK_RESTORE -> fallback++;
                                case SKIP -> {
                                }
                            }
                        }
                    } while (!"0".equals(cursor) && nodeScanned < budget);
                    scannedKeys += nodeScanned;
                }
            } finally {
                for (TargetCommandSession session : sessions)
                    session.close();
            }
        }
        long warningCount = findings.values().stream().mapToLong(aggregate -> aggregate[0]).sum();
        long[] streams = findings.get(SampleClass.UNSUPPORTED_TYPE + "|stream");
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("name", "SOURCE_KEY_SAMPLE");
        entry.put("status", findings.isEmpty() ? "PASSED" : "WARNING");
        entry.put("message", (findings.isEmpty()
                ? "采样 " + nodes + " 节点共扫描 " + scannedKeys + " key（每节点预算 " + budget + "），命中同步范围 "
                        + inScopeKeys + " 个：未发现 module/不支持类型，或不可拆且超 hard-cap（" + hardCapBytes
                        + "）的 key"
                : "采样 " + nodes + " 节点共扫描 " + scannedKeys + " key（每节点预算 " + budget + "），命中同步范围 "
                        + inScopeKeys + " 个：发现 " + warningCount + " 个 module/不支持类型，或不可拆且超 hard-cap 的 key，"
                        + "同步期这些 key 会被跳过并计入跳过清单，建议建任务前清理或改造（findings 只含数量与类型）")
                + streamNote(version, streams == null ? 0 : streams[0])
                + "；可拆集合不受总尺寸限制（流式上限 "
                + (split.settings().streamHardCapBytes() > 0 ? split.settings().streamHardCapBytes() : "未设限")
                + "），预计约 " + splitPath + " 个 key 走拆分路径、" + fallback + " 个走回退 RESTORE"
                + "（MEMORY USAGE SAMPLES " + TargetCommandSession.PROBE_MEMORY_SAMPLES
                + " 为内存估算，wire 尺寸以 LZF 压缩后为准）");
        entry.put("sample", Map.of("nodes", nodes, "scannedKeys", scannedKeys, "inScopeKeys", inScopeKeys,
                "budgetPerNode", budget));
        if (!findings.isEmpty())
            entry.put("findings", findings.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey())
                    .map(finding -> {
                        String[] parts = finding.getKey().split("\\|", 2);
                        return Map.<String, Object>of("kind", parts[0], "type", parts[1],
                                "count", finding.getValue()[0], "maxBytes", finding.getValue()[1]);
                    }).toList());
        return entry;
    }

    /**
     * Classification of one sampled key (design doc §5.2/§5.3 routing, memory-estimated); pure for
     * tests. Splittable collections stream element by element and are bounded only by the optional
     * stream cap; whole-value paths are bounded by the hard cap. A stream is an unsupported type
     * when the target cannot load it ({@code streamUnsupported}, ADR-042 §3).
     */
    static SampleClass classifySample(String type, Long memoryBytes, long maxRestoreBytes, long hardCapBytes,
            long streamHardCapBytes, boolean streamUnsupported) {
        if (type == null || "none".equals(type) || memoryBytes == null)
            return SampleClass.SKIP;
        if (!SAMPLED_TYPES.contains(type) || streamUnsupported && "stream".equals(type))
            return SampleClass.UNSUPPORTED_TYPE;
        boolean splittable = switch (type) {
            case "list", "set", "zset", "hash" -> true;
            default -> false;
        };
        if (splittable) {
            if (streamHardCapBytes > 0 && memoryBytes > streamHardCapBytes)
                return SampleClass.OVER_HARD_CAP;
            return memoryBytes > maxRestoreBytes ? SampleClass.SPLIT_PATH : SampleClass.SKIP;
        }
        if (memoryBytes > hardCapBytes)
            return SampleClass.OVER_HARD_CAP;
        return memoryBytes > maxRestoreBytes ? SampleClass.FALLBACK_RESTORE : SampleClass.SKIP;
    }

    /**
     * Whether the target cannot load a stream as the source saves it (ADR-042 §3): a stream is RDB
     * type 15 up to 6.2, 19 in 7.0 – 7.1 and 21 since 7.2, a target loads the types its own RDB
     * version knows, and the worker has no re-encoding for a stream (ADR-041 §1), so the full sync
     * fails on such a key instead of skipping it. Read from the highest source and the lowest
     * target, as DOWNGRADE_RISK is; nothing but a downgrade can be true.
     */
    static boolean streamUnsupported(VersionVerdict version) {
        if (!version.downgrade())
            return false;
        return !RdbTarget.of(version.lowestTarget()).loads(RdbTarget.of(version.highestSource()).streamRdbType());
    }

    /**
     * The sentence that sets a stream apart from the other findings, for a version pair
     * {@link #streamUnsupported(VersionVerdict)} holds for; {@code streams} is how many were
     * sampled. Empty otherwise.
     */
    static String streamNote(VersionVerdict version, long streams) {
        if (!streamUnsupported(version))
            return "";
        String form = "源端 " + version.highestSource() + " 写出的 stream 目标端 " + version.lowestTarget()
                + " 读不了，worker 不重编码（ADR-041）";
        return streams == 0
                ? "；" + form + "：这种键全量必失败，预算内没有采到，没采到不代表没有"
                : "；其中 " + streams + " 个 stream 不是跳过而是全量失败：" + form + "，全量失败时的记录带键名";
    }

    private static final Set<String> SAMPLED_TYPES = Set.of("string", "list", "set", "zset", "hash", "stream");

    enum SampleClass {
        SKIP, UNSUPPORTED_TYPE, OVER_HARD_CAP, SPLIT_PATH, FALLBACK_RESTORE
    }

    /** Both gates of the runtime {@code splitOptions()} (design doc §3): engine threshold and task policy. */
    private boolean splitEnabled(WorkerSyncTask task) throws Exception {
        return split.settings().enabled() && commandPolicy(task).allowSafeSplit();
    }

    private List<String> patterns(String value) {
        if (value == null || value.isBlank())
            return List.of();
        try {
            return json.readValue(value, STRING_LIST);
        } catch (java.io.IOException error) {
            throw new IllegalArgumentException("invalid sync key filter", error);
        }
    }

    private static final com.fasterxml.jackson.core.type.TypeReference<List<String>> STRING_LIST = new com.fasterxml.jackson.core.type.TypeReference<>() {
    };

    private String commandPolicySummary(WorkerSyncTask task) throws Exception {
        SyncCommandPolicy policy = commandPolicy(task);
        WorkerClusterView target = clusters.get(task.targetClusterId());
        long blocked = SyncCommandCapabilities.all(target.mode() == WorkerClusterMode.CLUSTER, policy).stream()
                .filter(SyncCommandCapability::currentlyBlocked)
                .count();
        return "policy=" + policy.policyVersion() + ", blockedKnownCommands=" + blocked
                + ", unknownCommands=BLOCK";
    }

    /**
     * ADR-044 §5: commands always evaluated in {@code SOURCE_COMMAND_HISTORY} even when older
     * Redis releases (5.0 / 6.x) omit {@code write}/{@code may_replicate} flags for them, plus
     * transaction delimiters.
     */
    private static final Set<String> ALWAYS_EVALUATED_HISTORY_COMMANDS = Set.of(
            "PUBLISH", "EVAL", "EVALSHA", "FCALL", "MULTI", "EXEC", "DISCARD");

    /**
     * ADR-044 §5: static fallback covering all standard Redis 5.0-8.4 commands that carry
     * {@code write} or {@code may_replicate} without {@code readonly}, used only when live
     * {@code COMMAND} is unavailable (ACL / renamed command).
     */
    static final Set<String> STATIC_REPLICATING_COMMANDS = Set.of(
            "APPEND", "BITFIELD", "BITOP", "BLMOVE", "BLMPOP", "BLPOP", "BRPOP", "BRPOPLPUSH",
            "BZMPOP", "BZPOPMAX", "BZPOPMIN", "COPY", "DECR", "DECRBY", "DEL", "DELEX", "EVAL",
            "EVALSHA", "EXPIRE", "EXPIREAT", "FCALL", "FLUSHALL", "FLUSHDB", "FUNCTION DELETE",
            "FUNCTION FLUSH", "FUNCTION LOAD", "FUNCTION RESTORE", "GEOADD", "GEORADIUS",
            "GEORADIUSBYMEMBER", "GEOSEARCHSTORE", "GETDEL", "GETEX", "GETSET", "HDEL", "HEXPIRE",
            "HEXPIREAT", "HGETDEL", "HGETEX", "HINCRBY", "HINCRBYFLOAT", "HMSET", "HPERSIST",
            "HPEXPIRE", "HPEXPIREAT", "HSET", "HSETEX", "HSETNX", "INCR", "INCRBY", "INCRBYFLOAT",
            "LINSERT", "LMOVE", "LMPOP", "LPOP", "LPUSH", "LPUSHX", "LREM", "LSET", "LTRIM",
            "MIGRATE", "MOVE", "MSET", "MSETEX", "MSETNX", "PERSIST", "PEXPIRE", "PEXPIREAT",
            "PFADD", "PFDEBUG", "PFMERGE", "PSETEX", "PUBLISH", "RENAME", "RENAMENX", "RESTORE",
            "RESTORE-ASKING", "RPOP", "RPOPLPUSH", "RPUSH", "RPUSHX", "SADD", "SDIFFSTORE", "SET",
            "SETBIT", "SETEX", "SETNX", "SETRANGE", "SFLUSH", "SINTERSTORE", "SMOVE", "SORT",
            "SPOP", "SPUBLISH", "SREM", "SUNIONSTORE", "SWAPDB", "TRIMSLOTS", "UNLINK", "XACK",
            "XACKDEL", "XADD", "XAUTOCLAIM", "XCLAIM", "XDEL", "XDELEX", "XGROUP", "XGROUP CREATE",
            "XGROUP CREATECONSUMER", "XGROUP DELCONSUMER", "XGROUP DESTROY", "XGROUP SETID",
            "XREADGROUP", "XSETID", "XTRIM", "ZADD", "ZDIFFSTORE", "ZINCRBY", "ZINTERSTORE",
            "ZMPOP", "ZPOPMAX", "ZPOPMIN", "ZRANGESTORE", "ZREM", "ZREMRANGEBYLEX",
            "ZREMRANGEBYRANK", "ZREMRANGEBYSCORE", "ZUNIONSTORE");

    /**
     * ADR-044 §5: maps application-side command names recorded in {@code INFO commandstats} to
     * the propagated command name the replication stream actually carries before classifying.
     */
    private static final Map<String, String> PROPAGATED_COMMAND_NAME = Map.ofEntries(
            Map.entry("BLPOP", "LPOP"),
            Map.entry("BRPOP", "RPOP"),
            Map.entry("BZPOPMIN", "ZPOPMIN"),
            Map.entry("BZPOPMAX", "ZPOPMAX"),
            Map.entry("ZMPOP", "ZPOPMIN"),
            Map.entry("BZMPOP", "ZPOPMIN"),
            Map.entry("LMPOP", "LPOP"),
            Map.entry("BLMPOP", "LPOP"),
            Map.entry("BLMOVE", "LMOVE"),
            Map.entry("BRPOPLPUSH", "RPOPLPUSH"),
            Map.entry("GEOADD", "ZADD"),
            Map.entry("GETSET", "SET"),
            Map.entry("SETEX", "SET"),
            Map.entry("PSETEX", "SET"),
            Map.entry("INCRBYFLOAT", "SET"),
            Map.entry("GETDEL", "DEL"),
            Map.entry("DELEX", "DEL"),
            Map.entry("MIGRATE", "DEL"),
            Map.entry("GETEX", "PEXPIREAT"),
            Map.entry("HINCRBYFLOAT", "HSET"),
            Map.entry("SPOP", "SREM"),
            Map.entry("HGETDEL", "HDEL"),
            Map.entry("HEXPIRE", "HPEXPIREAT"),
            Map.entry("HEXPIREAT", "HPEXPIREAT"),
            Map.entry("HPEXPIRE", "HPEXPIREAT"),
            Map.entry("HGETEX", "HPEXPIREAT"),
            Map.entry("XREADGROUP", "XCLAIM"),
            Map.entry("XAUTOCLAIM", "XCLAIM"),
            Map.entry("XGROUP CREATE", "XGROUP"),
            Map.entry("XGROUP SETID", "XGROUP"),
            Map.entry("XGROUP DESTROY", "XGROUP"),
            Map.entry("XGROUP CREATECONSUMER", "XGROUP"),
            Map.entry("XGROUP DELCONSUMER", "XGROUP"));

    private static final String COMMAND_METADATA_FALLBACK_NOTE = "（源端 COMMAND 不可用，已退回内置 Redis 5.0-8.4 写/复制命令静态清单，未覆盖第三方模块写命令）";

    void commandHistoryRisk(List<Map<String, Object>> checks, WorkerSyncTask task,
            SourceCommands source) {
        try {
            if (source.failure() != null)
                throw source.failure();
            WorkerClusterView targetCluster = clusters.get(task.targetClusterId());
            SyncCommandPolicy policy = commandPolicy(task);
            boolean clusterTarget = targetCluster.mode() == WorkerClusterMode.CLUSTER;
            Set<String> evaluated = new HashSet<>(source.replicatingCommands());
            if (source.commandMetadataFallback())
                evaluated.addAll(STATIC_REPLICATING_COMMANDS);
            evaluated.addAll(ALWAYS_EVALUATED_HISTORY_COMMANDS);
            List<Map<String, Object>> risks = source.calls().entrySet().stream()
                    .filter(entry -> evaluated.contains(entry.getKey()))
                    .map(entry -> Map.entry(entry,
                            SyncCommandCapabilities.classify(
                                    PROPAGATED_COMMAND_NAME.getOrDefault(entry.getKey(), entry.getKey()),
                                    clusterTarget, policy)))
                    .filter(entry -> entry.getValue().currentlyBlocked())
                    .sorted(Comparator.<Map.Entry<Map.Entry<String, Long>, SyncCommandCapability>>comparingLong(
                            entry -> entry.getKey().getValue()).reversed()
                            .thenComparing(entry -> entry.getKey().getKey()))
                    .limit(50)
                    .map(entry -> Map.<String, Object>of(
                            "command", entry.getKey().getKey(),
                            "calls", entry.getKey().getValue(),
                            "category", entry.getValue().category(),
                            "reason", entry.getValue().reason()))
                    .toList();
            String fallbackNote = source.commandMetadataFallback() ? COMMAND_METADATA_FALLBACK_NOTE : "";
            if (risks.isEmpty()) {
                checks.add(Map.of("name", "SOURCE_COMMAND_HISTORY", "status", "PASSED",
                        "message", "INFO commandstats 中未发现已知的阻塞命令" + fallbackNote));
            } else {
                checks.add(Map.of("name", "SOURCE_COMMAND_HISTORY", "status", "WARNING",
                        "message", "源端历史统计中存在可能阻塞同步的命令；历史调用不代表同步期间一定发生" + fallbackNote,
                        "risks", risks));
            }
        } catch (Exception error) {
            checks.add(Map.of("name", "SOURCE_COMMAND_HISTORY", "status", "WARNING",
                    "message", "无法读取 INFO commandstats，不影响预检查通过：" + safe(error.getMessage())));
        }
    }

    /**
     * ADR-042 §2: the writes in the source's history that the older target refuses in the
     * incremental phase. Only a downgrade (the switch on, the source newer) gets this entry; like
     * SOURCE_COMMAND_HISTORY it never flips the verdict.
     */
    void downgradeRisk(List<Map<String, Object>> checks, VersionVerdict version, SourceCommands source) {
        if (!version.downgrade())
            return;
        String target = version.lowestTarget(), sourceVersion = version.highestSource();
        if (source.failure() != null) {
            checks.add(Map.of("name", "DOWNGRADE_RISK", "status", "WARNING",
                    "message", "无法读取 INFO commandstats，不影响预检查通过：" + safe(source.failure().getMessage())));
            return;
        }
        List<Map<String, Object>> risks = downgradeRisks(source.calls(), sourceVersion, target);
        String note = "；历史调用不代表同步期间一定发生";
        if (risks.isEmpty())
            checks.add(Map.of("name", "DOWNGRADE_RISK", "status", "PASSED", "message",
                    "源端历史统计里没有目标端 " + target + " 不认识且未自动改写的写入（按命令名看，分不出参数）；"
                            + "仅纯语法 / 负载重编码的 A 类命令已自动改写，增量阶段出现带条件的 EXPIRE、KEEPTTL、非 RIGHT LEFT 的 LMOVE 等仍会阻塞" + note));
        else
            checks.add(Map.of("name", "DOWNGRADE_RISK", "status", "WARNING", "message",
                    "源端历史统计里的 " + risks.size() + " 种写入，目标端 " + target + " 不认识 " + sourceVersion
                            + " 传播出来的形式（见下；A 类纯语法改写与兼容 RESTORE 重编码已自动处理，此处仅列仍会阻塞的形态）；"
                            + "同步期间再来一条，任务就 BLOCKED，不能跳过，只能停写后重新全量。"
                            + "降级迁移建议在源端停写（只读窗口）之后做，全量追平后直接切换" + note,
                    "risks", risks));
    }

    /** One risk entry per history command the target refuses, most called first, at most 50. */
    static List<Map<String, Object>> downgradeRisks(Map<String, Long> calls, String highestSource,
            String lowestTarget) {
        return DowngradeRefusals.refused(calls, highestSource, lowestTarget).stream()
                .sorted(Comparator.<DowngradeRefusals.Form>comparingLong(
                        form -> -calls.getOrDefault(form.command(), 0L)).thenComparing(DowngradeRefusals.Form::command))
                .limit(50)
                .map(form -> Map.<String, Object>of("command", form.command(),
                        "calls", calls.getOrDefault(form.command(), 0L), "category", "DOWNGRADE_TARGET_REFUSES",
                        "reason", form.reason()))
                .toList();
    }

    /**
     * The source's {@code INFO commandstats} summed per command name together with the live
     * {@code COMMAND} write/replicating command set (or static fallback indicator), or the failure
     * of the {@code INFO commandstats} read.
     */
    record SourceCommands(Map<String, Long> calls, Set<String> replicatingCommands,
            boolean commandMetadataFallback, Exception failure) {
    }

    SourceCommands sourceCommands(WorkerSyncTask task) {
        try {
            return readSourceCommands(task, clusters.get(task.sourceClusterId()).mode());
        } catch (Exception error) {
            return new SourceCommands(Map.of(), Set.of(), false, error);
        }
    }

    /** Package-private so tests can stand in for the round trip. */
    SourceCommands readSourceCommands(WorkerSyncTask task, WorkerClusterMode mode) throws Exception {
        Map<String, Long> aggregated = new LinkedHashMap<>();
        Set<String> replicating = new LinkedHashSet<>();
        boolean fallback = false;
        try (WorkerRedisConnectionProfile profile = profiles.get(task.sourceClusterId())) {
            if (mode == WorkerClusterMode.CLUSTER) {
                Set<RedisEndpoint> masters = new LinkedHashSet<>();
                for (RedisDataEndpointResolver.ClusterMaster master : endpoints.resolveClusterMasters(profile))
                    masters.add(master.endpoint());
                for (RedisEndpoint master : masters) {
                    try (TargetCommandSession source = TargetCommandSession.clusterSlot(profile, master, task.id(),
                            java.time.Duration.ofSeconds(10), socketTimeout, "precheck-source", 0)) {
                        source.commandStats().forEach((command, calls) -> aggregated.merge(command, calls, Long::sum));
                        try {
                            replicating.addAll(source.replicatingCommands());
                        } catch (Exception unavailable) {
                            fallback = true;
                        }
                    }
                }
            } else {
                try (TargetCommandSession source = new TargetCommandSession(profile,
                        endpoints.resolvePrimary(profile), task.sourceDb(), task.id(),
                        java.time.Duration.ofSeconds(10), socketTimeout)) {
                    aggregated.putAll(source.commandStats());
                    try {
                        replicating.addAll(source.replicatingCommands());
                    } catch (Exception unavailable) {
                        fallback = true;
                    }
                }
            }
        }
        if (fallback)
            replicating.addAll(STATIC_REPLICATING_COMMANDS);
        return new SourceCommands(Map.copyOf(aggregated), Set.copyOf(replicating), fallback, null);
    }

    private SyncCommandPolicy commandPolicy(WorkerSyncTask task) throws Exception {
        return json.readValue(task.commandPolicyJson(), SyncCommandPolicy.class);
    }
    private static int[] version(String value) {
        try {
            String[] fields = value.split("[.-]");
            return new int[]{Integer.parseInt(fields[0]), fields.length > 1 ? Integer.parseInt(fields[1]) : 0};
        } catch (RuntimeException error) {
            throw new IllegalStateException("invalid Redis version: " + value);
        }
    }
    private static void supportedVersion(int[] value, String side) {
        if (value[0] < 5 || value[0] > 8 || value[0] == 8 && value[1] > 4)
            throw new IllegalStateException(side + " Redis version is outside certified range 5.0-8.4");
    }
    private static int compare(int[] left, int[] right) {
        int major = Integer.compare(left[0], right[0]);
        return major == 0 ? Integer.compare(left[1], right[1]) : major;
    }
    private static void validateDatabase(WorkerClusterMode mode, int database, String field) {
        if (database < 0 || mode == WorkerClusterMode.CLUSTER && database != 0)
            throw new IllegalStateException(field + " is invalid for " + mode);
    }
    private boolean check(List<Map<String, Object>> checks, String name, Checked action) {
        try {
            checks.add(Map.of("name", name, "status", "PASSED", "message", action.run()));
            return true;
        } catch (Exception e) {
            checks.add(Map.of("name", name, "status", "FAILED", "message", safe(describe(e))));
            return false;
        }
    }

    /**
     * FileSystemException.getMessage() is only the file path (e.g. "/data/sync"); the reason
     * ("Permission denied") lives in getReason(), so a bare path in a FAILED check is unreadable.
     * Exceptions without a message fall back to the class name instead of a generic "unknown error".
     * Package-private and pure for tests, like {@link #classifySample}.
     */
    static String describe(Exception e) {
        if (e instanceof FileSystemException fileError)
            return fileError.getFile()
                    + (fileError.getReason() == null ? "" : ": " + fileError.getReason())
                    + " (" + e.getClass().getSimpleName() + ")";
        return e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
    }
    private static String safe(String value) {
        return value == null ? "unknown error" : value.substring(0, Math.min(512, value.length()));
    }
    @FunctionalInterface
    private interface Checked {
        String run() throws Exception;
    }
}
