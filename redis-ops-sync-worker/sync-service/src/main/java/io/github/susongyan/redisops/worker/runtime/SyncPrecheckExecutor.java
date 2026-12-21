package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncCommandCapabilities;
import io.github.susongyan.redisops.sync.contract.SyncCommandCapability;
import io.github.susongyan.redisops.sync.contract.SyncCommandPolicy;
import io.github.susongyan.redisops.worker.domain.WorkerSyncPrecheckReport;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.domain.WorkerClusterView;
import io.github.susongyan.redisops.worker.protocol.KeyFilter;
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
    private final java.time.Duration socketTimeout;

    public SyncPrecheckExecutor(WorkerAssetReadPort clusters, WorkerRedisConnectionProfilePort profiles,
            WorkerTopologyPort topology, WorkerSyncStatePort state, WorkerSyncExecutionPort execution,
            ObjectMapper json, RedisDataEndpointResolver endpoints, SplitKeySettingsConfig split,
            @Value("${sync.engine.data-dir:./data/sync}") Path dataDirectory,
            @Value("${sync.engine.segment-bytes:268435456}") long segmentBytes,
            @Value("${sync.engine.full-apply-socket-timeout-ms:300000}") long socketTimeoutMillis) {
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
    }

    public WorkerSyncPrecheckReport execute(WorkerSyncTask task) {
        List<Map<String, Object>> checks = new ArrayList<>();
        boolean passed = true;
        passed &= check(checks, "DISTINCT_CLUSTERS", () -> distinct(task));
        passed &= check(checks, "SOURCE_ASSET", () -> active(task.sourceClusterId()));
        passed &= check(checks, "TARGET_ASSET", () -> active(task.targetClusterId()));
        passed &= check(checks, "VERSION_COMPATIBILITY", () -> compatibleVersions(task));
        passed &= check(checks, "DATABASE_MAPPING", () -> validDatabases(task));
        passed &= check(checks, "RUNNER_TOPOLOGY", () -> supportedTopology(task));
        passed &= check(checks, "COMMAND_POLICY", () -> commandPolicySummary(task));
        passed &= check(checks, "SOURCE_CONNECTION", () -> discover(task.sourceClusterId()));
        passed &= check(checks, "TARGET_CONNECTION", () -> discover(task.targetClusterId()));
        passed &= check(checks, "RESERVED_NAMESPACE", () -> reservedNamespace(task));
        passed &= check(checks, "TARGET_RESET_MODE", () -> targetResetMode(task));
        passed &= check(checks, "WORKER_SPOOL_STORAGE", this::spoolStorage);
        commandHistoryRisk(checks, task);
        targetDataRisk(checks, task);
        passed &= check(checks, "TARGET_BULK_LIMIT", () -> targetBulkLimit(task));
        sourceKeySampleRisk(checks, task);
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
            throw new IllegalStateException("cluster is not ACTIVE");
        return cluster.mode() + " " + cluster.redisVersion();
    }
    private String discover(long id) {
        WorkerClusterView cluster = clusters.get(id);
        try (WorkerRedisConnectionProfile ignored = profiles.get(id)) {
            return topology.discover(cluster).size() + " nodes";
        }
    }
    private String distinct(WorkerSyncTask task) {
        if (task.sourceClusterId() == task.targetClusterId())
            throw new IllegalStateException("source and target clusters must differ");
        return task.sourceClusterId() + " -> " + task.targetClusterId();
    }
    private String compatibleVersions(WorkerSyncTask task) throws Exception {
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
        for (String source : sourceVersions) {
            for (String target : targetVersions) {
                int comparison = compare(version(source), version(target));
                if (task.relationId() != null && comparison != 0)
                    throw new IllegalStateException("disaster recovery requires matching Redis major.minor versions: "
                            + source + " -> " + target);
                if (task.relationId() == null && comparison > 0)
                    throw new IllegalStateException("migration from newer Redis to older Redis is not certified: "
                            + source + " -> " + target);
            }
        }
        return "INFO server: source=" + sourceVersions + " -> target=" + targetVersions;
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
        Map<Long, Boolean> alive = new HashMap<>();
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
                Boolean ownerAlive = alive.computeIfAbsent(owner, this::ownerAlive);
                if (ownerAlive) {
                    conflicts.add("task " + owner);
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

    /** True when the owning task still exists and is not terminal; a purged task row counts as dead. */
    private boolean ownerAlive(long taskId) {
        return state.findTasks(List.of(taskId)).stream().anyMatch(found -> switch (found.status()) {
            case FAILED, FINISHED, CANCELLED -> false;
            default -> true;
        });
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
     * Design doc §5.4: informational source sampling ahead of the run. Findings (module types,
     * memory estimates over the hard cap) only surface as a WARNING — the runtime
     * skip+alert+list behaviour of §5.3 remains the correctness backstop — and a sampling failure
     * degrades to a "sample unavailable" notice instead of failing the precheck.
     */
    private void sourceKeySampleRisk(List<Map<String, Object>> checks, WorkerSyncTask task) {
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
            checks.add(sampleSourceKeys(task));
        } catch (Exception error) {
            checks.add(Map.of("name", "SOURCE_KEY_SAMPLE", "status", "WARNING",
                    "message", "样本不可用，不影响预检查通过：" + safe(error.getMessage())));
        }
    }

    private Map<String, Object> sampleSourceKeys(WorkerSyncTask task) throws Exception {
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
                                    maxRestoreBytes, hardCapBytes, split.settings().streamHardCapBytes());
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
                + "；可拆集合不受总尺寸限制（流式上限 "
                + (split.settings().streamHardCapBytes() > 0 ? split.settings().streamHardCapBytes() : "未设限")
                + "），预计约 " + splitPath + " 个 key 走拆分路径、" + fallback + " 个走回退 RESTORE"
                + "（MEMORY USAGE 为内存估算，wire 尺寸以 LZF 压缩后为准）");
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
     * stream cap; whole-value paths are bounded by the hard cap.
     */
    static SampleClass classifySample(String type, Long memoryBytes, long maxRestoreBytes, long hardCapBytes,
            long streamHardCapBytes) {
        if (type == null || "none".equals(type) || memoryBytes == null)
            return SampleClass.SKIP;
        if (!SAMPLED_TYPES.contains(type))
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

    private void commandHistoryRisk(List<Map<String, Object>> checks, WorkerSyncTask task) {
        try {
            WorkerClusterView sourceCluster = clusters.get(task.sourceClusterId());
            WorkerClusterView targetCluster = clusters.get(task.targetClusterId());
            SyncCommandPolicy policy = commandPolicy(task);
            Map<String, Long> stats = sourceCommandStats(task, sourceCluster.mode());
            List<Map<String, Object>> risks = stats.entrySet().stream()
                    .map(entry -> Map.entry(entry,
                            SyncCommandCapabilities.classify(entry.getKey().split(" ", 2)[0],
                                    targetCluster.mode() == WorkerClusterMode.CLUSTER, policy)))
                    .filter(entry -> entry.getValue().currentlyBlocked())
                    .sorted(Comparator.<Map.Entry<Map.Entry<String, Long>, SyncCommandCapability>>comparingLong(
                            entry -> entry.getKey().getValue()).reversed())
                    .limit(50)
                    .map(entry -> Map.<String, Object>of(
                            "command", entry.getKey().getKey(),
                            "calls", entry.getKey().getValue(),
                            "category", entry.getValue().category(),
                            "reason", entry.getValue().reason()))
                    .toList();
            if (risks.isEmpty()) {
                checks.add(Map.of("name", "SOURCE_COMMAND_HISTORY", "status", "PASSED",
                        "message", "INFO commandstats 中未发现已知的阻塞命令"));
            } else {
                checks.add(Map.of("name", "SOURCE_COMMAND_HISTORY", "status", "WARNING",
                        "message", "源端历史统计中存在可能阻塞同步的命令；历史调用不代表同步期间一定发生",
                        "risks", risks));
            }
        } catch (Exception error) {
            checks.add(Map.of("name", "SOURCE_COMMAND_HISTORY", "status", "WARNING",
                    "message", "无法读取 INFO commandstats，不影响预检查通过：" + safe(error.getMessage())));
        }
    }

    private Map<String, Long> sourceCommandStats(WorkerSyncTask task, WorkerClusterMode mode) throws Exception {
        Map<String, Long> aggregated = new LinkedHashMap<>();
        try (WorkerRedisConnectionProfile profile = profiles.get(task.sourceClusterId())) {
            if (mode == WorkerClusterMode.CLUSTER) {
                Set<RedisEndpoint> masters = new LinkedHashSet<>();
                for (RedisDataEndpointResolver.ClusterMaster master : endpoints.resolveClusterMasters(profile))
                    masters.add(master.endpoint());
                for (RedisEndpoint master : masters) {
                    try (TargetCommandSession source = TargetCommandSession.clusterSlot(profile, master, task.id(),
                            java.time.Duration.ofSeconds(10), socketTimeout, "precheck-source", 0)) {
                        source.commandStats().forEach((command, calls) -> aggregated.merge(command, calls, Long::sum));
                    }
                }
            } else {
                try (TargetCommandSession source = new TargetCommandSession(profile,
                        endpoints.resolvePrimary(profile), task.sourceDb(), task.id(),
                        java.time.Duration.ofSeconds(10), socketTimeout)) {
                    aggregated.putAll(source.commandStats());
                }
            }
        }
        return aggregated;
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
