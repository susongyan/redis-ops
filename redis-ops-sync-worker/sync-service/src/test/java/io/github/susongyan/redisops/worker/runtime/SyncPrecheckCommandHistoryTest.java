package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterView;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.persistence.WorkerTopologyPort;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * ADR-044 §5: live {@code COMMAND} parsing, read-only filtering, propagation-name mapping, and
 * static fallback for {@code SOURCE_COMMAND_HISTORY}.
 */
class SyncPrecheckCommandHistoryTest {
    @TempDir
    Path data;

    private final WorkerAssetReadPort clusters = mock(WorkerAssetReadPort.class);

    private SyncPrecheckExecutor executor(WorkerClusterMode targetMode) {
        when(clusters.get(1L)).thenReturn(
                new WorkerClusterView(1, "source", WorkerClusterMode.STANDALONE, "7.0.10", "source",
                        WorkerClusterStatus.ACTIVE));
        when(clusters.get(2L)).thenReturn(
                new WorkerClusterView(2, "target", targetMode, "7.0.10", "target", WorkerClusterStatus.ACTIVE));
        return new SyncPrecheckExecutor(clusters, id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:1"), null, null, "NONE", null),
                mock(WorkerTopologyPort.class), null, mock(WorkerSyncExecutionPort.class), new ObjectMapper(),
                mock(RedisDataEndpointResolver.class),
                new SplitKeySettingsConfig(0, 0, 128, 4 * 1024 * 1024L, 0, 0, "FAIL", 5000), data, 1024, 300000,
                true, new MemoryInboxConfig(0, MemoryInboxSettings.DEFAULT_SWITCH_BYTES,
                        MemoryInboxSettings.DEFAULT_PARK_MILLIS));
    }

    private static WorkerSyncTask task(String policyJson) {
        Instant now = Instant.now();
        return new WorkerSyncTask(1L, "SYNC", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", policyJson,
                "PRESERVE", 50000, 100000000, 1048576, 4, 8, 8, "SPOOL", "START", true, "test", null, "epoch", null,
                null, 0,
                now, now, null);
    }

    @Test
    void parseReplicatingCommandsWalksSubcommandsAndExcludesReadonly() throws Exception {
        RespValue reply = array(
                cmdInfo6("get", List.of("readonly", "fast")),
                cmdInfo6("set", List.of("write", "denyoom")),
                cmdInfo6("pfcount", List.of("readonly", "may_replicate")),
                cmdInfo6("eval_ro", List.of("noscript", "readonly")),
                cmdInfo6("fcall_ro", List.of("noscript", "readonly")),
                cmdInfo6("publish", List.of("pubsub", "loading", "stale", "fast", "may_replicate")),
                cmdInfo6("spublish", List.of("pubsub", "loading", "stale", "fast", "may_replicate")),
                cmdInfo6("json.set", List.of("write", "denyoom")),
                cmdInfo6("json.get", List.of("readonly")),
                cmdInfo10("function", List.of(), List.of(
                        cmdInfo10("function|load", List.of("noscript", "write", "denyoom"), List.of()),
                        cmdInfo10("function|delete", List.of("write"), List.of()),
                        cmdInfo10("function|list", List.of("noscript"), List.of()),
                        cmdInfo10("function|dump", List.of("noscript"), List.of()),
                        cmdInfo10("function|help", List.of(), List.of()))),
                cmdInfo10("xgroup", List.of(), List.of(
                        cmdInfo10("xgroup|create", List.of("write"), List.of()),
                        cmdInfo10("xgroup|help", List.of(), List.of()))));

        Set<String> parsed = TargetCommandSession.parseReplicatingCommands(reply);
        assertEquals(Set.of("SET", "PUBLISH", "SPUBLISH", "JSON.SET", "FUNCTION LOAD", "FUNCTION DELETE",
                "XGROUP CREATE"), parsed);
    }

    @Test
    void readOnlyProbeAndMappedSupportedCommandsProduceNoRisksUnderV3() {
        var executor = executor(WorkerClusterMode.STANDALONE);
        Map<String, Long> calls = new LinkedHashMap<>();
        // Read-only / admin / probe commands that used to flood SOURCE_COMMAND_HISTORY.
        for (String ro : List.of("GET", "MGET", "TYPE", "PTTL", "DUMP", "INFO", "PING", "SCAN",
                "CLUSTER SLOTS", "CLUSTER NODES", "FUNCTION LIST", "SLOWLOG LEN", "HELLO",
                "CONFIG RESETSTAT", "EVAL_RO", "EVALSHA_RO", "FCALL_RO", "PFCOUNT", "SORT_RO",
                "GEORADIUS_RO", "BITFIELD_RO", "XREAD", "XINFO GROUPS", "JSON.GET"))
            calls.put(ro, 100L);
        // Supported writes including newly mapped & newly added ADR-044 commands.
        for (String ok : List.of("SET", "SETRANGE", "ZPOPMIN", "ZPOPMAX", "LPUSHX", "RPUSHX", "XCLAIM",
                "ZRANGESTORE", "GEOSEARCHSTORE", "GEORADIUS", "GEORADIUSBYMEMBER", "PUBLISH", "FUNCTION LOAD",
                "BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX", "ZMPOP", "BZMPOP", "LMPOP", "BLMPOP", "BLMOVE",
                "BRPOPLPUSH", "GEOADD", "GETSET", "SETEX", "PSETEX", "INCRBYFLOAT", "GETDEL", "DELEX",
                "MIGRATE", "GETEX", "HINCRBYFLOAT", "SPOP", "HGETDEL", "HEXPIRE", "HEXPIREAT", "HPEXPIRE",
                "HGETEX", "HPEXPIREAT", "HPERSIST", "HSETEX", "XDELEX", "XACKDEL", "XREADGROUP", "XAUTOCLAIM",
                "XGROUP", "XGROUP CREATE", "XGROUP SETID", "XGROUP DESTROY", "XGROUP CREATECONSUMER",
                "XGROUP DELCONSUMER", "MULTI", "EXEC"))
            calls.put(ok, 10L);

        var source = new SyncPrecheckExecutor.SourceCommands(calls, SyncPrecheckExecutor.STATIC_REPLICATING_COMMANDS,
                false, null);
        List<Map<String, Object>> checks = new ArrayList<>();
        executor.commandHistoryRisk(checks, task("{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}"), source);
        assertEquals(1, checks.size());
        assertEquals("PASSED", checks.get(0).get("status"), checks.get(0).toString());
        assertEquals("INFO commandstats 中未发现已知的阻塞命令", checks.get(0).get("message"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void genuineBlockedWritesModuleWritesAndPolicyOverridesSurfaceClearly() {
        var executor = executor(WorkerClusterMode.CLUSTER);
        Map<String, Long> calls = new LinkedHashMap<>();
        calls.put("GET", 9999L);
        calls.put("FUNCTION LIST", 500L);
        calls.put("FUNCTION LOAD", 12L);
        calls.put("FUNCTION DELETE", 4L);
        calls.put("FCALL", 30L);
        calls.put("SPUBLISH", 25L);
        calls.put("SFLUSH", 1L);
        calls.put("MSETEX", 3L);
        calls.put("JSON.SET", 40L);
        calls.put("JSON.GET", 80L);
        calls.put("SETEX", 50L);

        var liveReplicating = new java.util.HashSet<>(SyncPrecheckExecutor.STATIC_REPLICATING_COMMANDS);
        liveReplicating.add("JSON.SET");
        var source = new SyncPrecheckExecutor.SourceCommands(calls, Set.copyOf(liveReplicating), false, null);

        List<Map<String, Object>> checks = new ArrayList<>();
        // Policy blocks SET (catches SETEX via propagation mapping) and FUNCTION (catches FUNCTION LOAD).
        executor.commandHistoryRisk(checks,
                task("{\"policyVersion\":\"v3\",\"allowSafeSplit\":true,"
                        + "\"additionalBlockedCommands\":[\"SET\",\"FUNCTION\"]}"),
                source);
        assertEquals("WARNING", checks.get(0).get("status"));
        assertEquals("源端历史统计中存在可能阻塞同步的命令；历史调用不代表同步期间一定发生",
                checks.get(0).get("message"));
        var risks = (List<Map<String, Object>>) checks.get(0).get("risks");
        assertEquals(List.of("SETEX|50|POLICY_BLOCKED", "JSON.SET|40|UNKNOWN_BLOCKED", "FCALL|30|HARD_BLOCKED",
                "SPUBLISH|25|UNKNOWN_BLOCKED", "FUNCTION LOAD|12|POLICY_BLOCKED",
                "FUNCTION DELETE|4|HARD_BLOCKED", "MSETEX|3|HARD_BLOCKED", "SFLUSH|1|HARD_BLOCKED"),
                risks.stream().map(r -> r.get("command") + "|" + r.get("calls") + "|" + r.get("category")).toList());
    }

    @Test
    @SuppressWarnings("unchecked")
    void v1PolicyFlagsMappedMultiKeyAndSplitCommandsWhileFallbackNotesOmittedModules() {
        var executor = executor(WorkerClusterMode.STANDALONE);
        Map<String, Long> calls = new LinkedHashMap<>();
        calls.put("GET", 100L);
        calls.put("BRPOPLPUSH", 15L);
        calls.put("MIGRATE", 7L);
        calls.put("JSON.SET", 50L); // not in static list when COMMAND is unavailable

        // Static fallback active (COMMAND failed)
        var source = new SyncPrecheckExecutor.SourceCommands(calls, Set.of(), true, null);
        List<Map<String, Object>> checks = new ArrayList<>();
        executor.commandHistoryRisk(checks, task("{\"policyVersion\":\"v1\",\"allowSafeSplit\":false}"), source);
        assertEquals("WARNING", checks.get(0).get("status"));
        String message = (String) checks.get(0).get("message");
        assertTrue(message.contains("已退回内置 Redis 5.0-8.4 写/复制命令静态清单，未覆盖第三方模块写命令"), message);
        var risks = (List<Map<String, Object>>) checks.get(0).get("risks");
        assertEquals(List.of("BRPOPLPUSH|15|HARD_BLOCKED", "MIGRATE|7|POLICY_BLOCKED"),
                risks.stream().map(r -> r.get("command") + "|" + r.get("calls") + "|" + r.get("category")).toList());

        // Fallback notice also appears on PASSED.
        List<Map<String, Object>> passed = new ArrayList<>();
        executor.commandHistoryRisk(passed, task("{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}"),
                new SyncPrecheckExecutor.SourceCommands(Map.of("GET", 10L, "SET", 5L), Set.of(), true, null));
        assertEquals("PASSED", passed.get(0).get("status"));
        assertTrue(((String) passed.get(0).get("message")).contains("已退回内置 Redis 5.0-8.4 写/复制命令静态清单"));
    }

    @Test
    void adr044ScriptCacheMaintenanceInTheHistoryIsNotARisk() {
        var executor = executor(WorkerClusterMode.CLUSTER);
        Map<String, Long> calls = new LinkedHashMap<>();
        calls.put("SCRIPT LOAD", 4000L);
        calls.put("SCRIPT FLUSH", 12L);
        calls.put("SCRIPT EXISTS", 90000L);
        calls.put("SET", 10L);
        // Live COMMAND that flags script|load / script|flush as replicating, then the static fallback,
        // which never listed SCRIPT.
        var live = new java.util.HashSet<>(SyncPrecheckExecutor.STATIC_REPLICATING_COMMANDS);
        live.addAll(List.of("SCRIPT LOAD", "SCRIPT FLUSH"));
        List<Map<String, Object>> checks = new ArrayList<>();
        for (var replicating : List.of(Set.copyOf(live), Set.<String>of()))
            executor.commandHistoryRisk(checks, task("{\"policyVersion\":\"v3\",\"allowSafeSplit\":true}"),
                    new SyncPrecheckExecutor.SourceCommands(calls, replicating, replicating.isEmpty(), null));
        assertEquals(2, checks.size());
        checks.forEach(check -> assertEquals("PASSED", check.get("status"), check.toString()));
    }

    private static RespValue.Array cmdInfo6(String name, List<String> flags) {
        return array(bulk(name), new RespValue.IntegerValue(2),
                array(flags.stream().map(RespValue.Simple::new).toArray(RespValue[]::new)),
                new RespValue.IntegerValue(1), new RespValue.IntegerValue(1), new RespValue.IntegerValue(1));
    }

    private static RespValue.Array cmdInfo10(String name, List<String> flags, List<RespValue> subcommands) {
        return array(bulk(name), new RespValue.IntegerValue(-2),
                array(flags.stream().map(RespValue.Simple::new).toArray(RespValue[]::new)),
                new RespValue.IntegerValue(0), new RespValue.IntegerValue(0), new RespValue.IntegerValue(0),
                array(), array(), array(), array(subcommands.toArray(RespValue[]::new)));
    }

    private static RespValue.Array array(RespValue... values) {
        return new RespValue.Array(List.of(values));
    }

    private static RespValue.Bulk bulk(String value) {
        return new RespValue.Bulk(value.getBytes(StandardCharsets.UTF_8));
    }
}
