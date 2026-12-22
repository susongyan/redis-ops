package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterView;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.persistence.WorkerTopologyPort;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

/** DOWNGRADE_RISK of the precheck (ADR-042 §2), from the same history read as SOURCE_COMMAND_HISTORY. */
class SyncPrecheckDowngradeRiskTest {
    @TempDir
    Path data;

    private final WorkerAssetReadPort clusters = mock(WorkerAssetReadPort.class);
    private final WorkerTopologyPort topology = mock(WorkerTopologyPort.class);
    private final WorkerSyncExecutionPort execution = mock(WorkerSyncExecutionPort.class);
    private final RedisDataEndpointResolver endpoints = mock(RedisDataEndpointResolver.class);
    /** Closed local ports: every check that opens a session fails at once instead of hanging. */
    private final RedisEndpoint source = new RedisEndpoint("127.0.0.1", 1), target = new RedisEndpoint("127.0.0.1", 2);
    /** The source's INFO commandstats, per command name. */
    private final Map<String, Long> history = new LinkedHashMap<>();
    private Exception failure;

    /** Standalone source and target of the given versions, the downgrade switch on. */
    private SyncPrecheckExecutor fixture(String sourceVersion, String targetVersion) throws Exception {
        when(clusters.get(1L)).thenReturn(
                new WorkerClusterView(1, "source", WorkerClusterMode.STANDALONE, sourceVersion, "source",
                        WorkerClusterStatus.ACTIVE));
        when(clusters.get(2L)).thenReturn(
                new WorkerClusterView(2, "target", WorkerClusterMode.STANDALONE, targetVersion, "target",
                        WorkerClusterStatus.ACTIVE));
        doAnswer(call -> ((WorkerRedisConnectionProfile) call.getArgument(0)).clusterId() == 1 ? source : target)
                .when(endpoints).resolvePrimary(any());
        doReturn(sourceVersion).when(endpoints).readServerVersion(any(), eq(source));
        doReturn(targetVersion).when(endpoints).readServerVersion(any(), eq(target));
        return new SyncPrecheckExecutor(clusters, id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + (1 + id)), null, null, "NONE", null), topology,
                null, execution, new ObjectMapper(), endpoints,
                new SplitKeySettingsConfig(0, 0, 128, 4 * 1024 * 1024L, 0, 0, "FAIL", 5000), data, 1024, 30000,
                true, new MemoryInboxConfig(0, MemoryInboxSettings.DEFAULT_SWITCH_BYTES,
                        MemoryInboxSettings.DEFAULT_PARK_MILLIS)) {
            @Override
            SourceCommands readSourceCommands(WorkerSyncTask task, Masters masters) throws Exception {
                if (failure != null)
                    throw failure;
                return new SourceCommands(Map.copyOf(history), STATIC_REPLICATING_COMMANDS, false, null);
            }

            @Override
            List<String> functionLibraries(WorkerRedisConnectionProfile profile, RedisEndpoint node, int database,
                    long taskId) {
                return List.of();
            }
        };
    }

    private static WorkerSyncTask task() {
        Instant now = Instant.now();
        return new WorkerSyncTask(1L, "SYNC", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{\"policyVersion\":\"v3\"}",
                "PRESERVE", 50000, 100000000, 1048576, 4, 8, 8, "SPOOL", "START", true, "test", null, "epoch", null,
                null, 0,
                now, now, null);
    }

    private static SyncPrecheckExecutor.VersionVerdict downgrade(String source, String target) {
        return new SyncPrecheckExecutor.VersionVerdict("", false, true, source, target);
    }

    @Test
    void risksAreSortedByCallsAndThenByName() {
        var risks = SyncPrecheckExecutor.downgradeRisks(Map.of("SET", 9L, "INCRBYFLOAT", 5L, "LPOP", 9L, "EXPIRE", 99L),
                "7.0.10", "5.0.7");
        assertEquals(List.of("EXPIRE|99", "LPOP|9", "SET|9", "INCRBYFLOAT|5"), risks.stream()
                .map(risk -> risk.get("command") + "|" + risk.get("calls")).toList());
        assertEquals(List.of("calls", "category", "command", "reason"),
                risks.get(0).keySet().stream().sorted().toList());
        assertEquals("DOWNGRADE_TARGET_REFUSES", risks.get(0).get("category"));
        assertEquals("带 NX / XX / GT / LT 的传播成 PEXPIREAT k <毫秒> <条件>（条件 7.0 起）",
                risks.get(0).get("reason"));
        assertEquals("带个数的 LPOP k n（6.2 起）", risks.get(1).get("reason"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void aConditionalExpireIsARiskOnlyWhenTheSourceIs70OrLater() throws Exception {
        // 7.0 keeps the NX / XX / GT / LT of an EXPIRE when it propagates it as PEXPIREAT; a 6.2
        // target takes PEXPIREAT with exactly three arguments, so it is refused (ADR-042 §2, the
        // row restored on 2026-12-08). A 6.2 source has no such option to leave in its stream.
        String reason = "带 NX / XX / GT / LT 的传播成 PEXPIREAT k <毫秒> <条件>（条件 7.0 起）";
        history.put("EXPIRE", 99L);
        List<Map<String, Object>> checks = new ArrayList<>();
        var executor = fixture("7.0.10", "6.2.24");
        executor.downgradeRisk(checks, downgrade("7.0.10", "6.2.24"), executor.sourceCommands(task()));
        assertEquals("WARNING", checks.get(0).get("status"));
        assertEquals("源端历史统计里的 1 种写入，目标端 6.2.24 不认识 7.0.10 传播出来的形式（见下；A 类纯语法改写与兼容 RESTORE 重编码已自动处理，"
                + "此处仅列仍会阻塞的形态）；同步期间再来一条，任务就 BLOCKED，不能跳过，只能停写后重新全量。"
                + "降级迁移建议在源端停写（只读窗口）之后做，全量追平后直接切换；历史调用不代表同步期间一定发生",
                checks.get(0).get("message"));
        var risks = (List<Map<String, Object>>) checks.get(0).get("risks");
        assertEquals(List.of("EXPIRE|99|" + reason), risks.stream()
                .map(risk -> risk.get("command") + "|" + risk.get("calls") + "|" + risk.get("reason")).toList());
        checks = new ArrayList<>();
        executor = fixture("6.2.24", "5.0.7");
        executor.downgradeRisk(checks, downgrade("6.2.24", "5.0.7"), executor.sourceCommands(task()));
        assertEquals(Map.of("name", "DOWNGRADE_RISK", "status", "PASSED", "message",
                "源端历史统计里没有目标端 5.0.7 不认识且未自动改写的写入（按命令名看，分不出参数）；"
                        + "仅纯语法 / 负载重编码的 A 类命令已自动改写，增量阶段出现带条件的 EXPIRE、KEEPTTL、非 RIGHT LEFT 的 LMOVE 等仍会阻塞；"
                        + "历史调用不代表同步期间一定发生"),
                checks.get(0));
    }

    @Test
    @SuppressWarnings("unchecked")
    void anoackReadOfAStreamIsARiskOnlyWhenTheSourceIs62OrLater() throws Exception {
        // Since 6.2 a master propagates XGROUP CREATECONSUMER for an XREADGROUP ... NOACK that meets a
        // new consumer, since 7.0 XGROUP SETID key group id ENTRIESREAD n when such a read delivers a
        // new entry, and a target before 6.2 refuses both (ADR-042 §2, the three stream rows added on
        // 2026-12-08). Since 7.0 INFO commandstats splits container commands by subcommand
        // ("XGROUP CREATE", "XGROUP CREATECONSUMER", "XGROUP DELCONSUMER"), never emitting bare
        // "XGROUP"; DELCONSUMER stays out. XSETID below 7.0 takes exactly three arguments. A 6.0 source
        // has none of those forms.
        history.putAll(Map.of("XREADGROUP", 7L, "XGROUP CREATE", 4L, "XGROUP DELCONSUMER", 3L, "XSETID", 2L));
        List<Map<String, Object>> checks = new ArrayList<>();
        var executor = fixture("7.0.10", "5.0.7");
        executor.downgradeRisk(checks, downgrade("7.0.10", "5.0.7"), executor.sourceCommands(task()));
        assertEquals("WARNING", checks.get(0).get("status"));
        assertEquals("源端历史统计里的 3 种写入，目标端 5.0.7 不认识 7.0.10 传播出来的形式（见下；A 类纯语法改写与兼容 RESTORE 重编码已自动处理，"
                + "此处仅列仍会阻塞的形态）；同步期间再来一条，任务就 BLOCKED，不能跳过，只能停写后重新全量。"
                + "降级迁移建议在源端停写（只读窗口）之后做，全量追平后直接切换；历史调用不代表同步期间一定发生",
                checks.get(0).get("message"));
        var risks = (List<Map<String, Object>>) checks.get(0).get("risks");
        assertEquals(List.of("XREADGROUP|7|XGROUP CREATECONSUMER 原样传播（6.2 起；带 NOACK 的 XREADGROUP 遇到新消费者，"
                + "或应用直接写），目标端回 unknown subcommand；CREATE / SETID 带 ENTRIESREAD 的原样传播（7.0 起；"
                + "带 NOACK 的 XREADGROUP 读到新条目、带 LASTID 的 XCLAIM 没认领到条目时源端自己传播，或应用直接写），"
                + "目标端回 unknown subcommand",
                "XGROUP CREATE|4|CREATE / SETID 带 ENTRIESREAD 的原样传播（7.0 起；带 NOACK 的 XREADGROUP 读到新条目、"
                        + "带 LASTID 的 XCLAIM 没认领到条目时源端自己传播，或应用直接写），目标端回 unknown subcommand",
                "XSETID|2|带 ENTRIESADDED / MAXDELETEDID 的原样传播（7.0 起），参数个数错误"),
                risks.stream().map(risk -> risk.get("command") + "|" + risk.get("calls") + "|" + risk.get("reason"))
                        .toList());
        checks = new ArrayList<>();
        executor = fixture("6.0.20", "5.0.7");
        executor.downgradeRisk(checks, downgrade("6.0.20", "5.0.7"), executor.sourceCommands(task()));
        assertEquals(Map.of("name", "DOWNGRADE_RISK", "status", "PASSED", "message",
                "源端历史统计里没有目标端 5.0.7 不认识且未自动改写的写入（按命令名看，分不出参数）；"
                        + "仅纯语法 / 负载重编码的 A 类命令已自动改写，增量阶段出现带条件的 EXPIRE、KEEPTTL、非 RIGHT LEFT 的 LMOVE 等仍会阻塞；"
                        + "历史调用不代表同步期间一定发生"),
                checks.get(0));
    }

    @Test
    @SuppressWarnings("unchecked")
    void aDowngradeListsEveryRefusedWriteWithTheVersions() throws Exception {
        history.putAll(Map.of("INCRBYFLOAT", 5L, "SETEX", 11L, "SET", 9L, "GET", 3L));
        var executor = fixture("7.0.10", "5.0.7");
        List<Map<String, Object>> checks = new ArrayList<>();
        executor.downgradeRisk(checks, downgrade("7.0.10", "5.0.7"), executor.sourceCommands(task()));
        assertEquals(1, checks.size());
        var entry = checks.get(0);
        assertEquals("DOWNGRADE_RISK", entry.get("name"));
        assertEquals("WARNING", entry.get("status"));
        assertEquals("源端历史统计里的 2 种写入，目标端 5.0.7 不认识 7.0.10 传播出来的形式（见下；A 类纯语法改写与兼容 RESTORE 重编码已自动处理，"
                + "此处仅列仍会阻塞的形态）；同步期间再来一条，任务就 BLOCKED，不能跳过，只能停写后重新全量。"
                + "降级迁移建议在源端停写（只读窗口）之后做，全量追平后直接切换；历史调用不代表同步期间一定发生",
                entry.get("message"));
        var risks = (List<Map<String, Object>>) entry.get("risks");
        assertEquals(List.of("SET|9|带 KEEPTTL 的 SET k v KEEPTTL 原样传播（KEEPTTL 6.0 起）",
                "INCRBYFLOAT|5|传播成 SET k <新值> KEEPTTL（KEEPTTL 6.0 起）"),
                risks.stream().map(risk -> risk.get("command") + "|" + risk.get("calls") + "|" + risk.get("reason"))
                        .toList());
    }

    @Test
    void nothingRefusedIsPassedButStillWarnsAboutTheArgumentsItCannotSee() throws Exception {
        history.put("SETEX", 3L);
        var executor = fixture("7.0.10", "6.0.20");
        List<Map<String, Object>> checks = new ArrayList<>();
        executor.downgradeRisk(checks, downgrade("7.0.10", "6.0.20"), executor.sourceCommands(task()));
        assertEquals(Map.of("name", "DOWNGRADE_RISK", "status", "PASSED", "message",
                "源端历史统计里没有目标端 6.0.20 不认识且未自动改写的写入（按命令名看，分不出参数）；"
                        + "仅纯语法 / 负载重编码的 A 类命令已自动改写，增量阶段出现带条件的 EXPIRE、KEEPTTL、非 RIGHT LEFT 的 LMOVE 等仍会阻塞；"
                        + "历史调用不代表同步期间一定发生"),
                checks.get(0));
    }

    @Test
    void noDowngradeMeansNoEntry() throws Exception {
        var executor = fixture("7.0.10", "7.0.10");
        history.put("SETEX", 5L);
        List<Map<String, Object>> checks = new ArrayList<>();
        executor.downgradeRisk(checks, SyncPrecheckExecutor.VersionVerdict.FAILED, executor.sourceCommands(task()));
        executor.downgradeRisk(checks, new SyncPrecheckExecutor.VersionVerdict("", false, false, "5.0.14", "7.0.10"),
                executor.sourceCommands(task()));
        assertTrue(checks.isEmpty());
    }

    @Test
    void anUnreadableHistoryWarnsBothChecksAndFailsNeither() throws Exception {
        history.put("SETEX", 5L);
        failure = new java.io.IOException("Connection reset");
        var executor = fixture("7.0.10", "5.0.7");
        List<Map<String, Object>> checks = new ArrayList<>();
        var commands = executor.sourceCommands(task());
        executor.commandHistoryRisk(checks, task(), commands);
        executor.downgradeRisk(checks, downgrade("7.0.10", "5.0.7"), commands);
        assertEquals(List.of("SOURCE_COMMAND_HISTORY", "DOWNGRADE_RISK"),
                checks.stream().map(check -> check.get("name")).toList());
        for (var check : checks) {
            assertEquals("WARNING", check.get("status"));
            assertEquals("无法读取 INFO commandstats，不影响预检查通过：Connection reset", check.get("message"));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void theReportCarriesTheEntryRightAfterTheCommandHistory() throws Exception {
        history.put("INCRBYFLOAT", 5L);
        when(execution.savePrecheck(any())).thenAnswer(call -> call.getArgument(0));
        var json = new ObjectMapper();
        var report = json.readValue(fixture("7.0.10", "5.0.7").execute(task()).reportJson(),
                new TypeReference<Map<String, Object>>() {
                });
        var checks = (List<Map<String, Object>>) report.get("checks");
        assertEquals(List.of("DISTINCT_CLUSTERS", "SOURCE_ASSET", "TARGET_ASSET", "VERSION_COMPATIBILITY",
                "DATABASE_MAPPING", "RUNNER_TOPOLOGY", "COMMAND_POLICY", "SOURCE_CONNECTION", "TARGET_CONNECTION",
                "RESERVED_NAMESPACE", "TARGET_RESET_MODE", "WORKER_SPOOL_STORAGE", "SOURCE_COMMAND_HISTORY",
                "DOWNGRADE_RISK", "TARGET_DATA_POLICY", "TARGET_BULK_LIMIT", "SOURCE_KEY_SAMPLE"),
                checks.stream().map(check -> check.get("name")).toList());
        assertEquals("INFO server: source=[7.0.10] -> target=[5.0.7]（降级迁移：全量按目标端版本重编码，"
                + "增量阶段的风险见 DOWNGRADE_RISK）", checks.get(3).get("message"));
        var risk = checks.get(13);
        assertEquals("WARNING", risk.get("status"));
        var risks = (List<Map<String, Object>>) risk.get("risks");
        assertEquals("INCRBYFLOAT", risks.get(0).get("command"));
        assertEquals(5, ((Number) risks.get(0).get("calls")).intValue());
        // The entry never flips the verdict: only the check that opens a session to a closed port fails.
        assertEquals(List.of("RESERVED_NAMESPACE"),
                checks.stream().filter(check -> "FAILED".equals(check.get("status")))
                        .map(check -> check.get("name")).toList());
        assertEquals(false, report.get("passed"));
    }

    @Test
    void logsOnlyStageDurationsEvenWhenChecksFailOrWarn() throws Exception {
        failure = new IllegalStateException("private probe details");
        when(execution.savePrecheck(any())).thenAnswer(call -> call.getArgument(0));
        Logger logger = (Logger) LoggerFactory.getLogger(SyncPrecheckExecutor.class);
        var messages = new ListAppender<ILoggingEvent>();
        messages.start();
        logger.addAppender(messages);
        try {
            var report = fixture("7.0.10", "5.0.7").execute(task());
            assertEquals("FAILED", report.status());
            var payload = new ObjectMapper().readTree(report.reportJson());
            assertEquals(2, payload.size());
            assertFalse(payload.get("passed").asBoolean());
            List<String> stages = new ArrayList<>();
            for (var check : payload.get("checks")) {
                stages.add(check.get("name").asText() + "=<ms>");
                assertFalse(check.has("durationMs"));
            }
            assertTrue(stages.contains("RESERVED_NAMESPACE=<ms>"));
            assertTrue(stages.contains("DOWNGRADE_RISK=<ms>"));
            assertFalse(stages.contains("SOURCE_REPLICATION_BUFFER=<ms>"));
            assertEquals(1, messages.list.size());
            String line = messages.list.get(0).getFormattedMessage();
            assertEquals("Sync task 1 precheck passed=false totalMs=<ms> checksMs={"
                    + String.join(", ", stages) + "}", line.replaceAll("=[0-9]+", "=<ms>"));
        } finally {
            logger.detachAppender(messages);
            messages.stop();
        }
    }
}
