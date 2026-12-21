package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.InvocationTargetException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.mockito.Mockito;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.lettuce.core.RedisClient;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterStatus;
import io.github.susongyan.redisops.worker.domain.WorkerClusterView;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort;
import java.time.Duration;
import java.util.Set;

/**
 * Live P3 precheck sampling against the scratch fixture on 6390/6391 (start with
 * REDIS_SYNC_IT=true; never point this at a business instance — the test flushes the source db).
 * Module types cannot be planted without a real module, so their classification stays unit-tested;
 * the deterministic live findings are the over-hard-cap key and, on a downgrade, the stream.
 */
@EnabledIfEnvironmentVariable(named = "REDIS_SYNC_IT", matches = "true")
class SyncPrecheckSamplingRedisTest {
    private final WorkerAssetReadPort assets = Mockito.mock(WorkerAssetReadPort.class);

    private SyncPrecheckExecutor executor(long maxRestoreBytes, long hardCapBytes) throws Exception {
        var split = new SplitKeySettingsConfig(maxRestoreBytes, 4096, 8, 4 * 1024 * 1024L, hardCapBytes, 0,
                "FAIL", 5000);
        WorkerRedisConnectionProfilePort profiles = id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:1"), null, null, "NONE", null);
        var endpoints = Mockito.mock(RedisDataEndpointResolver.class);
        Mockito.when(endpoints.resolvePrimary(Mockito.any())).thenAnswer(call -> {
            var profile = (WorkerRedisConnectionProfile) call.getArgument(0);
            return new RedisEndpoint("127.0.0.1", (int) (profile.clusterId() == 1 ? 6390 : 6391));
        });
        return new SyncPrecheckExecutor(assets, profiles, null, null, null, new ObjectMapper(), endpoints,
                split, Path.of("data"), 1024, 300000, false,
                new MemoryInboxConfig(0, MemoryInboxSettings.DEFAULT_SWITCH_BYTES,
                        MemoryInboxSettings.DEFAULT_PARK_MILLIS));
    }

    private static WorkerSyncTask task() {
        Instant now = Instant.now();
        return new WorkerSyncTask(1L, "SYNC", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]",
                "{\"allowSafeSplit\":true}", "PRESERVE", 50000, 100000000, 1048576, 4, 8, 8, "SPOOL", "START", true,
                "test", null, "epoch", null, null, 0, now, now, null);
    }

    private static SyncPrecheckExecutor.VersionVerdict versions(boolean downgrade, String source,
            String target) {
        return new SyncPrecheckExecutor.VersionVerdict("", false, downgrade, source, target);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> sampleEntry(SyncPrecheckExecutor executor,
            SyncPrecheckExecutor.VersionVerdict version) throws Exception {
        List<Map<String, Object>> checks = new ArrayList<>();
        var method = SyncPrecheckExecutor.class.getDeclaredMethod("sourceKeySampleRisk", List.class,
                WorkerSyncTask.class, SyncPrecheckExecutor.VersionVerdict.class);
        method.setAccessible(true);
        method.invoke(executor, checks, task(), version);
        return checks.get(0);
    }

    private String bulkLimitMessage(SyncPrecheckExecutor executor) throws Exception {
        var method = SyncPrecheckExecutor.class.getDeclaredMethod("targetBulkLimit", WorkerSyncTask.class);
        method.setAccessible(true);
        return (String) method.invoke(executor, task());
    }

    @Test
    void samplingWarnsOnOversizeKeysAndBulkLimitHoldsOnLiveTarget() throws Exception {
        RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:6390");
        RedisClient targetClient = RedisClient.create("redis://127.0.0.1:6391");
        try (var source = sourceClient.connect(); var ignored = targetClient.connect()) {
            source.sync().flushall();
            source.sync().set("small:str", "ok");
            source.sync().rpush("big:list", "m".repeat(100) + ":0");
            // Incompressible 200KB string: over the 64KB hard cap whatever LZF does.
            var random = new java.util.Random(42);
            var huge = new StringBuilder(200_000);
            String alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
            for (int i = 0; i < 200_000; i++)
                huge.append(alphabet.charAt(random.nextInt(alphabet.length())));
            source.sync().set("huge:str", huge.toString());

            var entry = sampleEntry(executor(8192, 65536), versions(false, "7.0.10", "7.0.10"));
            assertEquals("WARNING", entry.get("status"));
            List<Map<String, Object>> findings = (List<Map<String, Object>>) entry.get("findings");
            assertNotNull(findings);
            assertTrue(findings.stream().anyMatch(finding -> "OVER_HARD_CAP".equals(finding.get("kind"))
                    && "string".equals(finding.get("type"))
                    && ((Number) finding.get("count")).longValue() >= 1),
                    "the over-hard-cap string must surface as a finding: " + findings);
            var sample = (Map<String, Object>) entry.get("sample");
            assertEquals(1, ((Number) sample.get("nodes")).intValue());
            assertTrue(((Number) sample.get("scannedKeys")).longValue() >= 3);
            assertTrue(((Number) sample.get("inScopeKeys")).longValue() >= 3);

            // Live proto-max-bulk-len (Redis default 512MB) comfortably above the 64KB hard cap.
            assertTrue(bulkLimitMessage(executor(8192, 65536)).contains("proto-max-bulk-len min="));

            // A hard cap above the live limit must fail the check (design doc §5.2 invariant).
            var misconfigured = executor(8192, 600L * 1024 * 1024);
            var error = assertThrows(InvocationTargetException.class, () -> bulkLimitMessage(misconfigured));
            assertTrue(error.getCause().getMessage().contains("must stay below"));
        } finally {
            sourceClient.shutdown();
            targetClient.shutdown();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void aStreamIsAFindingThatFailsTheFullSyncOnADowngrade() throws Exception {
        // The version pair is passed in: what matters live is that TYPE reports "stream" for it.
        RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:6390");
        try (var source = sourceClient.connect()) {
            source.sync().flushall();
            source.sync().xadd("events", Map.of("a", "1"));
            source.sync().rpush("plain:list", "x");

            var downgrade = sampleEntry(executor(8192, 65536), versions(true, "7.0.10", "5.0.7"));
            assertEquals("WARNING", downgrade.get("status"));
            var findings = (List<Map<String, Object>>) downgrade.get("findings");
            assertEquals(1, findings.size(), "the list is an ordinary key: " + findings);
            assertEquals("UNSUPPORTED_TYPE", findings.get(0).get("kind"));
            assertEquals("stream", findings.get(0).get("type"));
            assertEquals(1, ((Number) findings.get(0).get("count")).intValue());
            String message = (String) downgrade.get("message");
            assertTrue(message.contains("其中 1 个 stream 不是跳过而是全量失败：源端 7.0.10 写出的 stream 目标端 "
                    + "5.0.7 读不了，worker 不重编码（ADR-041），全量失败时的记录带键名"), message);

            // The same keys towards a target that reads the stream: an ordinary key again.
            var same = sampleEntry(executor(8192, 65536), versions(false, "7.0.10", "7.0.10"));
            assertEquals("PASSED", same.get("status"));
            assertNull(same.get("findings"));
            assertFalse(((String) same.get("message")).contains("stream 不是"), (String) same.get("message"));
        } finally {
            sourceClient.shutdown();
        }
    }

    @Test
    void liveCommandMetadataFiltersReadOnlyHistoryAndIncludesSubcommandWrites() throws Exception {
        var profile = new WorkerRedisConnectionProfile(1L, WorkerClusterMode.STANDALONE,
                List.of("127.0.0.1:6390"), null, null, "NONE", null);
        try (var session = new TargetCommandSession(profile, new RedisEndpoint("127.0.0.1", 6390), 0, 1L,
                Duration.ofSeconds(5), Duration.ofSeconds(10))) {
            Set<String> replicating = session.replicatingCommands();
            assertTrue(replicating.contains("SET"), "SET must be in live replicating commands");
            assertTrue(replicating.contains("SETRANGE"), "SETRANGE must be in live replicating commands");
            assertFalse(replicating.contains("GET"), "GET must be excluded");
            assertFalse(replicating.contains("INFO"), "INFO must be excluded");
            assertFalse(replicating.contains("PFCOUNT"), "PFCOUNT is readonly and must be excluded");
            assertFalse(replicating.contains("FUNCTION LIST"), "FUNCTION LIST must be excluded");
            String version = new RedisDataEndpointResolver(5000).readServerVersion(profile,
                    new RedisEndpoint("127.0.0.1", 6390));
            if (Integer.parseInt(version.substring(0, version.indexOf('.'))) >= 7) {
                assertTrue(replicating.contains("FUNCTION LOAD"), "7.0+ FUNCTION LOAD must be walked");
                assertTrue(replicating.contains("FUNCTION DELETE"), "7.0+ FUNCTION DELETE must be walked");
                assertTrue(replicating.contains("XGROUP CREATE"), "7.0+ XGROUP CREATE must be walked");
                assertFalse(replicating.contains("EVAL_RO"), "7.0+ EVAL_RO must be excluded");
            }
        }

        // End-to-end SOURCE_COMMAND_HISTORY against live 6390 after read-only traffic + supported writes.
        RedisClient sourceClient = RedisClient.create("redis://127.0.0.1:6390");
        try (var source = sourceClient.connect()) {
            source.sync().configResetstat();
            source.sync().set("adr044:k", "hello");
            source.sync().setrange("adr044:k", 0, "H");
            source.sync().get("adr044:k");
            source.sync().type("adr044:k");
            source.sync().pttl("adr044:k");
            source.sync().info("server");

            Mockito.when(assets.get(1L)).thenReturn(new WorkerClusterView(1, "source", WorkerClusterMode.STANDALONE,
                    "7.0.10", "source", WorkerClusterStatus.ACTIVE));
            Mockito.when(assets.get(2L)).thenReturn(new WorkerClusterView(2, "target", WorkerClusterMode.STANDALONE,
                    "7.0.10", "target", WorkerClusterStatus.ACTIVE));
            var exec = executor(8192, 65536);
            var history = exec.sourceCommands(task());
            assertFalse(history.commandMetadataFallback(), "live COMMAND should succeed on scratch Redis");
            List<Map<String, Object>> checks = new ArrayList<>();
            exec.commandHistoryRisk(checks, task(), history);
            assertEquals("PASSED", checks.get(0).get("status"), checks.get(0).toString());
        } finally {
            sourceClient.shutdown();
        }
    }
}
