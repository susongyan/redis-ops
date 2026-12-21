package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerAssetReadPort;

/**
 * Unit coverage of the P3 precheck additions (design doc §5.4): the pure sample classification and
 * the gating of the two new checks. Splitting disabled or sampling off must produce PASSED skip
 * entries without ever opening a Redis connection (the profile lambda points at a dead port).
 */
class SyncPrecheckSampleTest {
    private final WorkerAssetReadPort assets = Mockito.mock(WorkerAssetReadPort.class);
    private final RedisDataEndpointResolver endpoints = Mockito.mock(RedisDataEndpointResolver.class);

    private static final long MAX_RESTORE = 8192;
    private static final long HARD_CAP = 65536;

    private SyncPrecheckExecutor fixture(long maxRestoreBytes, int sampleKeys) {
        var split = new SplitKeySettingsConfig(maxRestoreBytes, 4096, 8, 4 * 1024 * 1024L, HARD_CAP, 0,
                "FAIL", sampleKeys);
        // Dead port: any session open would fail and surface as a WARNING, failing the assertions.
        WorkerRedisConnectionProfilePort profiles = id -> new WorkerRedisConnectionProfile(id,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:1"), null, null, "NONE", null);
        return new SyncPrecheckExecutor(assets, profiles, null, null, null, new ObjectMapper(), endpoints,
                split, Path.of("data"), 1024, 300000, false,
                new MemoryInboxConfig(0, MemoryInboxSettings.DEFAULT_SWITCH_BYTES,
                        MemoryInboxSettings.DEFAULT_PARK_MILLIS));
    }

    private static WorkerSyncTask task(String policyJson) {
        Instant now = Instant.now();
        return new WorkerSyncTask(1L, "SYNC", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.STARTING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", policyJson, "PRESERVE",
                50000, 100000000, 1048576, 4, 8, 8, "SPOOL", "START", true, "test", null, "epoch", null, null, 0,
                now, now, null);
    }

    /** No downgrade: a stream is an ordinary key. */
    private static final SyncPrecheckExecutor.VersionVerdict SAME_VERSION = new SyncPrecheckExecutor.VersionVerdict("",
            false, false, "5.0.14", "7.0.10");

    private static SyncPrecheckExecutor.VersionVerdict downgrade(String source, String target) {
        return new SyncPrecheckExecutor.VersionVerdict("", false, true, source, target);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> sampleEntry(SyncPrecheckExecutor executor, WorkerSyncTask task,
            SyncPrecheckExecutor.VersionVerdict version) throws Exception {
        List<Map<String, Object>> checks = new ArrayList<>();
        var method = SyncPrecheckExecutor.class.getDeclaredMethod("sourceKeySampleRisk", List.class,
                WorkerSyncTask.class, SyncPrecheckExecutor.VersionVerdict.class);
        method.setAccessible(true);
        method.invoke(executor, checks, task, version);
        return checks.get(0);
    }

    private String bulkLimitMessage(SyncPrecheckExecutor executor, WorkerSyncTask task) throws Exception {
        var method = SyncPrecheckExecutor.class.getDeclaredMethod("targetBulkLimit", WorkerSyncTask.class);
        method.setAccessible(true);
        return (String) method.invoke(executor, task);
    }

    @Test
    void samplingSkipsWithoutConnectionsWhenSplittingDisabledByThreshold() throws Exception {
        var entry = sampleEntry(fixture(0, 5000), task("{\"allowSafeSplit\":true}"), SAME_VERSION);
        assertEquals("PASSED", entry.get("status"));
        assertTrue(((String) entry.get("message")).contains("拆分未启用"));
    }

    @Test
    void samplingSkipsWithoutConnectionsWhenPolicyDisallowsSafeSplit() throws Exception {
        // Jackson leaves allowSafeSplit false when absent — same trap the P1 IT hit.
        var entry = sampleEntry(fixture(MAX_RESTORE, 5000), task("{\"policyVersion\":\"v3\"}"),
                SAME_VERSION);
        assertEquals("PASSED", entry.get("status"));
        assertTrue(((String) entry.get("message")).contains("拆分未启用"));
    }

    @Test
    void samplingSkipsWhenDisabledByBudget() throws Exception {
        var entry = sampleEntry(fixture(MAX_RESTORE, 0), task("{\"allowSafeSplit\":true}"), SAME_VERSION);
        assertEquals("PASSED", entry.get("status"));
        assertTrue(((String) entry.get("message")).contains("采样已关闭"));
    }

    @Test
    void bulkLimitCheckSkipsWhenSplittingDisabled() throws Exception {
        var message = bulkLimitMessage(fixture(0, 5000), task("{\"allowSafeSplit\":true}"));
        assertTrue(message.contains("splitting disabled"));
    }

    @Test
    void bulkLimitCheckSkipsWhenPolicyDisallowsSafeSplit() throws Exception {
        var message = bulkLimitMessage(fixture(MAX_RESTORE, 5000), task("{\"policyVersion\":\"v3\"}"));
        assertTrue(message.contains("splitting disabled"));
    }

    @Test
    void classifySampleCoversModuleTypesOverHardCapAndPathEstimates() {
        // Vanished between SCAN and probe.
        assertEquals(SyncPrecheckExecutor.SampleClass.SKIP,
                SyncPrecheckExecutor.classifySample("none", null, MAX_RESTORE, HARD_CAP, 0, false));
        assertEquals(SyncPrecheckExecutor.SampleClass.SKIP,
                SyncPrecheckExecutor.classifySample("string", null, MAX_RESTORE, HARD_CAP, 0, false));
        // Module types surface under their module-defined type name, at any size.
        assertEquals(SyncPrecheckExecutor.SampleClass.UNSUPPORTED_TYPE,
                SyncPrecheckExecutor.classifySample("ReJSON-RL", 100L, MAX_RESTORE, HARD_CAP, 0, false));
        assertEquals(SyncPrecheckExecutor.SampleClass.UNSUPPORTED_TYPE,
                SyncPrecheckExecutor.classifySample("graph", 10 * HARD_CAP, MAX_RESTORE, HARD_CAP, 0, false));
        // Un-splittable types over the hard cap: skipped with an alert at runtime.
        assertEquals(SyncPrecheckExecutor.SampleClass.OVER_HARD_CAP,
                SyncPrecheckExecutor.classifySample("string", HARD_CAP + 1, MAX_RESTORE, HARD_CAP, 0, false));
        // Splittable collections stream element by element: no total bound unless a stream cap is set.
        assertEquals(SyncPrecheckExecutor.SampleClass.SPLIT_PATH,
                SyncPrecheckExecutor.classifySample("hash", 10 * HARD_CAP, MAX_RESTORE, HARD_CAP, 0, false));
        assertEquals(SyncPrecheckExecutor.SampleClass.OVER_HARD_CAP,
                SyncPrecheckExecutor.classifySample("hash", 10 * HARD_CAP, MAX_RESTORE, HARD_CAP, 5 * HARD_CAP, false));
        // Above the split threshold: splittable collections ride the split path.
        assertEquals(SyncPrecheckExecutor.SampleClass.SPLIT_PATH,
                SyncPrecheckExecutor.classifySample("list", MAX_RESTORE + 1, MAX_RESTORE, HARD_CAP, 0, false));
        assertEquals(SyncPrecheckExecutor.SampleClass.SPLIT_PATH,
                SyncPrecheckExecutor.classifySample("zset", MAX_RESTORE * 2, MAX_RESTORE, HARD_CAP, 0, false));
        // Strings and streams are not splittable (P1.5 deferred): fallback RESTORE.
        assertEquals(SyncPrecheckExecutor.SampleClass.FALLBACK_RESTORE,
                SyncPrecheckExecutor.classifySample("string", MAX_RESTORE + 1, MAX_RESTORE, HARD_CAP, 0, false));
        assertEquals(SyncPrecheckExecutor.SampleClass.FALLBACK_RESTORE,
                SyncPrecheckExecutor.classifySample("stream", MAX_RESTORE + 1, MAX_RESTORE, HARD_CAP, 0, false));
        // Ordinary keys stay off every list.
        assertEquals(SyncPrecheckExecutor.SampleClass.SKIP,
                SyncPrecheckExecutor.classifySample("string", 100L, MAX_RESTORE, HARD_CAP, 0, false));
    }

    @Test
    void aStreamIsAFindingOnlyWhenTheTargetCannotLoadIt() {
        // The full sync fails on such a key: it is a finding whatever its size, before the hard cap.
        assertEquals(SyncPrecheckExecutor.SampleClass.UNSUPPORTED_TYPE,
                SyncPrecheckExecutor.classifySample("stream", 100L, MAX_RESTORE, HARD_CAP, 0, true));
        assertEquals(SyncPrecheckExecutor.SampleClass.UNSUPPORTED_TYPE,
                SyncPrecheckExecutor.classifySample("stream", MAX_RESTORE + 1, MAX_RESTORE, HARD_CAP, 0, true));
        // A target that reads the stream leaves it its ordinary class.
        assertEquals(SyncPrecheckExecutor.SampleClass.FALLBACK_RESTORE,
                SyncPrecheckExecutor.classifySample("stream", MAX_RESTORE + 1, MAX_RESTORE, HARD_CAP, 0, false));
        // Every other type keeps its class.
        assertEquals(SyncPrecheckExecutor.SampleClass.SPLIT_PATH,
                SyncPrecheckExecutor.classifySample("hash", 10 * HARD_CAP, MAX_RESTORE, HARD_CAP, 0, true));
        assertEquals(SyncPrecheckExecutor.SampleClass.OVER_HARD_CAP,
                SyncPrecheckExecutor.classifySample("string", HARD_CAP + 1, MAX_RESTORE, HARD_CAP, 0, true));
        assertEquals(SyncPrecheckExecutor.SampleClass.SKIP,
                SyncPrecheckExecutor.classifySample("string", 100L, MAX_RESTORE, HARD_CAP, 0, true));
    }

    @Test
    void streamUnsupportedFollowsTheRdbTypeEachReleaseSavesAStreamAs() {
        // 7.0 – 7.1 save a stream as type 19, which only 7.0 and later load.
        assertTrue(SyncPrecheckExecutor.streamUnsupported(downgrade("7.0.10", "5.0.7")));
        assertTrue(SyncPrecheckExecutor.streamUnsupported(downgrade("7.0.10", "6.2.24")));
        // 7.2 and later save type 21, which 7.2 and later load.
        assertTrue(SyncPrecheckExecutor.streamUnsupported(downgrade("7.2.17", "7.0.10")));
        assertTrue(SyncPrecheckExecutor.streamUnsupported(downgrade("7.2.17", "5.0.7")));
        assertTrue(SyncPrecheckExecutor.streamUnsupported(downgrade("8.2.12", "7.1.0")));
        assertFalse(SyncPrecheckExecutor.streamUnsupported(downgrade("7.4.12", "7.2.17")));
        assertFalse(SyncPrecheckExecutor.streamUnsupported(downgrade("8.2.12", "7.4.12")));
        // A downgrade, but both read the stream of type 15 that 6.2 saves.
        assertFalse(SyncPrecheckExecutor.streamUnsupported(downgrade("6.2.24", "5.0.7")));
        // Not a downgrade: never.
        assertFalse(SyncPrecheckExecutor.streamUnsupported(SAME_VERSION));
        assertFalse(SyncPrecheckExecutor.streamUnsupported(
                new SyncPrecheckExecutor.VersionVerdict("", false, false, "8.2.12", "5.0.7")));
        assertFalse(SyncPrecheckExecutor.streamUnsupported(SyncPrecheckExecutor.VersionVerdict.FAILED));
    }

    @Test
    void theStreamNoteTellsAFailedFullSyncFromASkippedKey() {
        assertEquals("；其中 3 个 stream 不是跳过而是全量失败：源端 7.0.10 写出的 stream 目标端 5.0.7 读不了，"
                + "worker 不重编码（ADR-041），全量失败时的记录带键名",
                SyncPrecheckExecutor.streamNote(downgrade("7.0.10", "5.0.7"), 3));
        // None within the budget is no all-clear: the note stays, the entry does not.
        assertEquals("；源端 7.0.10 写出的 stream 目标端 5.0.7 读不了，worker 不重编码（ADR-041）："
                + "这种键全量必失败，预算内没有采到，没采到不代表没有",
                SyncPrecheckExecutor.streamNote(downgrade("7.0.10", "5.0.7"), 0));
        assertEquals("", SyncPrecheckExecutor.streamNote(downgrade("7.4.12", "7.2.17"), 0));
        assertEquals("", SyncPrecheckExecutor.streamNote(SAME_VERSION, 0));
        assertEquals("", SyncPrecheckExecutor.streamNote(SyncPrecheckExecutor.VersionVerdict.FAILED, 0));
    }

    @Test
    void configValidatesSampleBudgetAndKeepsBatchInheritance() {
        assertThrows(IllegalArgumentException.class,
                () -> new SplitKeySettingsConfig(MAX_RESTORE, 0, 8, 4 * 1024 * 1024L, HARD_CAP, 0, "FAIL", -1));
        assertEquals(0, new SplitKeySettingsConfig(MAX_RESTORE, 0, 8, 4 * 1024 * 1024L, HARD_CAP, 0, "FAIL", 0)
                .precheckSampleKeys());
        var config = new SplitKeySettingsConfig(MAX_RESTORE, 0, 8, 4 * 1024 * 1024L, HARD_CAP, 0, "SKIP", 5000);
        assertEquals(4 * 1024 * 1024L, config.settings().splitBatchBytes(), "zero batch bytes inherits the cap");
        assertTrue(config.settings().skipUnsupportedTypes());
        assertEquals(0, config.settings().streamHardCapBytes(), "stream cap defaults to unbounded");
        assertEquals(5000, config.precheckSampleKeys());
    }

    @Test
    void failedCheckMessageCarriesFileSystemExceptionReason() {
        // A bare "/data/sync" in a FAILED check hides the real cause: getMessage() of a
        // FileSystemException is only the path, the reason lives in getReason() (often null on
        // Linux) — the exception class plus reason is what makes the report readable.
        assertEquals("/data/sync: Permission denied (AccessDeniedException)",
                SyncPrecheckExecutor.describe(new java.nio.file.AccessDeniedException("/data/sync", null,
                        "Permission denied")));
        assertEquals("/data/sync (AccessDeniedException)",
                SyncPrecheckExecutor.describe(new java.nio.file.AccessDeniedException("/data/sync", null, null)));
        assertEquals("worker data volume cannot hold one configured spool segment",
                SyncPrecheckExecutor.describe(new IllegalStateException(
                        "worker data volume cannot hold one configured spool segment")));
        assertEquals("NullPointerException", SyncPrecheckExecutor.describe(new NullPointerException()));
    }
}
