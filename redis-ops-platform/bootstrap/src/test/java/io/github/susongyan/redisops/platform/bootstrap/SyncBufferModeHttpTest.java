package io.github.susongyan.redisops.platform.bootstrap;

import io.github.susongyan.redisops.platform.api.sync.SyncController;
import io.github.susongyan.redisops.platform.application.IdempotencyService;
import io.github.susongyan.redisops.platform.application.sync.SyncService;
import io.github.susongyan.redisops.platform.domain.idempotency.IdempotencyRepository;
import io.github.susongyan.redisops.platform.domain.sync.*;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** ADR-084: wire values are strict. Availability for new selections is a separate service decision. */
class SyncBufferModeHttpTest {
    private static final String LIMITS = "{\"rateLimitOps\":50000,\"bandwidthLimitBytesPerSecond\":1048576,"
            + "\"spoolLimitBytes\":1073741824";

    @Test
    void otherNamesAreRefusedBeforeAnyServiceRuns() throws Exception {
        var mvc = MockMvcBuilders.standaloneSetup(new SyncController(null, null)).build();
        for (String mode : new String[]{"DISK", "memory", ""})
            mvc.perform(post("/api/v1/sync-tasks").header("Idempotency-Key", "buffer-test")
                    .contentType("application/json")
                    .content("{\"includePatterns\":[\"biz:*\"],\"bufferMode\":\"" + mode + "\"}"))
                    .andExpect(status().isBadRequest());
        mvc.perform(put("/api/v1/sync-tasks/8/limits").header("Idempotency-Key", "buffer-test")
                .header("If-Match", "2").contentType("application/json")
                .content(LIMITS + ",\"bufferMode\":\"DISK\"}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void availableModesComeFromThePlatformRolloutGate() throws Exception {
        var service = mock(SyncService.class);
        when(service.selectableBufferModes()).thenReturn(List.of("SPOOL", "MEMORY"));
        var mvc = MockMvcBuilders.standaloneSetup(new SyncController(service, null)).build();
        mvc.perform(get("/api/v1/sync-buffer-modes")).andExpect(status().isOk())
                .andExpect(jsonPath("$.data[0]").value("SPOOL"))
                .andExpect(jsonPath("$.data[1]").value("MEMORY"))
                .andExpect(jsonPath("$.data[2]").doesNotExist());
    }

    @Test
    void newFullRoundForwardsExplicitConfirmationAndVersion() throws Exception {
        var service = mock(SyncService.class);
        var records = mock(IdempotencyRepository.class);
        when(records.tryStart(anyString(), anyString(), anyString(), anyString())).thenReturn(true);
        var task = task();
        when(service.requestStart(8, 2, true, null, "PRESERVE", false, null, false, "SYNC-X", "op",
                "restart")).thenReturn(task);
        var mvc = MockMvcBuilders.standaloneSetup(new SyncController(service, new IdempotencyService(records)))
                .build();
        mvc.perform(post("/api/v1/sync-tasks/8/start").principal(() -> "op")
                .header("Idempotency-Key", "restart").header("If-Match", "2")
                .contentType("application/json")
                .content("{\"writeFenced\":true,\"resetMode\":\"PRESERVE\",\"confirmTaskNo\":\"SYNC-X\"}"))
                .andExpect(status().isAccepted());
        verify(records).complete("op", "restart", "8");
    }

    private static SyncTask task() {
        return new SyncTask(8L, "SYNC-X", null, 11, 22, SyncPurpose.ADHOC, SyncMode.FULL_AND_INCREMENTAL,
                SyncTaskStatus.CREATED, "NATIVE_JAVA", 0, 0, "[\"biz:*\"]", "[]", 50_000, 1_048_576L,
                1_073_741_824L, 4, 1000, 1000, null, false, null, null, null, null, null, 3, Instant.now(),
                Instant.now(), null);
    }

    @ParameterizedTest
    @ValueSource(strings = {"SPOOL", "MEMORY", "HYBRID"})
    void theNamedBufferReachesTheServiceOnCreateAndOnLimits(String mode) throws Exception {
        var service = mock(SyncService.class);
        var records = mock(IdempotencyRepository.class);
        when(records.tryStart(anyString(), anyString(), anyString(), anyString())).thenReturn(true);
        var task = task();
        doReturn(task).when(service).create(any(), any(), any(), any(), any(), any(), any(), any(), any(), any(),
                any(), any(), any(), any(), any(), any(), any(), any(), any(), any(), any());
        doReturn(task).when(service).updateLimits(anyLong(), anyLong(), anyLong(), anyLong(), anyLong(), any(),
                any(), any(), any(), any(), any());
        var mvc = MockMvcBuilders.standaloneSetup(new SyncController(service, new IdempotencyService(records)))
                .build();

        mvc.perform(post("/api/v1/sync-tasks").principal(() -> "anonymous")
                .header("Idempotency-Key", "buffer-test")
                .contentType("application/json")
                .content("{\"sourceClusterId\":11,\"targetClusterId\":22,\"includePatterns\":[\"biz:*\"],"
                        + "\"bufferMode\":\"" + mode + "\"}"))
                .andExpect(status().isCreated());
        verify(service).create(isNull(), eq(11L), eq(22L), isNull(), isNull(), isNull(), isNull(), any(), any(),
                isNull(), isNull(), isNull(), isNull(), isNull(), isNull(), eq(mode), isNull(), isNull(),
                isNull(), isNull(), eq("anonymous"));

        mvc.perform(put("/api/v1/sync-tasks/8/limits").principal(() -> "anonymous")
                .header("Idempotency-Key", "buffer-test")
                .header("If-Match", "2").contentType("application/json")
                .content(LIMITS + ",\"bufferMode\":\"" + mode + "\"}"))
                .andExpect(status().isAccepted());
        verify(service).updateLimits(eq(8L), eq(2L), eq(50_000L), eq(1_048_576L), eq(1_073_741_824L), isNull(),
                isNull(), isNull(), eq(mode), eq("anonymous"), eq("buffer-test"));
    }
}
