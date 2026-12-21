package io.github.susongyan.redisops.platform.bootstrap;

import io.github.susongyan.redisops.platform.api.sync.SyncController;
import io.github.susongyan.redisops.platform.application.IdempotencyService;
import io.github.susongyan.redisops.platform.application.sync.SyncService;
import io.github.susongyan.redisops.platform.domain.idempotency.IdempotencyRepository;
import io.github.susongyan.redisops.platform.domain.sync.*;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** ADR-055: the buffer is named as SPOOL or MEMORY exactly, on the create and on the limits body. */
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
    void theNamedBufferReachesTheServiceOnCreateAndOnLimits() throws Exception {
        var service = mock(SyncService.class);
        var records = mock(IdempotencyRepository.class);
        when(records.tryStart(anyString(), anyString(), anyString(), anyString())).thenReturn(true);
        var task = new SyncTask(8L, "SYNC-X", null, 11, 22, SyncPurpose.ADHOC, SyncMode.FULL_AND_INCREMENTAL,
                SyncTaskStatus.CREATED, "NATIVE_JAVA", 0, 0, "[\"biz:*\"]", "[]", 50_000, 1_048_576L,
                1_073_741_824L, 4, 1000, 1000, null, false, null, null, null, null, null, 3, Instant.now(),
                Instant.now(), null);
        doReturn(task).when(service).create(any(), any(), any(), any(), any(), any(), any(), any(), any(), any(),
                any(), any(), any(), any(), any(), any(), any(), any(), any(), any(), any());
        doReturn(task).when(service).updateLimits(anyLong(), anyLong(), anyLong(), anyLong(), anyLong(), any(),
                any(), any(), any(), any(), any());
        var mvc = MockMvcBuilders.standaloneSetup(new SyncController(service, new IdempotencyService(records)))
                .build();

        // Absent, the buffer is SPOOL by the service's default; here only MEMORY is named.
        mvc.perform(post("/api/v1/sync-tasks").principal(() -> "anonymous")
                .header("Idempotency-Key", "buffer-test")
                .contentType("application/json")
                .content("{\"sourceClusterId\":11,\"targetClusterId\":22,\"includePatterns\":[\"biz:*\"],"
                        + "\"bufferMode\":\"MEMORY\"}"))
                .andExpect(status().isCreated());
        verify(service).create(isNull(), eq(11L), eq(22L), isNull(), isNull(), isNull(), isNull(), any(), any(),
                isNull(), isNull(), isNull(), isNull(), isNull(), isNull(), eq("MEMORY"), isNull(), isNull(),
                isNull(), isNull(), eq("anonymous"));

        mvc.perform(put("/api/v1/sync-tasks/8/limits").principal(() -> "anonymous")
                .header("Idempotency-Key", "buffer-test")
                .header("If-Match", "2").contentType("application/json")
                .content(LIMITS + ",\"bufferMode\":\"SPOOL\"}"))
                .andExpect(status().isAccepted());
        verify(service).updateLimits(eq(8L), eq(2L), eq(50_000L), eq(1_048_576L), eq(1_073_741_824L), isNull(),
                isNull(), isNull(), eq("SPOOL"), eq("anonymous"), eq("buffer-test"));
    }
}
