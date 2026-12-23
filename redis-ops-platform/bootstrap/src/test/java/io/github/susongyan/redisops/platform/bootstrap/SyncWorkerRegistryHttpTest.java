package io.github.susongyan.redisops.platform.bootstrap;

import io.github.susongyan.redisops.platform.api.sync.SyncController;
import io.github.susongyan.redisops.platform.application.sync.SyncService;
import io.github.susongyan.redisops.platform.domain.sync.SyncWorkerInstance;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class SyncWorkerRegistryHttpTest {
    @Test
    void workersReturnOptionalLocationAndKeepOnlineFlagIndependent() throws Exception {
        var service = mock(SyncService.class);
        Instant now = Instant.now();
        when(service.workers()).thenReturn(List.of(
                new SyncWorkerInstance("located", null, null, null, null, now.minusSeconds(600), false,
                        "cn-east", "sh-idc-01", null, null),
                new SyncWorkerInstance("legacy", null, null, null, null, now, true, null, null, null, null),
                new SyncWorkerInstance("active", null, null, null, null, now, true, null, null, 1, 3)));
        var mvc = MockMvcBuilders.standaloneSetup(new SyncController(service, null)).build();
        mvc.perform(get("/api/v1/sync-workers")).andExpect(status().isOk())
                .andExpect(jsonPath("$.data[0].regionCode").value("cn-east"))
                .andExpect(jsonPath("$.data[0].idcCode").value("sh-idc-01"))
                .andExpect(jsonPath("$.data[0].online").value(false))
                .andExpect(jsonPath("$.data[0].locationReportedAt").doesNotExist())
                .andExpect(jsonPath("$.data[1].instanceName").value("legacy"))
                .andExpect(jsonPath("$.data[1].regionCode").doesNotExist())
                .andExpect(jsonPath("$.data[1].idcCode").doesNotExist())
                .andExpect(jsonPath("$.data[1].online").value(true))
                .andExpect(jsonPath("$.data[1].runningTasks").doesNotExist())
                .andExpect(jsonPath("$.data[1].maxTasks").doesNotExist())
                .andExpect(jsonPath("$.data[2].runningTasks").value(1))
                .andExpect(jsonPath("$.data[2].maxTasks").value(3));
    }
}
