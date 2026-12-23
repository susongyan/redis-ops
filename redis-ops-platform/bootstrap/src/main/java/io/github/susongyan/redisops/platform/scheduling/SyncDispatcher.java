package io.github.susongyan.redisops.platform.scheduling;

import io.github.susongyan.redisops.platform.application.sync.SyncDispatchService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "platform.jobs.enabled", havingValue = "true", matchIfMissing = true)
public class SyncDispatcher {
    private final SyncDispatchService service;

    public SyncDispatcher(SyncDispatchService service) {
        this.service = service;
    }

    @Scheduled(fixedDelayString = "${sync.dispatch.interval-ms:1000}")
    public void dispatch() {
        service.dispatch();
    }
}
