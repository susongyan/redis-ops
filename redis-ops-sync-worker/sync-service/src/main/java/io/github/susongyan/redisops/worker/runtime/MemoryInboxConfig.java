package io.github.susongyan.redisops.worker.runtime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Single Spring configuration binding point for {@link MemoryInboxSettings} (ADR-055). The budget is
 * resolved once here, as the maximum heap does not change while the worker runs, and logged: what a
 * MEMORY task may hold is a deployment fact, to be read next to the heap settings.
 */
@Component
class MemoryInboxConfig {
    private static final Logger log = LoggerFactory.getLogger(MemoryInboxConfig.class);

    private final MemoryInboxSettings settings;

    MemoryInboxConfig(
            @Value("${sync.engine.memory-inbox-bytes:0}") long budgetBytes,
            @Value("${sync.engine.memory-inbox-switch-bytes:33554432}") long switchBytes,
            @Value("${sync.engine.memory-inbox-park-ms:30000}") long parkMillis) {
        this.settings = MemoryInboxSettings.resolve(budgetBytes, switchBytes, parkMillis);
        String budget = budgetBytes == MemoryInboxSettings.AUTO_BUDGET_BYTES
                ? "a quarter of the maximum heap of " + MemoryInboxSettings.mib(Runtime.getRuntime().maxMemory())
                : "configured";
        log.info(
                "Memory inbox (ADR-055): {} per MEMORY task ({}), a channel leaves the spool below {} bytes of backlog, a stalled reader drops the link after {} ms",
                MemoryInboxSettings.mib(settings.budgetBytes()), budget,
                MemoryInboxSettings.mib(switchBytes), parkMillis);
    }

    MemoryInboxSettings settings() {
        return settings;
    }
}
