package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.persistence.WorkerRegistryMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.sql.SQLException;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;

/** Platform can dispatch only against a matching heartbeat, process identity and capacity sample. */
@Component
@ConditionalOnProperty(name = "sync.engine.enabled", havingValue = "true", matchIfMissing = true)
public class WorkerHeartbeat {
    private static final Logger log = LoggerFactory.getLogger(WorkerHeartbeat.class);
    private final WorkerRegistryMapper registry;
    private final WorkerIdentity identity;
    private final String version;
    private final Instant startedAt = Instant.now();
    private final AtomicBoolean legacyRegistry = new AtomicBoolean();

    private final int maxTasks;
    private final int maxPrechecks;

    public WorkerHeartbeat(WorkerRegistryMapper registry, WorkerIdentity identity,
            ObjectProvider<org.springframework.boot.info.BuildProperties> build) {
        this(registry, identity, build, 2, 1);
    }

    @Autowired
    public WorkerHeartbeat(WorkerRegistryMapper registry, WorkerIdentity identity,
            ObjectProvider<org.springframework.boot.info.BuildProperties> build,
            @Value("${sync.engine.max-concurrent-tasks:2}") int maxTasks,
            @Value("${sync.engine.precheck-concurrency:1}") int maxPrechecks) {
        this.maxTasks = maxTasks;
        this.maxPrechecks = maxPrechecks;
        this.registry = registry;
        this.identity = identity;
        var properties = build.getIfAvailable();
        this.version = properties == null ? "unknown" : properties.getVersion();
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        beat();
    }

    @Scheduled(fixedDelayString = "${sync.engine.heartbeat-interval-ms:15000}")
    public void beat() {
        try {
            publish();
        } catch (RuntimeException error) {
            log.warn("worker heartbeat upsert failed: {}", error.getMessage());
        }
    }

    private void publish() {
        try {
            registry.upsertForDispatch(identity.instanceName(), identity.workerIp(), identity.workerPort(), version,
                    startedAt, identity.regionCode(), identity.idcCode(), identity.runtimeOwner(), maxTasks,
                    maxPrechecks);
            legacyRegistry.set(false);
        } catch (RuntimeException error) {
            if (!missingColumn(error))
                throw error;
            // Keep liveness working if this worker arrived before V53. Retry the new statement
            // on the next heartbeat so a migration takes effect without a process restart.
            if (legacyRegistry.compareAndSet(false, true))
                log.warn("Worker dispatch unavailable until V53 is applied.");
            try {
                registry.upsertWithLocation(identity.instanceName(), identity.workerIp(), identity.workerPort(),
                        version,
                        startedAt, identity.regionCode(), identity.idcCode());
            } catch (RuntimeException legacy) {
                if (!missingColumn(legacy))
                    throw legacy;
                registry.upsert(identity.instanceName(), identity.workerIp(), identity.workerPort(), version,
                        startedAt);
            }
        }
    }

    private static boolean missingColumn(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause())
            if (cause instanceof SQLException sql && sql.getErrorCode() == 1054 && "42S22".equals(sql.getSQLState()))
                return true;
        return false;
    }
}
