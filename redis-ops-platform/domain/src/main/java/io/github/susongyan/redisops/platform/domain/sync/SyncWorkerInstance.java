package io.github.susongyan.redisops.platform.domain.sync;
import java.time.Instant;
/** Registry row with database-clock liveness and optional codes from this heartbeat (ADR-065). */
public record SyncWorkerInstance(String instanceName, String workerIp, Integer workerPort, String version,
        Instant startedAt, Instant heartbeatAt, boolean online, String regionCode, String idcCode,
        Integer runningTasks, Integer maxTasks) {
}
