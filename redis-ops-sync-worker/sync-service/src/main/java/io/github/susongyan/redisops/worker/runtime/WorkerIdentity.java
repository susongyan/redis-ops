package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.persistence.WorkerMyBatisSyncRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Stable worker identity used for task assignment and registry heartbeat. Unlike the
 * process-unique lease owner in {@link NativeSyncCoordinator}, the instance name here is
 * the raw {@code sync.engine.instance-id} value and survives restarts, so an assignment
 * recorded on a task still points at this worker after a redeploy. The registered port is
 * the actuator port — {@code management.server.port} when it splits from
 * {@code server.port}, else the shared {@code server.port} — because the platform's only
 * HTTP use of a worker is actuator reads (machine load); task control flows through the
 * MySQL control tables and never this port.
 */
@Component
public class WorkerIdentity {
    private final String instanceName;
    private final String runtimeOwner;
    private final String workerIp;
    private final int workerPort;
    private final String regionCode;
    private final String idcCode;

    public WorkerIdentity(String instanceId, String workerIp, int serverPort, int managementPort) {
        this(instanceId, workerIp, serverPort, managementPort, "", "");
    }

    @Autowired
    public WorkerIdentity(@Value("${sync.engine.instance-id:${HOSTNAME:local-sync}}") String instanceId,
            @Value("${sync.engine.worker-ip:}") String workerIp,
            @Value("${server.port:8080}") int serverPort,
            @Value("${management.server.port:-1}") int managementPort,
            @Value("${sync.engine.region-code:}") String regionCode,
            @Value("${sync.engine.idc-code:}") String idcCode) {
        this.instanceName = instanceId == null || instanceId.isBlank() ? "local-sync" : instanceId.trim();
        this.runtimeOwner = instanceName + "-" + java.util.UUID.randomUUID();
        this.workerIp = WorkerMyBatisSyncRepository.resolveIp(workerIp);
        this.workerPort = managementPort > 0 ? managementPort : serverPort;
        this.regionCode = locationCode(regionCode);
        this.idcCode = locationCode(idcCode);
    }

    /** Match the asset codes' VARCHAR(64). Truncation could identify a different site. */
    private static String locationCode(String value) {
        String code = value == null ? "" : value.strip();
        return code.codePointCount(0, code.length()) <= 64 ? code : "";
    }

    public String instanceName() {
        return instanceName;
    }

    public String runtimeOwner() {
        return runtimeOwner;
    }

    public String workerIp() {
        return workerIp;
    }

    public int workerPort() {
        return workerPort;
    }

    public String regionCode() {
        return regionCode;
    }

    public String idcCode() {
        return idcCode;
    }
}
