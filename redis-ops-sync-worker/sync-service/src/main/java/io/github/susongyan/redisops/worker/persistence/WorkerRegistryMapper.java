package io.github.susongyan.redisops.worker.persistence;

import org.apache.ibatis.annotations.*;

@Mapper
public interface WorkerRegistryMapper {
    @Insert("""
            INSERT INTO sync_worker_registry(instance_name,worker_ip,worker_port,version,started_at,heartbeat_at,
              region_code,idc_code,location_reported_at,runtime_owner,max_tasks,max_prechecks,dispatch_reported_at)
            VALUES(#{instanceName},#{workerIp},#{workerPort},#{version},#{startedAt},CURRENT_TIMESTAMP(3),
              NULLIF(#{regionCode},''),NULLIF(#{idcCode},''),CURRENT_TIMESTAMP(3),
              #{runtimeOwner},#{maxTasks},#{maxPrechecks},CURRENT_TIMESTAMP(3))
            ON DUPLICATE KEY UPDATE worker_ip=VALUES(worker_ip),worker_port=VALUES(worker_port),
              version=VALUES(version),heartbeat_at=VALUES(heartbeat_at),region_code=VALUES(region_code),
              idc_code=VALUES(idc_code),location_reported_at=VALUES(location_reported_at),
              runtime_owner=VALUES(runtime_owner),started_at=VALUES(started_at),max_tasks=VALUES(max_tasks),
              max_prechecks=VALUES(max_prechecks),dispatch_reported_at=VALUES(dispatch_reported_at)
            """)
    int upsertForDispatch(@Param("instanceName") String instanceName, @Param("workerIp") String workerIp,
            @Param("workerPort") int workerPort, @Param("version") String version,
            @Param("startedAt") java.time.Instant startedAt, @Param("regionCode") String regionCode,
            @Param("idcCode") String idcCode, @Param("runtimeOwner") String runtimeOwner,
            @Param("maxTasks") int maxTasks, @Param("maxPrechecks") int maxPrechecks);

    @Insert("""
            INSERT INTO sync_worker_registry(instance_name,worker_ip,worker_port,version,started_at,heartbeat_at,
              region_code,idc_code,location_reported_at)
            VALUES(#{instanceName},#{workerIp},#{workerPort},#{version},#{startedAt},CURRENT_TIMESTAMP(3),
              NULLIF(#{regionCode},''),NULLIF(#{idcCode},''),CURRENT_TIMESTAMP(3))
            ON DUPLICATE KEY UPDATE worker_ip=VALUES(worker_ip),worker_port=VALUES(worker_port),
              version=VALUES(version),heartbeat_at=VALUES(heartbeat_at),region_code=VALUES(region_code),
              idc_code=VALUES(idc_code),location_reported_at=VALUES(location_reported_at)
            """)
    int upsertWithLocation(@Param("instanceName") String instanceName, @Param("workerIp") String workerIp,
            @Param("workerPort") int workerPort, @Param("version") String version,
            @Param("startedAt") java.time.Instant startedAt, @Param("regionCode") String regionCode,
            @Param("idcCode") String idcCode);

    /** Prior to V51 the registry only has liveness columns. */
    @Insert("""
            INSERT INTO sync_worker_registry(instance_name,worker_ip,worker_port,version,started_at,heartbeat_at)
            VALUES(#{instanceName},#{workerIp},#{workerPort},#{version},#{startedAt},CURRENT_TIMESTAMP(3))
            ON DUPLICATE KEY UPDATE worker_ip=VALUES(worker_ip),worker_port=VALUES(worker_port),
              version=VALUES(version),heartbeat_at=CURRENT_TIMESTAMP(3)
            """)
    int upsert(@Param("instanceName") String instanceName, @Param("workerIp") String workerIp,
            @Param("workerPort") int workerPort, @Param("version") String version,
            @Param("startedAt") java.time.Instant startedAt);
}
