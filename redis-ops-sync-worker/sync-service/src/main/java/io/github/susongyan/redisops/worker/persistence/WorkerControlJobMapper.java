package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.worker.runtime.WorkerControlJob;
import org.apache.ibatis.annotations.*;

@Mapper
interface WorkerControlJobMapper {
    @Update("""
            UPDATE async_job SET status='RUNNING',lease_owner=#{owner},
              lease_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL #{leaseSeconds} SECOND),attempts=attempts+1
            WHERE job_type=#{type} AND status IN ('PENDING','RETRY','RUNNING') AND next_run_at<=CURRENT_TIMESTAMP(3)
              AND (lease_until IS NULL OR lease_until<CURRENT_TIMESTAMP(3))
              AND EXISTS (SELECT 1 FROM sync_task capability_task WHERE capability_task.id=async_job.biz_id AND
            """ + WorkerPolicySql.SUPPORTED + """
              AND (capability_task.assigned_worker=#{instanceName}
                OR (#{allowUnassigned}=TRUE AND (capability_task.assigned_worker IS NULL
                  OR NOT EXISTS (SELECT 1 FROM sync_worker_registry assigned
                       WHERE assigned.instance_name=capability_task.assigned_worker
                         AND assigned.heartbeat_at>=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL #{staleSeconds} SECOND))))))
            ORDER BY id LIMIT 1""")
    int claim(@Param("type") String type, @Param("owner") String owner, @Param("leaseSeconds") long leaseSeconds,
            @Param("instanceName") String instanceName, @Param("staleSeconds") long staleSeconds,
            @Param("allowUnassigned") boolean allowUnassigned);

    // A second claimant can have selected the same candidate before the first commits.
    // Recheck eligibility on the row actually updated, keeping routing in the candidate query.
    @Update("""
            UPDATE async_job SET status='RUNNING',lease_owner=#{owner},
              lease_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL #{leaseSeconds} SECOND),attempts=attempts+1
            WHERE id=(SELECT candidate.id FROM (SELECT j.id FROM async_job j LEFT JOIN sync_runtime r ON r.task_id=j.biz_id
              JOIN sync_task capability_task ON capability_task.id=j.biz_id
              WHERE j.job_type=#{type} AND j.status IN ('PENDING','RETRY','RUNNING') AND j.next_run_at<=CURRENT_TIMESTAMP(3)
                AND (j.lease_until IS NULL OR j.lease_until<CURRENT_TIMESTAMP(3))
                AND (r.lease_owner=#{runtimeOwner} OR (#{allowExpiredRuntime}=TRUE AND
                  (r.task_id IS NULL OR r.lease_owner IS NULL OR r.lease_until<CURRENT_TIMESTAMP(3))))
              AND
            """
            + WorkerPolicySql.SUPPORTED
            + """
                      ORDER BY j.id LIMIT 1) candidate)
                      AND job_type=#{type} AND status IN ('PENDING','RETRY','RUNNING') AND next_run_at<=CURRENT_TIMESTAMP(3)
                      AND (lease_until IS NULL OR lease_until<CURRENT_TIMESTAMP(3))
                    """)
    int claimRouted(@Param("type") String type, @Param("owner") String owner,
            @Param("runtimeOwner") String runtimeOwner, @Param("leaseSeconds") long leaseSeconds,
            @Param("allowExpiredRuntime") boolean allowExpiredRuntime);

    @Select("""
            SELECT id,job_type AS type,biz_id AS taskId,lease_owner AS leaseOwner,
              JSON_UNQUOTE(JSON_EXTRACT(payload_json,'$.fullSyncEpoch')) AS fullSyncEpoch,attempts AS attempt,
              GREATEST(0,TIMESTAMPDIFF(MICROSECOND,created_at,CURRENT_TIMESTAMP(3)) DIV 1000) AS ageMs,
              GREATEST(0,TIMESTAMPDIFF(MICROSECOND,next_run_at,CURRENT_TIMESTAMP(3)) DIV 1000) AS dueMs
            FROM async_job WHERE lease_owner=CAST(#{owner} AS BINARY) AND status='RUNNING'
              AND lease_until>CURRENT_TIMESTAMP(3) ORDER BY updated_at DESC LIMIT 1
            """)
    @ConstructorArgs({
            @Arg(column = "id", javaType = long.class),
            @Arg(column = "type", javaType = String.class),
            @Arg(column = "taskId", javaType = long.class),
            @Arg(column = "leaseOwner", javaType = String.class),
            @Arg(column = "fullSyncEpoch", javaType = String.class),
            @Arg(column = "attempt", javaType = int.class),
            @Arg(column = "ageMs", javaType = long.class),
            @Arg(column = "dueMs", javaType = long.class)
    })
    WorkerControlJob findClaimed(@Param("owner") String owner);

    String LIVE_CLAIM = """
            WHERE id=#{id} AND lease_owner=CAST(#{owner} AS BINARY) AND status='RUNNING'
              AND lease_until>CURRENT_TIMESTAMP(3)
            """;
    @Select("SELECT id FROM async_job " + LIVE_CLAIM + " FOR UPDATE")
    Long lockClaim(@Param("id") long id, @Param("owner") String owner);

    @Update("""
            UPDATE async_job SET lease_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL #{leaseSeconds} SECOND)
            """ + LIVE_CLAIM)
    int renew(@Param("id") long id, @Param("owner") String owner, @Param("leaseSeconds") long leaseSeconds);

    @Update("UPDATE async_job SET status='SUCCEEDED',lease_owner=NULL,lease_until=NULL " + LIVE_CLAIM)
    int complete(@Param("id") long id, @Param("owner") String owner);

    @Update("""
            UPDATE async_job SET status='PENDING',lease_owner=NULL,lease_until=NULL,
              attempts=GREATEST(attempts-1,0),last_error=#{error},
              next_run_at=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL #{delaySeconds} SECOND)
            """ + LIVE_CLAIM)
    int defer(@Param("id") long id, @Param("owner") String owner, @Param("delaySeconds") long delaySeconds,
            @Param("error") String error);

    @Update("""
            UPDATE async_job SET status=IF(attempts>=max_attempts,'FAILED','RETRY'),last_error=#{error},
              next_run_at=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL LEAST(60,POW(2,attempts)) SECOND),
              lease_owner=NULL,lease_until=NULL
            """ + LIVE_CLAIM)
    int retryOrFail(@Param("id") long id, @Param("owner") String owner, @Param("error") String error);

    @Select("SELECT status FROM async_job WHERE id=#{id}")
    String status(@Param("id") long id);
}
