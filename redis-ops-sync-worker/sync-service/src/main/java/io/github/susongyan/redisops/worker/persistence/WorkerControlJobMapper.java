package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.worker.runtime.WorkerControlJob;
import org.apache.ibatis.annotations.*;

@Mapper
interface WorkerControlJobMapper {
    String ROUTE = """
            async_job j JOIN sync_task capability_task ON capability_task.id=j.biz_id
            LEFT JOIN sync_runtime r ON r.task_id=j.biz_id
            """;
    String CLAIMABLE = """
            j.job_type=#{type} AND j.status IN ('PENDING','RETRY','RUNNING') AND j.next_run_at<=CURRENT_TIMESTAMP(3)
              AND (j.lease_until IS NULL OR j.lease_until<CURRENT_TIMESTAMP(3))
              AND capability_task.dispatch_job_id=j.id
              AND capability_task.dispatch_owner=CAST(#{runtimeOwner} AS BINARY)
              AND capability_task.dispatch_kind=CAST('CONTROL' AS BINARY)
              AND capability_task.dispatch_until>CURRENT_TIMESTAMP(3)
              AND (r.lease_owner=CAST(#{runtimeOwner} AS BINARY)
                OR (j.job_type IN ('SYNC_START','SYNC_PRECHECK') AND r.phase IN ('BLOCKED','FAILED','SHUTDOWN'))
                OR (#{allowExpiredRuntime}=TRUE AND
                    (r.task_id IS NULL OR r.lease_owner IS NULL OR r.lease_until<CURRENT_TIMESTAMP(3))))
              AND
            """ + WorkerPolicySql.SUPPORTED;

    // Lock only the chosen job and its task/runtime. MySQL freezes CURRENT_TIMESTAMP at statement
    // start, so the actual update rechecks the entire route and all three deadlines after any wait.
    @Select("SELECT j.id FROM " + ROUTE + " WHERE j.id=(SELECT candidate.id FROM (SELECT j.id FROM "
            + ROUTE + " WHERE " + CLAIMABLE + " ORDER BY j.id LIMIT 1) candidate) FOR UPDATE")
    @Options(flushCache = Options.FlushCachePolicy.TRUE)
    Long lockCandidate(@Param("type") String type, @Param("runtimeOwner") String runtimeOwner,
            @Param("allowExpiredRuntime") boolean allowExpiredRuntime);

    @Update("UPDATE " + ROUTE + """
            SET j.status='RUNNING',j.lease_owner=#{owner},j.attempts=j.attempts+1,
              j.lease_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL #{leaseSeconds} SECOND),
              capability_task.dispatch_until=GREATEST(capability_task.dispatch_until,
                DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL #{leaseSeconds} SECOND)),
              capability_task.updated_at=capability_task.updated_at
            WHERE j.id=#{id} AND
            """ + CLAIMABLE)
    int claimLocked(@Param("id") long id, @Param("type") String type, @Param("owner") String owner,
            @Param("runtimeOwner") String runtimeOwner, @Param("leaseSeconds") long leaseSeconds,
            @Param("allowExpiredRuntime") boolean allowExpiredRuntime);

    default int claimRouted(String type, String owner, String runtimeOwner, long leaseSeconds,
            boolean allowExpiredRuntime) {
        Long id = lockCandidate(type, runtimeOwner, allowExpiredRuntime);
        return id != null && claimLocked(id, type, owner, runtimeOwner, leaseSeconds, allowExpiredRuntime) > 0 ? 1 : 0;
    }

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

    // A live job can outlive the original dispatch. Keep this same route usable for the
    // runtime claim, without touching a new dispatch or making job renewal depend on Platform.
    @Update("""
            UPDATE sync_task t JOIN async_job j ON j.biz_id=t.id
            SET t.dispatch_until=GREATEST(t.dispatch_until,j.lease_until),t.updated_at=t.updated_at
            WHERE j.id=#{id} AND j.lease_owner=CAST(#{owner} AS BINARY) AND j.status='RUNNING'
              AND j.lease_until>CURRENT_TIMESTAMP(3) AND t.dispatch_kind=CAST('CONTROL' AS BINARY)
              AND t.dispatch_job_id=j.id AND t.dispatch_owner=CAST(#{runtimeOwner} AS BINARY)
            """)
    void extendDispatch(@Param("id") long id, @Param("owner") String owner, @Param("runtimeOwner") String runtimeOwner);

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
