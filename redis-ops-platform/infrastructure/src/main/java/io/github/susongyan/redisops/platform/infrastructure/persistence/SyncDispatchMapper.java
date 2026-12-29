package io.github.susongyan.redisops.platform.infrastructure.persistence;

import io.github.susongyan.redisops.platform.domain.sync.SyncDispatchRepository;
import java.util.List;
import java.util.Optional;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface SyncDispatchMapper extends SyncDispatchRepository {
    @Override
    @Select("SELECT id FROM sync_dispatch_lock WHERE id=1 FOR UPDATE SKIP LOCKED")
    Optional<Integer> lockDispatcher();

    String ONLINE = """
            w.dispatch_reported_at=w.heartbeat_at AND w.runtime_owner IS NOT NULL
            AND w.max_tasks>0 AND w.max_prechecks>0
            AND w.heartbeat_at>=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL #{staleSeconds} SECOND)
            """;
    String OCCUPIES = """
            r.lease_until>=CURRENT_TIMESTAMP(3) AND r.phase NOT IN
            ('BLOCKED','FAILED','SHUTDOWN','LEASE_LOST','FINISHED','CANCELLED')
            """;
    String WORKERS_WITH_RUNNING = """
            FROM sync_worker_registry w LEFT JOIN (
              SELECT BINARY r.lease_owner AS owner,COUNT(*) AS running FROM sync_runtime r
              WHERE r.lease_owner IS NOT NULL AND
            """ + OCCUPIES + """
              GROUP BY BINARY r.lease_owner
            ) active ON active.owner=BINARY w.runtime_owner
            """;
    @Override
    @Select("SELECT w.instance_name,w.runtime_owner,w.max_tasks,w.max_prechecks,COALESCE(active.running,0),CAST(w.heartbeat_at AS DATETIME(3)) heartbeat_at "
            + WORKERS_WITH_RUNNING + " WHERE " + ONLINE + " ORDER BY w.instance_name")
    List<Worker> workers(@Param("staleSeconds") long staleSeconds);

    String JOB_TYPES = """
            ('SYNC_PRECHECK','SYNC_START','SYNC_RESUME','SYNC_RESTART_FULL',
             'SYNC_PAUSE','SYNC_CANCEL','SYNC_FINISH','SYNC_RATE_LIMIT')
            """;
    // Keep unsupported command policies out of the reservations as well as Worker claims.
    String POLICY_VERSION = "JSON_EXTRACT(t.command_policy_json,'$.policyVersion')";
    String SUPPORTED = "JSON_TYPE(t.command_policy_json)='OBJECT' AND BINARY (CASE WHEN "
            + POLICY_VERSION + " IS NULL OR JSON_TYPE(" + POLICY_VERSION + ")='NULL' THEN 'v1' WHEN JSON_TYPE("
            + POLICY_VERSION + ")='STRING' THEN COALESCE(NULLIF(JSON_UNQUOTE(" + POLICY_VERSION
            + "),''),'v1') ELSE '' END) IN ('v1','v2','v3')";

    // Never split a task across two processes. An existing control lease takes priority over
    // another due job. A delayed control keeps its turn but consumes no capacity until due.
    @Override
    @Select("""
            WITH controls AS (
              SELECT j.id,j.biz_id,j.job_type,j.next_run_at,j.lease_until,
                ROW_NUMBER() OVER (PARTITION BY j.biz_id ORDER BY
                  IF(j.lease_until>=CURRENT_TIMESTAMP(3),0,1),
                  IF(j.next_run_at<=CURRENT_TIMESTAMP(3),0,1),
                  IF(j.job_type='SYNC_RATE_LIMIT',1,0),j.id) AS seq
              FROM async_job j WHERE j.status IN ('PENDING','RETRY','RUNNING') AND j.job_type IN
            """ + JOB_TYPES
            + """
                    ), candidates AS (
                      SELECT biz_id AS task_id FROM controls WHERE seq=1
                      UNION SELECT task_id FROM sync_runtime WHERE lease_owner IS NOT NULL AND lease_until<CURRENT_TIMESTAMP(3)
                    )
                    SELECT t.id task_id,t.version,j.id job_id,COALESCE(j.job_type,'RECOVER') action,
                      IF(j.lease_until>=CURRENT_TIMESTAMP(3),1,0) claimed,manual.instance_name manual,r.lease_owner runtime_owner,
                      IF(r.lease_owner IS NOT NULL AND r.lease_until>=CURRENT_TIMESTAMP(3),1,0) live_lease,
                      IF(r.lease_owner IS NOT NULL AND
                    """
            + OCCUPIES
            + """
                         ,1,0) occupies_slot,t.dispatch_owner,t.dispatch_kind,t.dispatch_job_id,IF(t.dispatch_until>CURRENT_TIMESTAMP(3),1,0) valid_dispatch,
                      r.heartbeat_at runtime_heartbeat_at
                    FROM candidates c JOIN sync_task t ON t.id=c.task_id
                    LEFT JOIN controls j ON j.biz_id=t.id AND j.seq=1
                    LEFT JOIN sync_runtime r ON r.task_id=t.id
                    LEFT JOIN sync_worker_registry manual ON
                      CASE COLLATION(manual.instance_name)
                        WHEN 'utf8mb4_unicode_ci' THEN manual.instance_name=t.assigned_worker COLLATE utf8mb4_unicode_ci
                        WHEN 'utf8mb4_0900_ai_ci' THEN manual.instance_name=t.assigned_worker COLLATE utf8mb4_0900_ai_ci
                        ELSE BINARY manual.instance_name=BINARY t.assigned_worker
                      END
                      AND manual.heartbeat_at>=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL #{staleSeconds} SECOND)
                    WHERE (j.lease_until>=CURRENT_TIMESTAMP(3) OR j.next_run_at<=CURRENT_TIMESTAMP(3)
                      OR (j.id IS NULL AND t.status IN ('STARTING','FULL_SYNCING','INCR_SYNCING','CAUGHT_UP','RESUMING')
                        AND (t.desired_action IS NULL OR t.desired_action<>'RESTART_FULL'
                             OR t.status IN ('FULL_SYNCING','INCR_SYNCING','CAUGHT_UP'))))
                      AND
                    """
            + SUPPORTED + """
                     ORDER BY j.id IS NULL,j.next_run_at,r.lease_until,t.id
                    """)
    List<Request> pending(@Param("staleSeconds") long staleSeconds);

    // Recheck the selected intent, both leases, the process incarnation and the previous grant.
    // Scheduling cannot bump the operator's version or reset the state-entry/retention clock.
    @Override
    @Update("""
            UPDATE sync_task t
            JOIN sync_worker_registry w ON w.instance_name=#{worker.name} AND BINARY w.runtime_owner=BINARY #{worker.owner}
            LEFT JOIN sync_runtime r ON r.task_id=t.id
            LEFT JOIN async_job job ON job.id=#{request.jobId} AND job.biz_id=t.id
            LEFT JOIN async_job busy ON busy.biz_id=t.id AND busy.status IN ('PENDING','RETRY','RUNNING')
              AND busy.job_type IN
            """
            + JOB_TYPES
            + """
                      AND (#{request.jobId} IS NULL OR busy.lease_until>=CURRENT_TIMESTAMP(3))
                    SET t.dispatch_owner=#{worker.owner},t.dispatch_kind=#{request.kind},t.dispatch_job_id=#{request.jobId},
                        t.dispatch_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL #{ttlSeconds} SECOND),
                        t.updated_at=t.updated_at
                    WHERE t.id=#{request.taskId} AND t.version=#{request.version} AND busy.id IS NULL
                      AND (BINARY t.dispatch_owner <=> BINARY #{request.dispatchOwner})
                      AND (t.dispatch_job_id <=> #{request.dispatchJobId}) AND (t.dispatch_kind <=> #{request.dispatchKind})
                      AND (BINARY r.lease_owner <=> BINARY #{request.runtimeOwner})
                      AND IF(r.lease_owner IS NOT NULL AND r.lease_until>=CURRENT_TIMESTAMP(3),1,0)=#{request.liveLease}
                      AND ((#{request.jobId} IS NULL AND r.lease_until<CURRENT_TIMESTAMP(3))
                        OR (job.status IN ('PENDING','RETRY','RUNNING') AND job.next_run_at<=CURRENT_TIMESTAMP(3)
                            AND (job.lease_until IS NULL OR job.lease_until<CURRENT_TIMESTAMP(3))))
                      AND
                    """
            + ONLINE)
    int assign(@Param("request") Request request, @Param("worker") Worker worker,
            @Param("ttlSeconds") long ttlSeconds, @Param("staleSeconds") long staleSeconds);
}
