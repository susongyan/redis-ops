package io.github.susongyan.redisops.platform.infrastructure.persistence;

import io.github.susongyan.redisops.platform.domain.job.AsyncJob;
import io.github.susongyan.redisops.platform.domain.job.AsyncJobSummary;
import org.apache.ibatis.annotations.*;

@Mapper
public interface JobMapper {
    @Select("SELECT EXISTS(SELECT 1 FROM async_job WHERE job_type=#{type} AND biz_id=#{bizId} AND status='RUNNING' AND lease_until>=CURRENT_TIMESTAMP(3))")
    boolean hasExecuting(@Param("type") String type, @Param("bizId") long bizId);
    @Update("UPDATE async_job SET lease_until=DATE_ADD(CURRENT_TIMESTAMP(3), INTERVAL #{seconds} SECOND) WHERE id=#{id} AND lease_owner=#{owner} AND status='RUNNING' AND lease_until>CURRENT_TIMESTAMP(3)")
    int renew(@Param("id") long id, @Param("owner") String owner, @Param("seconds") long seconds);
    @Insert("""
            INSERT INTO async_job(job_type,biz_id,payload_json,status,idempotency_key)
            VALUES(#{jobType},#{bizId},CAST(#{payload} AS JSON),'PENDING',#{idempotencyKey})
            """)
    @Options(useGeneratedKeys = true, keyProperty = "id")
    void insert(JobRow row);
    @Select("SELECT id,job_type,biz_id,CAST(payload_json AS CHAR) payload,status,idempotency_key,lease_owner,lease_until,attempts,max_attempts,last_error FROM async_job WHERE id=#{id}")
    AsyncJob findById(long id);
    @Select("SELECT id,job_type,biz_id,CAST(payload_json AS CHAR) payload,status,idempotency_key,lease_owner,lease_until,attempts,max_attempts,last_error FROM async_job WHERE idempotency_key=#{key}")
    AsyncJob findByKey(String key);
    // Column order must match AsyncJobSummary constructor (positional MyBatis record mapping).
    @Select("""
            SELECT id,job_type,status,attempts,max_attempts,lease_owner,next_run_at,last_error
            FROM async_job
            WHERE biz_id=#{bizId} AND job_type LIKE CONCAT(#{jobTypePrefix}, '%')
            ORDER BY id DESC LIMIT 1
            """)
    AsyncJobSummary findLatestByBizId(@Param("bizId") long bizId, @Param("jobTypePrefix") String jobTypePrefix);
    @Update("""
            UPDATE async_job SET status='RUNNING',lease_owner=#{owner},lease_until=DATE_ADD(CURRENT_TIMESTAMP(3), INTERVAL #{leaseSeconds} SECOND),attempts=attempts+1
            WHERE job_type=#{jobType} AND status IN ('PENDING','RETRY','RUNNING') AND next_run_at <= CURRENT_TIMESTAMP(3)
              AND (lease_until IS NULL OR lease_until < CURRENT_TIMESTAMP(3))
            ORDER BY id LIMIT 1
            """)
    int claim(@Param("jobType") String jobType, @Param("owner") String owner, @Param("leaseSeconds") long leaseSeconds);
    @Update("""
            UPDATE async_job SET status='RUNNING',lease_owner=#{owner},
              lease_until=DATE_ADD(CURRENT_TIMESTAMP(3), INTERVAL #{leaseSeconds} SECOND),attempts=attempts+1
            WHERE id=(
              SELECT candidate.id FROM (
                SELECT j.id FROM async_job j
                LEFT JOIN sync_runtime r ON r.task_id=j.biz_id
                WHERE j.job_type=#{jobType} AND j.status IN ('PENDING','RETRY')
                  AND j.next_run_at<=CURRENT_TIMESTAMP(3)
                  AND (j.lease_until IS NULL OR j.lease_until<CURRENT_TIMESTAMP(3))
                  AND (
                    r.lease_owner=#{runtimeOwner}
                    OR (#{allowExpiredRuntime}=TRUE
                      AND (r.task_id IS NULL OR r.lease_owner IS NULL OR r.lease_until<CURRENT_TIMESTAMP(3)))
                  )
                ORDER BY j.id LIMIT 1
              ) candidate
            )
            """)
    int claimRouted(@Param("jobType") String jobType, @Param("owner") String owner,
            @Param("runtimeOwner") String runtimeOwner, @Param("leaseSeconds") long leaseSeconds,
            @Param("allowExpiredRuntime") boolean allowExpiredRuntime);
    @Select("SELECT id,job_type,biz_id,CAST(payload_json AS CHAR) payload,status,idempotency_key,lease_owner,lease_until,attempts,max_attempts,last_error FROM async_job WHERE lease_owner=#{owner} AND status='RUNNING' ORDER BY updated_at DESC LIMIT 1")
    AsyncJob findClaimed(String owner);
    @Update("UPDATE async_job SET status='SUCCEEDED',lease_owner=NULL,lease_until=NULL WHERE id=#{id} AND lease_owner=#{owner} AND status='RUNNING'")
    int complete(@Param("id") long id, @Param("owner") String owner);
    @Update("""
            UPDATE async_job SET status=IF(attempts >= max_attempts,'FAILED','RETRY'),last_error=#{error},
              next_run_at=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL LEAST(60,POW(2,attempts)) SECOND),lease_owner=NULL,lease_until=NULL
            WHERE id=#{id} AND lease_owner=#{owner} AND status='RUNNING'
            """)
    int retryOrFail(@Param("id") long id, @Param("owner") String owner, @Param("error") String error);
    class JobRow {
        public Long id;
        public String jobType;
        public long bizId;
        public String payload, idempotencyKey;
    }
}
