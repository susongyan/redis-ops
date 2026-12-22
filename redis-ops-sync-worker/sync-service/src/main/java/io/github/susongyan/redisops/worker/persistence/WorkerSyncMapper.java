package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.domain.WorkerSyncPrecheckReport;
import io.github.susongyan.redisops.worker.runtime.WorkerControlJob;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

/** Worker-owned SQL access to the shared sync control tables. */
@Mapper
public interface WorkerSyncMapper {
    String TASK_COLUMNS = "id,task_no,relation_id,source_cluster_id,target_cluster_id,purpose,sync_mode,status,tool_type,"
            + "source_db,target_db,CAST(include_patterns_json AS CHAR) include_patterns_json,"
            + "CAST(exclude_patterns_json AS CHAR) exclude_patterns_json,"
            + "CAST(command_policy_json AS CHAR) command_policy_json,reset_mode,rate_limit_ops,"
            + "bandwidth_limit_bytes_per_second,"
            + "spool_limit_bytes,full_apply_concurrency,full_apply_pipeline_size,incremental_apply_pipeline_size,"
            + "buffer_mode,desired_action,write_fenced,"
            + "write_fence_note,blocked_reason,full_sync_epoch,last_rpo_seconds,last_error,version,created_at,"
            + "updated_at,finished_at";

    @Select("SELECT " + TASK_COLUMNS + " FROM sync_task WHERE id=#{taskId}")
    WorkerSyncTask findTask(@Param("taskId") long taskId);

    @Select("<script>SELECT " + TASK_COLUMNS + " FROM sync_task WHERE id IN "
            + "<foreach item='id' collection='taskIds' open='(' separator=',' close=')'>#{id}</foreach></script>")
    List<WorkerSyncTask> findTasks(@Param("taskIds") java.util.Collection<Long> taskIds);

    // Spool retention sweep: terminal tasks whose last row update is older than the grace window,
    // plus anything the platform explicitly flagged via spool_cleanup_requested_at (manual button).
    // updated_at and the timestamp math both live on the DB clock, so the comparison stays correct
    // regardless of the JDBC session timezone.
    @Select("<script>SELECT id FROM sync_task WHERE id IN "
            + "<foreach item='id' collection='ids' open='(' separator=',' close=')'>#{id}</foreach>"
            + " AND ((status IN ('FINISHED','CANCELLED','FAILED')"
            + " AND updated_at&lt;=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL #{graceSeconds} SECOND))"
            + " OR spool_cleanup_requested_at IS NOT NULL)</script>")
    List<Long> findSpoolPurgeTaskIds(@Param("ids") java.util.Collection<Long> ids,
            @Param("graceSeconds") long graceSeconds);

    @Update("UPDATE sync_runtime SET spool_bytes=0 WHERE task_id=#{taskId}")
    void zeroRuntimeSpoolBytes(@Param("taskId") long taskId);

    String EXPIRED_QUERY = "SELECT " + TASK_COLUMNS
            + " FROM sync_task capability_task WHERE id IN (SELECT task_id FROM sync_runtime "
            + "WHERE lease_owner IS NOT NULL AND lease_until<CURRENT_TIMESTAMP(3) ";
    String RECOVERABLE = ") AND status IN ('STARTING','FULL_SYNCING','INCR_SYNCING','CAUGHT_UP','RESUMING') "
            // RESUMING + RESTART_FULL belongs to the routed restart, even when its job is delayed.
            // Older workers left that action on running tasks after the restart succeeded (ADR-058).
            + "AND (desired_action IS NULL OR desired_action<>'RESTART_FULL' "
            + "OR status IN ('FULL_SYNCING','INCR_SYNCING','CAUGHT_UP')) "
            // A STARTING task belongs to its START job, which begins a fresh full sync on the
            // assigned instance. Resuming it here instead has no checkpoint to continue from, so
            // the takeover ends BLOCKED_REQUIRES_FULL_RESYNC before the job even runs - the usual
            // outcome of a start issued while the previous holder's lease is still parked. Once
            // the job is gone (lost with its worker, or out of retries) the task is adoptable
            // again and recover() starts it over.
            + "AND (capability_task.status<>'STARTING' OR NOT EXISTS (SELECT 1 FROM async_job start_job "
            + "WHERE start_job.job_type='SYNC_START' AND start_job.biz_id=capability_task.id "
            + "AND start_job.status IN ('PENDING','RETRY','RUNNING'))) "
            + "AND " + WorkerPolicySql.SUPPORTED
            + " ORDER BY (SELECT lease_until FROM sync_runtime WHERE task_id=capability_task.id),id LIMIT #{limit}";

    @Select(EXPIRED_QUERY + RECOVERABLE)
    List<WorkerSyncTask> findExpiredRecoverableTasks(@Param("limit") int limit);

    // Apply preference *before* LIMIT. A remote candidate must not hide an eligible local one.
    String ORIGINAL_WORKER = "AND (capability_task.status='STARTING' "
            + "OR TIMESTAMPDIFF(MICROSECOND,lease_until,CURRENT_TIMESTAMP(3)) DIV 1000>=#{affinityMs} "
            + "OR NOT EXISTS (SELECT 1 FROM sync_worker_registry w "
            + "WHERE w.heartbeat_at>=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL #{staleSeconds} SECOND) "
            + "AND CAST(w.instance_name AS BINARY)<>CAST(#{instanceName} AS BINARY) "
            + "AND CAST(lease_owner AS BINARY)=CAST(CONCAT(w.instance_name,'-',RIGHT(lease_owner,36)) AS BINARY) "
            + "AND IS_UUID(RIGHT(lease_owner,36)))) ";

    @Select(EXPIRED_QUERY + ORIGINAL_WORKER + RECOVERABLE)
    List<WorkerSyncTask> findRecoverableWithPreference(@Param("limit") int limit,
            @Param("instanceName") String instanceName, @Param("affinityMs") long affinityMs,
            @Param("staleSeconds") long staleSeconds);

    @Select("""
            SELECT task_id,runtime_id,lease_owner,lease_until,fencing_generation,phase,heartbeat_at,spool_bytes,
              target_fence_generation,fence_published_at,takeover_count,recovery_action,last_error,started_at,updated_at
            FROM sync_runtime WHERE task_id=#{taskId}
            """)
    WorkerSyncRuntime findRuntime(@Param("taskId") long taskId);

    @Insert("INSERT IGNORE INTO sync_runtime(task_id,runtime_id,phase) VALUES(#{taskId},#{runtimeId},'IDLE')")
    void ensureRuntime(@Param("taskId") long taskId, @Param("runtimeId") String runtimeId);

    // Three phases under a live lease have no worker behind them: BLOCKED/FAILED belong to a
    // torn-down runner that is still managed and keeps renewing the lease until its instance goes
    // away, SHUTDOWN to a runner parked by its instance's shutdown and never renewed again. A new
    // attempt (the platform start that supersedes it, typically right after a worker restart) may
    // claim the runtime at once instead of waiting for the lease to expire: from that moment on
    // the task was adoptable by every worker's recovery scan. The old holder, if any, drops out on
    // its next renewal, which no longer matches the lease owner.
    @Update("""
            UPDATE sync_runtime SET runtime_id=#{runtimeId},worker_ip=#{workerIp},worker_ip_runtime_id=#{runtimeId},
              takeover_count=takeover_count+IF(lease_owner IS NOT NULL AND lease_owner<>#{owner},1,0),
              recovery_action=IF(lease_owner IS NULL,'INITIAL_CLAIM','TAKEOVER_CLAIMED'),
              phase=IF(lease_owner IS NULL,'CLAIMED','TAKEOVER_CLAIMED'),lease_owner=#{owner},
              lease_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL #{leaseSeconds} SECOND),
              fencing_generation=fencing_generation+1,heartbeat_at=CURRENT_TIMESTAMP(3),
              started_at=COALESCE(started_at,CURRENT_TIMESTAMP(3))
            WHERE task_id=#{taskId} AND (lease_owner=#{owner} OR lease_until IS NULL OR lease_until<CURRENT_TIMESTAMP(3)
              OR phase IN ('BLOCKED','FAILED','SHUTDOWN'))
              AND EXISTS (SELECT 1 FROM sync_task capability_task WHERE capability_task.id=sync_runtime.task_id AND
            """
            + WorkerPolicySql.SUPPORTED + ")")
    int claimRuntime(@Param("taskId") long taskId, @Param("runtimeId") String runtimeId,
            @Param("owner") String owner, @Param("leaseSeconds") long leaseSeconds,
            @Param("workerIp") String workerIp);

    record FlushIntent(boolean started, long version) {
    }

    // Lock both rows for this intent. A limits edit may change the version, but a normal
    // RESUMING request must never authorize a reset. Null means no matching intent.
    @Select("""
            SELECT IF(r.flush_started_epoch=CAST(#{expected.fullSyncEpoch} AS BINARY),1,0) started,t.version
            FROM sync_runtime r JOIN sync_task t ON t.id=r.task_id
            WHERE r.task_id=#{expected.id} AND t.reset_mode='FLUSH'
              AND t.full_sync_epoch=CAST(#{expected.fullSyncEpoch} AS BINARY)
              AND t.target_cluster_id=#{expected.targetClusterId} AND t.target_db=#{expected.targetDb}
              AND t.status=CAST(#{expected.status} AS BINARY)
              AND ((t.status='STARTING' AND CAST(t.desired_action AS BINARY) IN ('START','RATE_LIMIT'))
                OR (t.status='RESUMING' AND CAST(t.desired_action AS BINARY)='RESTART_FULL'))
            FOR UPDATE
            """)
    FlushIntent lockTargetFlushIntent(@Param("expected") WorkerSyncTask expected);

    // A takeover changes runtime_id without changing the task version. Lock both rows before
    // reading the database clock. Never hold either lock across runner or Redis calls.
    @Select("""
            SELECT t.version FROM sync_task t LEFT JOIN sync_runtime r ON r.task_id=t.id
            WHERE t.id=#{taskId} AND t.version=#{version} FOR UPDATE
            """)
    Long lockStartupVersion(@Param("taskId") long taskId, @Param("version") long version);

    @Select("""
            SELECT CASE WHEN #{runtimeId} IS NULL THEN
                (r.lease_owner IS NULL OR r.lease_until<CURRENT_TIMESTAMP(3)
                  OR r.phase IN ('BLOCKED','FAILED','SHUTDOWN'))
              ELSE (r.runtime_id=CAST(#{runtimeId} AS BINARY) AND r.lease_owner=CAST(#{owner} AS BINARY)
                  AND r.lease_until>CURRENT_TIMESTAMP(3)) END
            FROM sync_task t LEFT JOIN sync_runtime r ON r.task_id=t.id WHERE t.id=#{taskId} FOR UPDATE
            """)
    Boolean ownsStartup(@Param("taskId") long taskId, @Param("runtimeId") String runtimeId,
            @Param("owner") String owner);

    // CURRENT_TIMESTAMP is fixed at statement start. Check it only after acquiring both locks.
    String LIVE_FLUSH_CLAIM = """
            WHERE r.task_id=#{taskId} AND r.runtime_id=CAST(#{runtimeId} AS BINARY)
              AND r.lease_owner=CAST(#{owner} AS BINARY) AND r.lease_until>CURRENT_TIMESTAMP(3)
            """;

    @Update("UPDATE sync_runtime r SET flush_started_epoch=#{epoch} " + LIVE_FLUSH_CLAIM
            + " AND NOT (r.flush_started_epoch <=> CAST(#{epoch} AS BINARY))")
    int markTargetFlush(@Param("taskId") long taskId, @Param("runtimeId") String runtimeId,
            @Param("owner") String owner, @Param("epoch") String epoch);

    @Update("""
            UPDATE sync_task t JOIN sync_runtime r ON r.task_id=t.id
            SET t.status='FAILED',t.blocked_reason=NULL,t.last_error=#{error},t.finished_at=NULL,t.version=t.version+1
            """ + LIVE_FLUSH_CLAIM + " AND t.version=#{version} AND r.flush_started_epoch=CAST(#{epoch} AS BINARY)")
    int failRepeatedFlush(@Param("taskId") long taskId, @Param("runtimeId") String runtimeId,
            @Param("owner") String owner, @Param("epoch") String epoch, @Param("version") long version,
            @Param("error") String error);

    @Update("""
            UPDATE sync_runtime SET lease_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL #{leaseSeconds} SECOND),
              phase=#{phase},spool_bytes=#{spoolBytes},heartbeat_at=CURRENT_TIMESTAMP(3)
            WHERE task_id=#{taskId} AND runtime_id=#{runtimeId} AND lease_owner=#{owner}
              AND lease_until>=CURRENT_TIMESTAMP(3)
            """)
    int renewRuntime(@Param("taskId") long taskId, @Param("runtimeId") String runtimeId, @Param("owner") String owner,
            @Param("leaseSeconds") long leaseSeconds, @Param("phase") String phase,
            @Param("spoolBytes") long spoolBytes);

    @Update("""
            UPDATE sync_runtime SET lease_owner=NULL,lease_until=NULL,phase=#{phase},last_error=#{error},
              heartbeat_at=CURRENT_TIMESTAMP(3)
            WHERE task_id=#{taskId} AND runtime_id=#{runtimeId} AND lease_owner=#{owner}
            """)
    int releaseRuntime(@Param("taskId") long taskId, @Param("runtimeId") String runtimeId, @Param("owner") String owner,
            @Param("phase") String phase, @Param("error") String error);

    /**
     * Graceful-shutdown counterpart of {@link #releaseRuntime}: keeps lease_owner/lease_until so
     * the lease expires on its own and any worker's recovery scan can re-adopt the task. Clearing
     * the owner at shutdown is what stranded running tasks after every worker restart.
     */
    @Update("""
            UPDATE sync_runtime SET phase=#{phase},last_error=#{error},heartbeat_at=CURRENT_TIMESTAMP(3)
            WHERE task_id=#{taskId} AND runtime_id=#{runtimeId} AND lease_owner=#{owner}
            """)
    int parkRuntime(@Param("taskId") long taskId, @Param("runtimeId") String runtimeId, @Param("owner") String owner,
            @Param("phase") String phase, @Param("error") String error);

    // Check the previous status before assigning it. Consume the intent on restart, and remove a
    // legacy marker on takeover so a second crash in RESUMING cannot strand the task again.
    @Update("""
            UPDATE sync_task SET desired_action=CASE WHEN desired_action='RESTART_FULL' AND
              ((status='RESUMING' AND #{status}='FULL_SYNCING') OR
               (status IN ('FULL_SYNCING','INCR_SYNCING','CAUGHT_UP') AND #{status}='RESUMING'))
              THEN NULL ELSE desired_action END,
              status=#{status},blocked_reason=#{blockedReason},
              last_rpo_seconds=COALESCE(#{rpoSeconds},last_rpo_seconds),last_error=#{error},
              finished_at=CASE WHEN #{status} IN ('FINISHED','CANCELLED') THEN CURRENT_TIMESTAMP(3) ELSE NULL END,
              version=version+1
            WHERE id=#{taskId} AND version=#{version}
            """)
    int transitionTask(@Param("taskId") long taskId, @Param("version") long version,
            @Param("status") String status, @Param("rpoSeconds") Long rpoSeconds,
            @Param("blockedReason") String blockedReason, @Param("error") String error);

    /**
     * The task's RPO is an observation of the runner's sampler, not a versioned field: the latest
     * sample is mirrored into it, empty included, so a transition cannot leave the RPO of an
     * earlier catch-up on the task (ADR-043).
     */
    @Update("""
            UPDATE sync_task SET last_rpo_seconds=#{rpoSeconds} WHERE id=#{taskId}
            """)
    int updateTaskRpo(@Param("taskId") long taskId, @Param("rpoSeconds") Long rpoSeconds);

    @Insert("""
            INSERT INTO sync_task_event(task_id,from_status,to_status,operator_id,message)
            VALUES(#{taskId},#{fromStatus},#{toStatus},#{operator},#{message})
            """)
    void insertEvent(@Param("taskId") long taskId, @Param("fromStatus") String fromStatus,
            @Param("toStatus") String toStatus, @Param("operator") String operator,
            @Param("message") String message);

    @Update("""
            UPDATE sync_runtime SET phase=#{phase},
              target_fence_generation=COALESCE(#{targetFenceGeneration},target_fence_generation),
              fence_published_at=COALESCE(#{fencePublishedAt},fence_published_at),
              recovery_action=COALESCE(#{recoveryAction},recovery_action),last_error=#{error}
            WHERE task_id=#{taskId} AND lease_owner=#{owner} AND fencing_generation=#{targetFenceGeneration}
            """)
    int updateRuntimeObservation(@Param("taskId") long taskId, @Param("owner") String owner,
            @Param("phase") String phase, @Param("targetFenceGeneration") Long targetFenceGeneration,
            @Param("fencePublishedAt") java.time.Instant fencePublishedAt,
            @Param("recoveryAction") String recoveryAction, @Param("error") String error);

    String LIVE_JOB_LEASE = """
            AND lease_owner=CAST(#{leaseOwner} AS BINARY) AND status='RUNNING'
            AND lease_until>CURRENT_TIMESTAMP(3)
            """;
    String LIVE_PRECHECK = "id=#{id} AND job_type='SYNC_PRECHECK' AND biz_id=#{taskId} " + LIVE_JOB_LEASE;
    String LATEST_PRECHECK = """
            NOT EXISTS (SELECT 1 FROM async_job newer WHERE newer.id>#{id}
              AND newer.biz_id=#{taskId} AND newer.job_type='SYNC_PRECHECK')
            """;

    @Select("SELECT EXISTS (SELECT 1 FROM async_job WHERE " + LIVE_PRECHECK + " AND " + LATEST_PRECHECK
            + " AND EXISTS (SELECT 1 FROM sync_task WHERE id=#{taskId} AND status='CHECKING'))")
    boolean precheckCurrent(WorkerControlJob job);

    @Select("SELECT id FROM async_job WHERE " + LIVE_PRECHECK + " FOR UPDATE")
    Long lockPrecheckJob(WorkerControlJob job);

    @Select("SELECT version FROM sync_task WHERE id=#{taskId} AND status='CHECKING' FOR UPDATE")
    Long lockCheckingVersion(@Param("taskId") long taskId);

    @Select("SELECT " + LATEST_PRECHECK)
    boolean latestPrecheckJob(WorkerControlJob job);

    @Update("UPDATE async_job SET status='SUCCEEDED',lease_owner=NULL,lease_until=NULL WHERE " + LIVE_PRECHECK)
    int completePrecheck(WorkerControlJob job);

    String LIVE_PAUSE = "id=#{id} AND job_type='SYNC_PAUSE' AND biz_id=#{taskId} " + LIVE_JOB_LEASE;
    String LATEST_PAUSE = """
            NOT EXISTS (SELECT 1 FROM async_job newer WHERE newer.id>#{id}
              AND newer.biz_id=#{taskId} AND newer.job_type='SYNC_PAUSE')
            """;
    String PAUSE_INTENT = "t.id=#{taskId} AND t.status='PAUSING' AND t.desired_action='PAUSE'";

    @Select("SELECT EXISTS (SELECT 1 FROM async_job WHERE " + LIVE_PAUSE + " AND " + LATEST_PAUSE
            + " AND EXISTS (SELECT 1 FROM sync_task t WHERE " + PAUSE_INTENT + "))")
    boolean pauseCurrent(WorkerControlJob job);

    @Select("SELECT id FROM async_job WHERE " + LIVE_PAUSE + " FOR UPDATE")
    Long lockPauseJob(WorkerControlJob job);

    @Select("SELECT t.version FROM sync_task t LEFT JOIN sync_runtime r ON r.task_id=t.id WHERE "
            + PAUSE_INTENT + " FOR UPDATE")
    Long lockPausingVersion(@Param("taskId") long taskId);

    @Select("SELECT " + LATEST_PAUSE)
    boolean latestPauseJob(WorkerControlJob job);

    // Check the clock after acquiring both row locks. Neither SHUTDOWN nor a PAUSED
    // heartbeat proves lease loss or successful completion of this pause request.
    @Select("""
            SELECT (r.lease_owner IS NULL AND r.lease_until IS NULL) OR r.lease_until<CURRENT_TIMESTAMP(3)
            FROM sync_task t LEFT JOIN sync_runtime r ON r.task_id=t.id WHERE t.id=#{taskId} FOR UPDATE
            """)
    Boolean pauseLeaseAbsent(@Param("taskId") long taskId);

    @Update("UPDATE async_job SET status='SUCCEEDED',lease_owner=NULL,lease_until=NULL WHERE " + LIVE_PAUSE)
    int completePause(WorkerControlJob job);

    @Insert("""
            INSERT INTO sync_precheck_report(task_id,status,report_json,checked_at,valid_until)
            VALUES(#{taskId},#{status},CAST(#{reportJson} AS JSON),#{checkedAt},#{validUntil})
            """)
    @org.apache.ibatis.annotations.Options(useGeneratedKeys = true, keyProperty = "id")
    void insertPrecheck(PrecheckRow row);

    @Select("""
            SELECT CASE WHEN status<>'PASSED' OR valid_until IS NULL OR valid_until<=CURRENT_TIMESTAMP(3)
              THEN 1 ELSE 0 END
            FROM sync_precheck_report
            WHERE task_id=#{taskId}
            ORDER BY id DESC LIMIT 1
            """)
    Integer latestPrecheckExpired(@Param("taskId") long taskId);

    @Insert("""
            INSERT INTO sync_channel_checkpoint(task_id,channel_id,source_node_id,slot_ranges,replication_id,
              received_offset,applied_offset,status,last_heartbeat_at)
            VALUES(#{taskId},#{channelId},#{sourceNode},#{slotRangesJson},#{replicationId},#{receivedOffset},
              #{appliedOffset},#{status},#{updatedAt})
            ON DUPLICATE KEY UPDATE source_node_id=VALUES(source_node_id),slot_ranges=VALUES(slot_ranges),
              replication_id=VALUES(replication_id),received_offset=VALUES(received_offset),
              applied_offset=VALUES(applied_offset),status=VALUES(status),last_heartbeat_at=VALUES(last_heartbeat_at)
            """)
    void upsertChannel(io.github.susongyan.redisops.worker.domain.WorkerSyncChannelCheckpoint checkpoint);

    @Insert("""
            INSERT INTO sync_metric_snapshot(task_id,channel_id,timestamp_lag_seconds,estimated_lag_seconds,
              offset_gap_bytes,backlog_bytes,source_bytes_per_second,target_apply_bytes_per_second,
              catch_up_eta_seconds,calculation_method,confidence,collected_at)
            VALUES(#{taskId},#{channelId},#{rpoSeconds},#{estimatedLagSeconds},#{replicationOffsetGap},#{backlogBytes},
              #{sourceBytesPerSecond},#{targetBytesPerSecond},#{catchUpEtaSeconds},#{rpoMethod},#{confidence},#{capturedAt})
            """)
    void insertMetric(io.github.susongyan.redisops.worker.domain.WorkerSyncMetricSnapshot metric);

    @Insert("""
            INSERT INTO sync_full_progress(task_id,full_sync_epoch,channel_id,lane,stage,total_bytes,received_bytes,
              parsed_bytes,total_keys,parsed_keys,applied_keys,applied_bytes,split_keys,split_bytes,
              split_skipped_keys,split_skipped_bytes,status,started_at)
            VALUES(#{taskId},#{fullSyncEpoch},#{channelId},#{lane},#{stage},#{totalBytes},#{receivedBytes},
              #{parsedBytes},#{totalKeys},#{parsedKeys},#{appliedKeys},#{appliedBytes},#{splitKeys},#{splitBytes},
              #{splitSkippedKeys},#{splitSkippedBytes},#{status},#{startedAt})
            ON DUPLICATE KEY UPDATE stage=VALUES(stage),total_bytes=COALESCE(VALUES(total_bytes),total_bytes),
              received_bytes=GREATEST(received_bytes,VALUES(received_bytes)),
              parsed_bytes=GREATEST(parsed_bytes,VALUES(parsed_bytes)),
              total_keys=COALESCE(VALUES(total_keys),total_keys),
              parsed_keys=GREATEST(parsed_keys,VALUES(parsed_keys)),
              applied_keys=GREATEST(applied_keys,VALUES(applied_keys)),
              applied_bytes=GREATEST(applied_bytes,VALUES(applied_bytes)),
              split_keys=GREATEST(split_keys,VALUES(split_keys)),
              split_bytes=GREATEST(split_bytes,VALUES(split_bytes)),
              split_skipped_keys=GREATEST(split_skipped_keys,VALUES(split_skipped_keys)),
              split_skipped_bytes=GREATEST(split_skipped_bytes,VALUES(split_skipped_bytes)),status=VALUES(status)
            """)
    void upsertFullProgress(io.github.susongyan.redisops.worker.domain.WorkerSyncFullProgress progress);

    // The primary key is (task_id, full_sync_epoch, channel_id, lane): the delete is a prefix range.
    @Delete("DELETE FROM sync_full_progress WHERE task_id=#{taskId} AND full_sync_epoch=#{fullSyncEpoch} "
            + "AND channel_id=#{channelId}")
    void deleteFullProgress(@Param("taskId") long taskId, @Param("fullSyncEpoch") String fullSyncEpoch,
            @Param("channelId") String channelId);

    // lane -1 is the aggregate row every channel writes from the first byte of its RDB on; a channel
    // that never reported has no row and is not seen here (ADR-052).
    @Select("SELECT COUNT(*) FROM sync_full_progress WHERE task_id=#{taskId} "
            + "AND full_sync_epoch=#{fullSyncEpoch} AND lane=-1 AND status<>'COMPLETED'")
    int countUnfinishedFullProgress(@Param("taskId") long taskId, @Param("fullSyncEpoch") String fullSyncEpoch);

    class PrecheckRow {
        public Long id;
        public long taskId;
        public String status, reportJson;
        public java.time.Instant checkedAt, validUntil;

        static PrecheckRow from(WorkerSyncPrecheckReport report) {
            PrecheckRow row = new PrecheckRow();
            row.taskId = report.taskId();
            row.status = report.status();
            row.reportJson = report.reportJson();
            row.checkedAt = report.checkedAt();
            row.validUntil = report.validUntil();
            return row;
        }
    }
}
