package io.github.susongyan.redisops.platform.infrastructure.persistence;

import io.github.susongyan.redisops.platform.domain.sync.*;
import org.apache.ibatis.annotations.*;
import java.util.List;

@Mapper
public interface SyncMapper {
    // Timezone convention (see ../CONTRACT.md 契约 7): every DATETIME column in the shared schema is
    // written with one label — the +08 session wall clock. CURRENT_TIMESTAMP defaults, lease/heartbeat
    // math and Java Instant parameters all agree, so timestamps are read as-is. This holds only while
    // the JDBC URL carries connectionTimeZone=Asia/Shanghai (or leaves the session default +08);
    // a UTC-labelled session would silently shift every read by 8h.
    String TASK_COLUMNS = "id,task_no,relation_id,source_cluster_id,target_cluster_id,purpose,sync_mode,status,tool_type,"
            +
            "source_db,target_db,CAST(include_patterns_json AS CHAR) include_patterns_json," +
            "CAST(exclude_patterns_json AS CHAR) exclude_patterns_json," +
            "CAST(command_policy_json AS CHAR) command_policy_json,reset_mode,rate_limit_ops,bandwidth_limit_bytes_per_second,"
            +
            "spool_limit_bytes,full_apply_concurrency,full_apply_pipeline_size,incremental_apply_pipeline_size,"
            + "buffer_mode,desired_action,write_fenced,"
            + "write_fence_note,blocked_reason,assigned_worker,full_sync_epoch," +
            "last_rpo_seconds,last_error,version,created_at,updated_at,finished_at";
    String SWITCH_COLUMNS = "id,relation_id,old_primary_cluster_id,old_standby_cluster_id,stopped_task_id,reverse_task_id,status,operator_id AS operator,source_write_fenced,source_fence_note,last_error,version,created_at,updated_at,confirmed_at,CAST(operator_snapshot AS CHAR) operatorSnapshot";
    @Insert("""
            INSERT INTO sync_task(task_no,relation_id,source_cluster_id,target_cluster_id,purpose,sync_mode,status,
              tool_type,source_db,target_db,include_patterns_json,exclude_patterns_json,command_policy_json,rate_limit_ops,
              bandwidth_limit_bytes_per_second,spool_limit_bytes,desired_action,write_fenced,write_fence_note,
              full_apply_concurrency,full_apply_pipeline_size,incremental_apply_pipeline_size,buffer_mode,blocked_reason,
              full_sync_epoch,last_rpo_seconds,
              last_error,finished_at)
            VALUES(#{taskNo},#{relationId},#{sourceClusterId},#{targetClusterId},#{purpose},#{syncMode},#{status},
              #{toolType},#{sourceDb},#{targetDb},CAST(#{includePatternsJson} AS JSON),CAST(#{excludePatternsJson} AS JSON),
              CAST(#{commandPolicyJson} AS JSON),
              #{rateLimitOps},#{bandwidthLimitBytesPerSecond},#{spoolLimitBytes},#{desiredAction},#{writeFenced},
              #{writeFenceNote},#{fullApplyConcurrency},#{fullApplyPipelineSize},#{incrementalApplyPipelineSize},
              #{bufferMode},#{blockedReason},#{fullSyncEpoch},
              #{lastRpoSeconds},#{lastError},#{finishedAt})
            """)
    @Options(useGeneratedKeys = true, keyProperty = "id")
    void insertTask(TaskRow row);
    @Select("SELECT " + TASK_COLUMNS + " FROM sync_task WHERE id=#{id}")
    SyncTask findTask(long id);
    @Select("<script>SELECT " + TASK_COLUMNS
            + " FROM sync_task <if test='relationId != null'>WHERE relation_id=#{relationId}</if> ORDER BY id DESC</script>")
    List<SyncTask> findTasks(Long relationId);
    @Select("SELECT " + TASK_COLUMNS + " FROM sync_task WHERE relation_id=#{relationId} ORDER BY id DESC LIMIT 1")
    SyncTask findLatestTask(long relationId);
    @Update("""
            UPDATE sync_task SET
              dispatch_owner=IF((assigned_worker <=> #{row.assignedWorker}) AND (full_sync_epoch <=> #{row.fullSyncEpoch})
                AND (desired_action <=> #{row.desiredAction}),dispatch_owner,NULL),
              dispatch_kind=IF(dispatch_owner IS NULL,NULL,dispatch_kind),
              dispatch_job_id=IF(dispatch_owner IS NULL,NULL,dispatch_job_id),
              dispatch_until=IF(dispatch_owner IS NULL,NULL,dispatch_until),
              status=#{row.status},desired_action=#{row.desiredAction},write_fenced=#{row.writeFenced},
              write_fence_note=#{row.writeFenceNote},blocked_reason=#{row.blockedReason},assigned_worker=#{row.assignedWorker},full_sync_epoch=#{row.fullSyncEpoch},
              rate_limit_ops=#{row.rateLimitOps},bandwidth_limit_bytes_per_second=#{row.bandwidthLimitBytesPerSecond},
              spool_limit_bytes=#{row.spoolLimitBytes},full_apply_concurrency=#{row.fullApplyConcurrency},
              full_apply_pipeline_size=#{row.fullApplyPipelineSize},
              incremental_apply_pipeline_size=#{row.incrementalApplyPipelineSize},reset_mode=#{row.resetMode},
              buffer_mode=#{row.bufferMode},
              last_rpo_seconds=#{row.lastRpoSeconds},
              last_error=#{row.lastError},
              finished_at=#{row.finishedAt},version=version+1
            WHERE id=#{row.id} AND version=#{version}
            """)
    int updateTask(@Param("row") TaskRow row, @Param("version") long version);
    @Insert("INSERT INTO sync_task_event(task_id,from_status,to_status,operator_id,message,operator_snapshot) VALUES(#{taskId},#{fromStatus},#{toStatus},#{operator},#{message},#{operatorSnapshot})")
    void insertEvent(EventRow row);

    @Update("UPDATE sync_task SET spool_cleanup_requested_at=CURRENT_TIMESTAMP(3) WHERE id=#{taskId}")
    int requestSpoolCleanup(@Param("taskId") long taskId);
    @Select("""
            SELECT id,task_id,from_status,to_status,operator_id AS operator,message,created_at,
            CAST(operator_snapshot AS CHAR) operatorSnapshot
            FROM sync_task_event WHERE task_id=#{taskId}
            ORDER BY created_at DESC,id DESC LIMIT #{limit} OFFSET #{offset}
            """)
    List<SyncTaskEvent> findEvents(@Param("taskId") long taskId, @Param("offset") int offset,
            @Param("limit") int limit);
    @Select("SELECT COUNT(*) FROM sync_task_event WHERE task_id=#{taskId}")
    long countEvents(long taskId);
    @Select("""
            SELECT DISTINCT task_id FROM sync_task_event
            WHERE message LIKE 'SPLIT_KEY_SKIPPED %'
              AND created_at >= DATE_SUB(CURRENT_TIMESTAMP(3), INTERVAL #{windowSeconds} SECOND)
            """)
    List<Long> findSplitSkipTaskIds(@Param("windowSeconds") long windowSeconds);
    @Select("SELECT COUNT(*) FROM sync_task_event WHERE task_id=#{taskId} AND message LIKE 'SPLIT_KEY_SKIPPED %'")
    long countSplitSkips(long taskId);
    @Select("""
            SELECT id,task_id,from_status,to_status,operator_id AS operator,message,created_at,
              CAST(operator_snapshot AS CHAR) operatorSnapshot
            FROM sync_task_event WHERE task_id=#{taskId} AND message LIKE 'SPLIT_KEY_SKIPPED %'
            ORDER BY id LIMIT #{limit}
            """)
    List<SyncTaskEvent> findSplitSkips(@Param("taskId") long taskId, @Param("limit") int limit);
    // Column order matches SyncIntermediateTask constructor (positional MyBatis record mapping).
    // State entry time comes from the latest transition event into the current status (excluding
    // same-status diagnostic/heartbeat events) rather than sync_task.updated_at, which updateTaskRpo
    // refreshes independently; all time math uses DB CURRENT_TIMESTAMP(3) to avoid host-clock skew.
    @Select("""
            SELECT t.id,t.task_no,t.status,t.desired_action,t.assigned_worker,t.reset_mode,
              COALESCE(
                (SELECT MAX(e.created_at) FROM sync_task_event e
                 WHERE e.task_id=t.id AND e.to_status=t.status
                   AND (e.from_status IS NULL OR e.from_status<>e.to_status)),
                t.updated_at
              ) AS entered_at,
              GREATEST(0, TIMESTAMPDIFF(SECOND,
                COALESCE(
                  (SELECT MAX(e.created_at) FROM sync_task_event e
                   WHERE e.task_id=t.id AND e.to_status=t.status
                     AND (e.from_status IS NULL OR e.from_status<>e.to_status)),
                  t.updated_at),
                CURRENT_TIMESTAMP(3))) AS stuck_seconds
            FROM sync_task t
            WHERE t.status IN ('CHECKING','STARTING','RESUMING','PAUSING','STOPPING')
            ORDER BY t.id
            """)
    List<SyncIntermediateTask> findIntermediateTasksWithEntryTime();
    // One query per scan. Full rows are already aggregated per channel. A quiet incremental
    // channel emits metrics even when its offset row is unchanged. Bound the history lookup.
    @Select("""
            SELECT t.id,t.status,r.fencing_generation,t.full_sync_epoch,
              COALESCE(c.channel_id,p.channel_id),c.replication_id,
              COALESCE(c.received_offset,p.received_bytes,0),COALESCE(c.applied_offset,p.applied_bytes,0),
              m.id metric_id,COALESCE(m.offset_gap_bytes,0),COALESCE(m.backlog_bytes,0),r.spool_bytes,
              p.stage,p.status full_status,COALESCE(p.parsed_bytes,0),COALESCE(p.applied_keys,0),CURRENT_TIMESTAMP(3)
            FROM sync_task t JOIN sync_runtime r ON r.task_id=t.id
            LEFT JOIN sync_full_progress p ON t.status='FULL_SYNCING' AND p.task_id=t.id
              AND p.full_sync_epoch=t.full_sync_epoch AND p.lane=-1
            LEFT JOIN sync_channel_checkpoint c ON t.status<>'FULL_SYNCING' AND c.task_id=t.id
              AND c.updated_at>=COALESCE((SELECT MAX(e.created_at) FROM sync_task_event e
                  WHERE e.task_id=t.id AND e.to_status='STARTING'
                    AND (e.from_status IS NULL OR e.from_status<>e.to_status)),t.created_at)
            LEFT JOIN sync_metric_snapshot m ON m.id=(
              SELECT recent.id FROM sync_metric_snapshot recent
              WHERE recent.task_id=t.id AND recent.channel_id=c.channel_id
                AND recent.collected_at>=DATE_SUB(CURRENT_TIMESTAMP(3), INTERVAL #{lookbackSeconds} SECOND)
              ORDER BY recent.collected_at DESC,recent.id DESC LIMIT 1)
            WHERE r.lease_owner IS NOT NULL AND r.lease_until>=CURRENT_TIMESTAMP(3)
              AND t.status IN ('FULL_SYNCING','INCR_SYNCING','CAUGHT_UP')
            ORDER BY t.id,COALESCE(c.channel_id,p.channel_id)
            """)
    List<SyncProgressSample> findRunningProgress(@Param("lookbackSeconds") long lookbackSeconds);

    @Select("""
            SELECT EXISTS(
              SELECT 1 FROM sync_task_event
              WHERE task_id=#{taskId}
                AND message LIKE 'SYNC_TASK_STUCK %'
                AND created_at>=#{enteredAt}
                AND created_at>=DATE_SUB(CURRENT_TIMESTAMP(3), INTERVAL #{cooldownSeconds} SECOND)
            )
            """)
    boolean existsStuckEventSince(@Param("taskId") long taskId, @Param("enteredAt") java.time.Instant enteredAt,
            @Param("cooldownSeconds") long cooldownSeconds);
    @Select("SELECT status FROM sync_task WHERE id=#{taskId} FOR UPDATE")
    SyncTaskStatus lockTaskStatus(@Param("taskId") long taskId);
    @Select("SELECT COUNT(*) FROM sync_task WHERE relation_id=#{relationId} AND status NOT IN ('FINISHED','CANCELLED','FAILED')")
    long countActiveTasks(long relationId);
    // 单向守卫:反向活态任务(terminal()=FINISHED/CANCELLED;FAILED 可复活故计入)。
    // 注意参数语义:查"source→target 的反向"= source 当目标、target 当源。
    @Select("SELECT id FROM sync_task WHERE source_cluster_id=#{target} AND target_cluster_id=#{source} "
            + "AND status NOT IN ('FINISHED','CANCELLED') ORDER BY id LIMIT 1")
    Long findReverseActiveTaskId(@Param("source") long source, @Param("target") long target);
    @Select("SELECT id FROM redis_cluster WHERE id=#{targetClusterId} AND deleted_at IS NULL FOR UPDATE")
    Long lockTargetCluster(@Param("targetClusterId") long targetClusterId);
    // Use the locking-read syntax shared by MySQL and OceanBase MySQL mode.
    // After waiting on the asset, a snapshot read could miss a newly committed intent.
    // An old FLUSH setting alone does not authorize another reset during ordinary resume.
    @Select("""
            SELECT t.id FROM sync_task t
            LEFT JOIN sync_runtime r ON r.task_id=t.id
              AND t.status IN ('CHECKING','READY','FAILED','FINISHED','CANCELLED')
            WHERE t.target_cluster_id=#{targetClusterId} AND t.target_db=#{targetDb} AND t.id<>#{taskId}
              AND (
                (#{flush} AND t.status IN ('STARTING','FULL_SYNCING','INCR_SYNCING','CAUGHT_UP',
                                          'PAUSING','PAUSED','RESUMING','STOPPING','BLOCKED'))
                OR (t.reset_mode='FLUSH' AND (t.status='STARTING'
                    OR (t.status='RESUMING' AND t.desired_action='RESTART_FULL')))
                OR ((#{flush} OR t.reset_mode='FLUSH') AND r.lease_owner IS NOT NULL
                    AND r.lease_until>=CURRENT_TIMESTAMP(3)
                    AND r.phase NOT IN ('BLOCKED','FAILED','SHUTDOWN','LEASE_LOST','FINISHED','CANCELLED'))
              )
            LIMIT 1 LOCK IN SHARE MODE
            """)
    Long findFlushConflict(@Param("taskId") long taskId, @Param("targetClusterId") long targetClusterId,
            @Param("targetDb") int targetDb, @Param("flush") boolean flush);
    @Insert("INSERT INTO switchover(relation_id,old_primary_cluster_id,old_standby_cluster_id,stopped_task_id,reverse_task_id,status,operator_id,source_write_fenced,source_fence_note,last_error,confirmed_at,operator_snapshot) VALUES(#{relationId},#{oldPrimaryClusterId},#{oldStandbyClusterId},#{stoppedTaskId},#{reverseTaskId},#{status},#{operator},#{sourceWriteFenced},#{sourceFenceNote},#{lastError},#{confirmedAt},#{operatorSnapshot})")
    @Options(useGeneratedKeys = true, keyProperty = "id")
    void insertSwitchover(SwitchoverRow row);
    @Select("SELECT " + SWITCH_COLUMNS + " FROM switchover WHERE id=#{id}")
    Switchover findSwitchover(long id);
    @Select("SELECT " + SWITCH_COLUMNS + " FROM switchover WHERE relation_id=#{relationId} ORDER BY id DESC")
    List<Switchover> findSwitchovers(long relationId);
    @Select("SELECT " + SWITCH_COLUMNS
            + " FROM switchover WHERE stopped_task_id=#{taskId} AND status IN ('WAITING_SOURCE_FENCE','DRAINING','WAITING_EXTERNAL_SWITCH') ORDER BY id DESC LIMIT 1")
    Switchover findActiveSwitchoverByTask(long taskId);
    @Update("UPDATE switchover SET reverse_task_id=#{row.reverseTaskId},status=#{row.status},source_write_fenced=#{row.sourceWriteFenced},source_fence_note=#{row.sourceFenceNote},last_error=#{row.lastError},confirmed_at=#{row.confirmedAt},version=version+1 WHERE id=#{row.id} AND version=#{version}")
    int updateSwitchover(@Param("row") SwitchoverRow row, @Param("version") long version);
    @Select("SELECT COUNT(*) FROM switchover WHERE relation_id=#{relationId} AND status IN ('WAITING_SOURCE_FENCE','DRAINING','WAITING_EXTERNAL_SWITCH')")
    long countActiveSwitchovers(long relationId);
    @Insert("""
            INSERT IGNORE INTO sync_runtime(task_id,runtime_id,phase)
            VALUES(#{taskId},#{runtimeId},'IDLE')
            """)
    void ensureRuntime(@Param("taskId") long taskId, @Param("runtimeId") String runtimeId);
    @Update("""
            UPDATE sync_runtime SET runtime_id=#{runtimeId},
              takeover_count=takeover_count+IF(lease_owner IS NOT NULL AND lease_owner<>#{owner},1,0),
              recovery_action=IF(lease_owner IS NULL,'INITIAL_CLAIM','TAKEOVER_CLAIMED'),
              phase=IF(lease_owner IS NULL,'CLAIMED','TAKEOVER_CLAIMED'),
              lease_owner=#{owner},
              lease_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL #{leaseSeconds} SECOND),
              fencing_generation=fencing_generation+1,
              heartbeat_at=CURRENT_TIMESTAMP(3),started_at=COALESCE(started_at,CURRENT_TIMESTAMP(3))
            WHERE task_id=#{taskId} AND (lease_owner=#{owner} OR lease_until IS NULL OR lease_until<CURRENT_TIMESTAMP(3))
            """)
    int claimRuntime(@Param("taskId") long taskId, @Param("runtimeId") String runtimeId,
            @Param("owner") String owner, @Param("leaseSeconds") long leaseSeconds);
    @Update("""
            UPDATE sync_runtime SET lease_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL #{leaseSeconds} SECOND),
              phase=#{phase},spool_bytes=#{spoolBytes},heartbeat_at=CURRENT_TIMESTAMP(3)
            WHERE task_id=#{taskId} AND lease_owner=#{owner} AND lease_until>=CURRENT_TIMESTAMP(3)
            """)
    int renewRuntime(@Param("taskId") long taskId, @Param("owner") String owner,
            @Param("leaseSeconds") long leaseSeconds, @Param("phase") String phase,
            @Param("spoolBytes") long spoolBytes);
    @Update("""
            UPDATE sync_runtime SET lease_owner=NULL,lease_until=NULL,phase=#{phase},last_error=#{error},
              heartbeat_at=CURRENT_TIMESTAMP(3) WHERE task_id=#{taskId} AND lease_owner=#{owner}
            """)
    int releaseRuntime(@Param("taskId") long taskId, @Param("owner") String owner,
            @Param("phase") String phase, @Param("error") String error);
    @Update("""
            UPDATE sync_runtime SET phase=#{phase},
              target_fence_generation=COALESCE(#{targetFenceGeneration},target_fence_generation),
              fence_published_at=COALESCE(#{fencePublishedAt},fence_published_at),
              recovery_action=COALESCE(#{recoveryAction},recovery_action),last_error=#{error}
            WHERE task_id=#{taskId} AND lease_owner=#{owner}
            """)
    int updateRuntimeObservation(@Param("taskId") long taskId, @Param("owner") String owner,
            @Param("phase") String phase, @Param("targetFenceGeneration") Long targetFenceGeneration,
            @Param("fencePublishedAt") java.time.Instant fencePublishedAt,
            @Param("recoveryAction") String recoveryAction, @Param("error") String error);
    @Select("""
            SELECT t.id,t.task_no,t.relation_id,t.source_cluster_id,t.target_cluster_id,t.purpose,t.sync_mode,
              t.status,t.tool_type,t.source_db,t.target_db,
              CAST(t.include_patterns_json AS CHAR) include_patterns_json,
              CAST(t.exclude_patterns_json AS CHAR) exclude_patterns_json,
              CAST(t.command_policy_json AS CHAR) command_policy_json,t.reset_mode,t.rate_limit_ops,
              t.bandwidth_limit_bytes_per_second,t.spool_limit_bytes,t.full_apply_concurrency,
              t.full_apply_pipeline_size,t.incremental_apply_pipeline_size,t.buffer_mode,t.desired_action,t.write_fenced,
              t.write_fence_note,t.blocked_reason,
              t.full_sync_epoch,t.last_rpo_seconds,t.last_error,t.version,
              t.created_at,t.updated_at,t.finished_at
            FROM sync_task t
            JOIN sync_runtime r ON r.task_id=t.id
            WHERE r.lease_owner IS NOT NULL AND r.lease_until<CURRENT_TIMESTAMP(3)
              AND t.status IN ('STARTING','FULL_SYNCING','INCR_SYNCING','CAUGHT_UP','RESUMING')
            ORDER BY r.lease_until,t.id LIMIT #{limit}
            """)
    List<SyncTask> findExpiredRecoverableTasks(@Param("limit") int limit);
    @Select("""
            SELECT task_id,runtime_id,lease_owner,lease_until,fencing_generation,phase,
              heartbeat_at,spool_bytes,target_fence_generation,fence_published_at,takeover_count,recovery_action,last_error,
              started_at,updated_at
            FROM sync_runtime WHERE task_id=#{taskId}
            """)
    SyncRuntime findRuntime(long taskId);

    @Select("""
            <script>
            SELECT t.id task_id,r.runtime_id,r.lease_owner,
              CASE WHEN r.worker_ip_runtime_id=r.runtime_id THEN r.worker_ip ELSE NULL END worker_ip,
              r.phase,r.heartbeat_at,r.lease_until,
              CASE WHEN r.lease_owner IS NULL THEN 'UNASSIGNED'
                   WHEN r.lease_until IS NULL OR r.lease_until &lt;= CURRENT_TIMESTAMP(3) THEN 'EXPIRED'
                   ELSE 'VALID' END lease_status
            FROM sync_task t LEFT JOIN sync_runtime r ON r.task_id=t.id WHERE t.id IN
            <foreach collection="taskIds" item="id" open="(" separator="," close=")">#{id}</foreach>
            ORDER BY t.id
            </script>
            """)
    List<SyncWorkerAssignment> findWorkerAssignments(@Param("taskIds") List<Long> taskIds);
    // Column order must match the SyncWorkerInstance constructor: MyBatis maps this record by
    // constructor argument types in column order (no arg-name-based mapping configured).
    // A downgraded worker with the same instance name updates only heartbeat_at (ADR-065).
    String WORKER_SELECT = """
            SELECT instance_name,worker_ip,worker_port,version,started_at,heartbeat_at,
              heartbeat_at>=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL #{staleSeconds} SECOND) online,
              CASE WHEN location_reported_at=heartbeat_at THEN region_code END region_code,
              CASE WHEN location_reported_at=heartbeat_at THEN idc_code END idc_code,
            """;
    @Select(WORKER_SELECT + "CASE WHEN " + SyncDispatchMapper.ONLINE
            + " THEN COALESCE(active.running,0) END running_tasks, CASE WHEN " + SyncDispatchMapper.ONLINE
            + " THEN w.max_tasks END max_tasks " + SyncDispatchMapper.WORKERS_WITH_RUNNING + " ORDER BY instance_name")
    List<SyncWorkerInstance> findWorkers(@Param("staleSeconds") long staleSeconds);
    // Single-instance validation needs liveness only. Avoid scanning leases on the submission path.
    @Select(WORKER_SELECT
            + "NULL running_tasks,NULL max_tasks FROM sync_worker_registry WHERE instance_name=#{instanceName}")
    SyncWorkerInstance findWorker(@Param("instanceName") String instanceName,
            @Param("staleSeconds") long staleSeconds);
    // Column order matches the SyncWorkerRuntimeRow constructor (positional MyBatis mapping).
    @Select("SELECT r.task_id,t.task_no,t.status,r.lease_owner,r.phase,r.spool_bytes,r.lease_until,"
            + "r.updated_at,"
            + "t.assigned_worker FROM sync_runtime r JOIN sync_task t ON t.id=r.task_id"
            // Terminal tasks never release their runtime owner, so lease_owner alone would list
            // long-dead runs. Include active states plus PAUSED/BLOCKED (which keep leases for
            // in-place resume / local spool affinity; BLOCKED zombies release their concurrency
            // slot once torn down, per ADR-050).
            + " WHERE r.lease_owner IS NOT NULL"
            + " AND t.status IN ('STARTING','FULL_SYNCING','INCR_SYNCING','CAUGHT_UP','RESUMING','PAUSED','BLOCKED')"
            + " ORDER BY r.lease_owner,r.task_id")
    List<SyncWorkerRuntimeRow> findWorkerRuntimes();
    // Time math stays DB-side (DATE_SUB on CURRENT_TIMESTAMP) so staleness always compares
    // against the same clock that wrote the columns.
    @Delete("DELETE FROM sync_worker_registry WHERE heartbeat_at<DATE_SUB(CURRENT_TIMESTAMP(3),"
            + "INTERVAL #{retentionSeconds} SECOND)")
    int purgeOfflineWorkers(@Param("retentionSeconds") long retentionSeconds);
    @Select("""
            SELECT id,task_id,channel_id,source_node_id,slot_ranges,replication_id,received_offset,applied_offset,
              status,last_heartbeat_at,updated_at
              FROM sync_channel_checkpoint WHERE task_id=#{taskId} ORDER BY id
            """)
    List<SyncChannelCheckpoint> findChannels(long taskId);
    @Insert("""
            INSERT INTO sync_channel_checkpoint(task_id,channel_id,source_node_id,slot_ranges,replication_id,
              received_offset,applied_offset,status,last_heartbeat_at)
            VALUES(#{taskId},#{channelId},#{sourceNodeId},#{slotRanges},#{replicationId},#{receivedOffset},
              #{appliedOffset},#{status},#{lastHeartbeatAt})
            ON DUPLICATE KEY UPDATE source_node_id=VALUES(source_node_id),slot_ranges=VALUES(slot_ranges),
              replication_id=VALUES(replication_id),received_offset=VALUES(received_offset),
              applied_offset=VALUES(applied_offset),status=VALUES(status),last_heartbeat_at=VALUES(last_heartbeat_at)
            """)
    void upsertChannel(SyncChannelCheckpoint checkpoint);
    // Match WorkerSyncMapper.latestPrecheckExpired even when successive workers' clocks differ.
    @Select("""
            SELECT id,task_id,status,CAST(report_json AS CHAR) report_json,checked_at,valid_until
            FROM sync_precheck_report WHERE task_id=#{taskId} ORDER BY id DESC LIMIT 1
            """)
    SyncPrecheckReport findLatestPrecheck(long taskId);
    @Insert("""
            INSERT INTO sync_precheck_report(task_id,status,report_json,checked_at,valid_until)
            VALUES(#{taskId},#{status},CAST(#{reportJson} AS JSON),#{checkedAt},#{validUntil})
            """)
    @Options(useGeneratedKeys = true, keyProperty = "id")
    void insertPrecheck(SyncPrecheckReportRow row);
    @Select("""
            SELECT id,task_id,channel_id,timestamp_lag_seconds,estimated_lag_seconds,offset_gap_bytes,
              backlog_bytes,source_bytes_per_second,target_apply_bytes_per_second,catch_up_eta_seconds,
              calculation_method,confidence,collected_at
            FROM sync_metric_snapshot WHERE task_id=#{taskId} ORDER BY collected_at DESC LIMIT #{limit}
            """)
    List<SyncMetricSnapshot> findMetrics(@Param("taskId") long taskId, @Param("limit") int limit);
    @Insert("""
            INSERT INTO sync_metric_snapshot(task_id,channel_id,timestamp_lag_seconds,estimated_lag_seconds,
              offset_gap_bytes,backlog_bytes,source_bytes_per_second,target_apply_bytes_per_second,
              catch_up_eta_seconds,calculation_method,confidence,collected_at)
            VALUES(#{taskId},#{channelId},#{timestampLagSeconds},#{estimatedLagSeconds},#{offsetGapBytes},
              #{backlogBytes},#{sourceBytesPerSecond},#{targetApplyBytesPerSecond},#{catchUpEtaSeconds},
              #{calculationMethod},#{confidence},#{collectedAt})
            """)
    void insertMetric(SyncMetricSnapshot metric);
    @Select("""
            SELECT p.id,p.task_id,p.full_sync_epoch,p.channel_id,p.lane,p.stage,p.total_bytes,p.received_bytes,
              p.parsed_bytes,p.total_keys,
              p.parsed_keys,p.applied_keys,p.applied_bytes,p.split_keys,p.split_bytes,
              p.split_skipped_keys,p.split_skipped_bytes,p.status,p.started_at,p.updated_at
            FROM sync_full_progress p JOIN sync_task t ON t.id=p.task_id
            WHERE p.task_id=#{taskId} AND p.full_sync_epoch=t.full_sync_epoch
            ORDER BY p.channel_id,p.lane
            """)
    List<SyncFullProgress> findFullProgress(long taskId);
    @Insert("""
            INSERT INTO sync_full_progress(task_id,full_sync_epoch,channel_id,lane,stage,total_bytes,received_bytes,
              parsed_bytes,total_keys,parsed_keys,applied_keys,applied_bytes,split_keys,split_bytes,
              split_skipped_keys,split_skipped_bytes,status,started_at)
            VALUES(#{taskId},#{fullSyncEpoch},#{channelId},#{lane},#{stage},#{totalBytes},#{receivedBytes},#{parsedBytes},
              #{totalKeys},#{parsedKeys},#{appliedKeys},#{appliedBytes},#{splitKeys},#{splitBytes},
              #{splitSkippedKeys},#{splitSkippedBytes},#{status},
              COALESCE(#{startedAt},CURRENT_TIMESTAMP(3)))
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
    void upsertFullProgress(SyncFullProgress progress);
    class TaskRow {
        public Long id, relationId, lastRpoSeconds;
        public long sourceClusterId, targetClusterId, rateLimitOps,
                bandwidthLimitBytesPerSecond, spoolLimitBytes;
        public int sourceDb, targetDb, fullApplyConcurrency, fullApplyPipelineSize, incrementalApplyPipelineSize;
        public boolean writeFenced;
        public String taskNo, purpose, syncMode, status, toolType, includePatternsJson,
                excludePatternsJson, commandPolicyJson, resetMode, bufferMode, desiredAction, writeFenceNote,
                blockedReason, assignedWorker, fullSyncEpoch, lastError;
        public java.time.Instant finishedAt;
        static TaskRow from(SyncTask x) {
            var r = new TaskRow();
            r.id = x.id();
            r.taskNo = x.taskNo();
            r.relationId = x.relationId();
            r.sourceClusterId = x.sourceClusterId();
            r.targetClusterId = x.targetClusterId();
            r.purpose = x.purpose().name();
            r.syncMode = x.syncMode().name();
            r.status = x.status().name();
            r.toolType = x.toolType();
            r.sourceDb = x.sourceDb();
            r.targetDb = x.targetDb();
            r.includePatternsJson = x.includePatternsJson();
            r.excludePatternsJson = x.excludePatternsJson();
            r.commandPolicyJson = x.commandPolicyJson();
            r.resetMode = x.resetMode();
            r.rateLimitOps = x.rateLimitOps();
            r.bandwidthLimitBytesPerSecond = x.bandwidthLimitBytesPerSecond();
            r.spoolLimitBytes = x.spoolLimitBytes();
            r.fullApplyConcurrency = x.fullApplyConcurrency();
            r.fullApplyPipelineSize = x.fullApplyPipelineSize();
            r.incrementalApplyPipelineSize = x.incrementalApplyPipelineSize();
            r.bufferMode = x.bufferMode();
            r.desiredAction = x.desiredAction();
            r.writeFenced = x.writeFenced();
            r.writeFenceNote = x.writeFenceNote();
            r.blockedReason = x.blockedReason();
            r.assignedWorker = x.assignedWorker();
            r.fullSyncEpoch = x.fullSyncEpoch();
            r.lastRpoSeconds = x.lastRpoSeconds();
            r.lastError = x.lastError();
            r.finishedAt = x.finishedAt();
            return r;
        }
    }
    class EventRow {
        public long taskId;
        public String fromStatus, toStatus, operator, message, operatorSnapshot;
    }
    class SwitchoverRow {
        public Long id, reverseTaskId;
        public long relationId, oldPrimaryClusterId, oldStandbyClusterId, stoppedTaskId;
        public boolean sourceWriteFenced;
        public String status, operator, operatorSnapshot, sourceFenceNote, lastError;
        public java.time.Instant confirmedAt;
        static SwitchoverRow from(Switchover x) {
            var r = new SwitchoverRow();
            r.id = x.id();
            r.relationId = x.relationId();
            r.oldPrimaryClusterId = x.oldPrimaryClusterId();
            r.oldStandbyClusterId = x.oldStandbyClusterId();
            r.stoppedTaskId = x.stoppedTaskId();
            r.reverseTaskId = x.reverseTaskId();
            r.status = x.status().name();
            r.operator = x.operator();
            r.sourceWriteFenced = x.sourceWriteFenced();
            r.sourceFenceNote = x.sourceFenceNote();
            r.lastError = x.lastError();
            r.confirmedAt = x.confirmedAt();
            return r;
        }
    }
    class SyncPrecheckReportRow {
        public Long id;
        public long taskId;
        public String status, reportJson;
        public java.time.Instant checkedAt, validUntil;
        static SyncPrecheckReportRow from(SyncPrecheckReport x) {
            var r = new SyncPrecheckReportRow();
            r.id = x.id();
            r.taskId = x.taskId();
            r.status = x.status();
            r.reportJson = x.reportJson();
            r.checkedAt = x.checkedAt();
            r.validUntil = x.validUntil();
            return r;
        }
    }
}
