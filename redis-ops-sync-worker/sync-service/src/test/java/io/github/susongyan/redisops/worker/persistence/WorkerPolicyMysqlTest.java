package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import java.sql.*;
import java.util.*;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.*;
import org.apache.ibatis.datasource.unpooled.UnpooledDataSource;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;

/** Opt-in disposable local MySQL. Creates and drops only a fresh randomly named fixture database. */
class WorkerPolicyMysqlTest {
    private SqlSession session;
    private String database;

    @BeforeEach
    void setup() throws Exception {
        String url = System.getenv("SYNC_POLICY_TEST_MYSQL");
        Assumptions.assumeTrue(url != null && url.startsWith("jdbc:mysql://127.0.0.1:"));
        var configuration = new Configuration(new Environment("fixture", new JdbcTransactionFactory(),
                new UnpooledDataSource("com.mysql.cj.jdbc.Driver", url, "root", "")));
        configuration.setMapUnderscoreToCamelCase(true);
        configuration.addMapper(WorkerControlJobMapper.class);
        configuration.addMapper(WorkerSyncMapper.class);
        session = new SqlSessionFactoryBuilder().build(configuration).openSession(true);
        database = "sync_policy_test_" + UUID.randomUUID().toString().replace("-", "");
        execute("CREATE DATABASE " + database);
        execute("USE " + database);
        var columns = new ArrayList<String>();
        for (var field : WorkerSyncTask.class.getRecordComponents()) {
            String name = field.getName().replaceAll("([a-z0-9])([A-Z])", "$1_$2").toLowerCase(Locale.ROOT);
            String type = field.getType() == boolean.class
                    ? "BOOLEAN DEFAULT FALSE"
                    : field.getType() == int.class || field.getType() == long.class || field.getType() == Long.class
                            ? "BIGINT DEFAULT 0"
                            : field.getType() == java.time.Instant.class
                                    ? "DATETIME(3)"
                                    : name.endsWith("_json") ? "JSON" : "TEXT";
            columns.add(name + " " + type);
        }
        execute("CREATE TABLE sync_task (" + String.join(",", columns)
                + ", assigned_worker VARCHAR(128), PRIMARY KEY(id))");
        execute("""
                CREATE TABLE async_job (id BIGINT PRIMARY KEY,job_type VARCHAR(64),biz_id BIGINT,status VARCHAR(32),payload_json JSON,
                lease_owner VARCHAR(160),lease_until DATETIME(3),attempts INT DEFAULT 0,
                next_run_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),updated_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3))
                """);
        execute("""
                CREATE TABLE sync_runtime (task_id BIGINT PRIMARY KEY,runtime_id VARCHAR(36),worker_ip VARCHAR(255),
                worker_ip_runtime_id VARCHAR(128),takeover_count INT DEFAULT 0,recovery_action VARCHAR(64),
                phase VARCHAR(32),lease_owner VARCHAR(160),lease_until DATETIME(3),fencing_generation BIGINT DEFAULT 0,
                heartbeat_at DATETIME(3),started_at DATETIME(3),spool_bytes BIGINT DEFAULT 0,last_error VARCHAR(1024),
                target_fence_generation BIGINT,fence_published_at DATETIME(3))
                """);
        execute("""
                CREATE TABLE sync_worker_registry (instance_name VARCHAR(128) PRIMARY KEY,worker_ip VARCHAR(64),
                version VARCHAR(128),started_at DATETIME(3) NULL,heartbeat_at DATETIME(3) NOT NULL,
                updated_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3))
                """);
    }
    @AfterEach
    void cleanup() throws Exception {
        if (session != null) {
            try {
                if (database != null && database.matches("sync_policy_test_[0-9a-f]{32}"))
                    execute("DROP DATABASE " + database);
            } finally {
                session.close();
            }
        }
    }
    @Test
    void unknownVersionsAreExcludedFromJobsRecoveryAndRuntimeClaims() throws Exception {
        List<String> incompatible = List.of("{\"policyVersion\":\"v999\"}", "{\"policyVersion\":\"V1\"}",
                "{\"policyVersion\":1}", "{\"policyVersion\":\"null\"}", "[]", "null");
        for (int i = 0; i < incompatible.size(); i++)
            insert(i + 1, incompatible.get(i));
        insert(100, "{\"policyVersion\":\"v1\"}");
        var tasks = session.getMapper(WorkerSyncMapper.class);
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        assertEquals(List.of(100L), tasks.findExpiredRecoverableTasks(50).stream().map(WorkerSyncTask::id).toList());
        assertEquals(1, jobs.claim("SYNC_START", "job-owner", 30, "me", 60, true));
        assertEquals(100, jobs.findClaimed("job-owner").taskId());
        assertEquals(0, jobs.claim("SYNC_START", "another-job-owner", 30, "me", 60, true));
        for (int i = 0; i < incompatible.size(); i++)
            assertEquals(0, tasks.claimRuntime(i + 1, "new-runtime", "worker", 30, "127.0.0.1"));
        assertEquals(1, tasks.claimRuntime(100, "new-runtime", "worker", 30, "127.0.0.1"));
        execute("UPDATE async_job SET job_type='SYNC_RESUME',status='PENDING',lease_owner=NULL,lease_until=NULL");
        assertEquals(1, jobs.claimRouted("SYNC_RESUME", "routed", "worker", 30, true));
        assertEquals(100, jobs.findClaimed("routed").taskId());
        assertEquals(0, jobs.claimRouted("SYNC_RESUME", "another-route", "worker", 30, true));
        // S4: an expired RUNNING routed job must be reclaimable just like claim().
        execute("UPDATE async_job SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE) WHERE id=100");
        assertEquals(1, jobs.claimRouted("SYNC_RESUME", "reclaimed-route", "worker", 30, true));
        assertEquals(100, jobs.findClaimed("reclaimed-route").taskId());
    }
    @Test
    void claimedJobCarriesItsOriginalEpochAfterTheTaskHasChanged() throws Exception {
        insert(1, "{}");
        execute("UPDATE async_job SET payload_json=JSON_OBJECT('fullSyncEpoch', 'original')");
        execute("UPDATE sync_task SET full_sync_epoch='newer' WHERE id=1");
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        assertEquals(1, jobs.claim("SYNC_START", "owner", 30, "me", 60, true));
        assertEquals("original", jobs.findClaimed("owner").fullSyncEpoch());
    }
    @Test
    void fullRestartBecomesRecoverableOnlyAfterTheVersionedTransitionSucceeds() throws Exception {
        insert(1, "{}");
        execute("UPDATE sync_task SET status='RESUMING',desired_action='RESTART_FULL',version=3");
        execute("UPDATE async_job SET job_type='SYNC_RESTART_FULL'");
        var tasks = session.getMapper(WorkerSyncMapper.class);
        assertTrue(tasks.findExpiredRecoverableTasks(10).isEmpty());
        assertEquals(0, tasks.transitionTask(1, 2, "FULL_SYNCING", null, null, null));
        assertEquals("RESTART_FULL", tasks.findTask(1).desiredAction());
        assertTrue(tasks.findExpiredRecoverableTasks(10).isEmpty());

        assertEquals(1, tasks.claimRuntime(1, "restart", "worker", 30, "127.0.0.1"));
        assertEquals(1, tasks.transitionTask(1, 3, "FULL_SYNCING", null, null, null));
        assertNull(tasks.findTask(1).desiredAction());
        assertTrue(tasks.findExpiredRecoverableTasks(10).isEmpty());
        // The owner dies after publishing FULL_SYNCING, before acknowledging the control job.
        execute("UPDATE sync_runtime SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE)");
        session.clearCache();
        assertEquals(List.of(1L), tasks.findExpiredRecoverableTasks(10).stream().map(WorkerSyncTask::id).toList());
        assertEquals(1, tasks.claimRuntime(1, "next", "replacement", 30, "127.0.0.1"));
    }

    @Test
    void legacyRestartMarkersDoNotStrandAnExpiredTakeoverInResuming() throws Exception {
        for (long id = 1; id <= 5; id++)
            insert(id, "{}");
        execute("UPDATE sync_task SET desired_action='RESTART_FULL',status=CASE id "
                + "WHEN 1 THEN 'FULL_SYNCING' WHEN 2 THEN 'INCR_SYNCING' WHEN 3 THEN 'CAUGHT_UP' ELSE 'RESUMING' END");
        execute("UPDATE sync_task SET desired_action='RESUME' WHERE id=4");
        var tasks = session.getMapper(WorkerSyncMapper.class);
        // Even without a pending job, task 5 still belongs to an explicit restart.
        var eligible = List.of(1L, 2L, 3L, 4L);
        assertEquals(eligible,
                tasks.findExpiredRecoverableTasks(10).stream().map(WorkerSyncTask::id).sorted().toList());
        for (long id = 1; id <= 3; id++) {
            assertEquals(1, tasks.transitionTask(id, 0, "RESUMING", null, null, null));
            assertNull(tasks.findTask(id).desiredAction());
        }
        assertEquals(1, tasks.transitionTask(4, 0, "FULL_SYNCING", null, null, null));
        assertEquals("RESUME", tasks.findTask(4).desiredAction());
        assertEquals(eligible,
                tasks.findExpiredRecoverableTasks(10).stream().map(WorkerSyncTask::id).sorted().toList());
    }

    @Test
    void sameOwnerCannotRenewReleaseParkOrReportForItsSupersededClaim() throws Exception {
        insert(1, "{}");
        var tasks = session.getMapper(WorkerSyncMapper.class);
        assertEquals(1, tasks.claimRuntime(1, "first", "worker", 30, "127.0.0.1"));
        assertEquals(1, tasks.claimRuntime(1, "next", "worker", 30, "127.0.0.1"));

        assertEquals(0, tasks.renewRuntime(1, "first", "worker", 30, "BLOCKED", 8));
        assertEquals(0, tasks.parkRuntime(1, "first", "worker", "SHUTDOWN", null));
        assertEquals(0, tasks.updateRuntimeObservation(1, "worker", "LEASE_LOST", 1L, null, null, "stale"));
        assertEquals(0, tasks.releaseRuntime(1, "first", "worker", "FAILED", "stale"));

        assertEquals(1, tasks.renewRuntime(1, "next", "worker", 30, "RUNNING", 9));
        assertEquals(1, tasks.updateRuntimeObservation(1, "worker", "FENCE_PUBLISHED", 2L, null, null, null));
        assertEquals(1, tasks.parkRuntime(1, "next", "worker", "SHUTDOWN", null));
        assertEquals(1, tasks.releaseRuntime(1, "next", "worker", "FINISHED", null));
    }

    @Test
    void missingNullAndEmptyVersionsKeepLegacyV1Admission() throws Exception {
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        List<String> legacy = List.of("{}", "{\"policyVersion\":null}", "{\"policyVersion\":\"\"}",
                "{\"policyVersion\":\"v2\"}", "{\"policyVersion\":\"v3\"}");
        for (int i = 0; i < legacy.size(); i++) {
            insert(i + 1, legacy.get(i));
            assertEquals(1, jobs.claim("SYNC_START", "legacy-" + i, 30, "me", 60, true));
            assertEquals(i + 1, jobs.findClaimed("legacy-" + i).taskId());
        }
    }
    @Test
    void assignmentRestrictsClaimingToTheAssignedWorkerUnlessItIsDead() throws Exception {
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        // NULL assignment -> any worker when allowUnassigned=true, skipped when full (allowUnassigned=false).
        insert(1, "{\"policyVersion\":\"v1\"}");
        assertEquals(0, jobs.claim("SYNC_START", "full-worker", 30, "me", 60, false));
        assertEquals(1, jobs.claim("SYNC_START", "any-worker", 30, "me", 60, true));
        assertEquals(1, jobs.findClaimed("any-worker").taskId());
        execute("UPDATE async_job SET status='PENDING',lease_owner=NULL,lease_until=NULL WHERE id=1");
        // Assigned to a live other worker -> not claimable.
        execute("INSERT INTO sync_worker_registry(instance_name,heartbeat_at) VALUES ('other',CURRENT_TIMESTAMP(3))");
        execute("UPDATE sync_task SET assigned_worker='other' WHERE id=1");
        assertEquals(0, jobs.claim("SYNC_START", "me", 30, "me", 60, true));
        // Assigned to me -> claimable even when allowUnassigned=false.
        execute("UPDATE sync_task SET assigned_worker='me' WHERE id=1");
        assertEquals(1, jobs.claim("SYNC_START", "me", 30, "me", 60, false));
        assertEquals(1, jobs.findClaimed("me").taskId());
        execute("UPDATE async_job SET status='PENDING',lease_owner=NULL,lease_until=NULL WHERE id=1");
        // Assignee heartbeat stale -> escape hatch allows claiming only when allowUnassigned=true.
        execute("UPDATE sync_task SET assigned_worker='other' WHERE id=1");
        execute("UPDATE sync_worker_registry SET heartbeat_at=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 10 MINUTE)"
                + " WHERE instance_name='other'");
        assertEquals(0, jobs.claim("SYNC_START", "full-third", 30, "third", 60, false));
        assertEquals(1, jobs.claim("SYNC_START", "third", 30, "third", 60, true));
        assertEquals(1, jobs.findClaimed("third").taskId());
        execute("UPDATE async_job SET status='PENDING',lease_owner=NULL,lease_until=NULL WHERE id=1");
        // Assignee with no registry row at all -> claimable (no deadlock on registry wipes).
        execute("UPDATE sync_task SET assigned_worker='ghost' WHERE id=1");
        assertEquals(1, jobs.claim("SYNC_START", "fourth", 30, "fourth", 60, true));
        assertEquals(1, jobs.findClaimed("fourth").taskId());
    }
    @Test
    void sourceBacklogIsDistinctFromLocalOffsetGap() throws Exception {
        execute("""
                CREATE TABLE sync_metric_snapshot(task_id BIGINT,channel_id VARCHAR(128),timestamp_lag_seconds BIGINT,
                estimated_lag_seconds BIGINT,offset_gap_bytes BIGINT,backlog_bytes BIGINT,source_bytes_per_second BIGINT,
                target_apply_bytes_per_second BIGINT,catch_up_eta_seconds BIGINT,calculation_method VARCHAR(64),
                confidence VARCHAR(32),collected_at DATETIME(3))
                """);
        session.getMapper(WorkerSyncMapper.class).insertMetric(
                new io.github.susongyan.redisops.worker.domain.WorkerSyncMetricSnapshot(
                        1, "source", null, null, 23, 87, 0, 0, null, "OFFSET_THROUGHPUT", "MEDIUM",
                        java.time.Instant.now()));
        try (var query = session.getConnection().createStatement();
                var rows = query.executeQuery("SELECT offset_gap_bytes,backlog_bytes FROM sync_metric_snapshot")) {
            assertTrue(rows.next());
            assertEquals(23, rows.getLong(1));
            assertEquals(87, rows.getLong(2));
        }
    }

    private void insert(long id, String policy) throws Exception {
        try (var insert = session.getConnection().prepareStatement(
                "INSERT INTO sync_task(id,command_policy_json,status) VALUES (?,?,'INCR_SYNCING')")) {
            insert.setLong(1, id);
            insert.setString(2, policy);
            insert.executeUpdate();
        }
        execute("INSERT INTO async_job(id,biz_id,job_type,status) VALUES (" + id + "," + id
                + ",'SYNC_START','PENDING')");
        execute("INSERT INTO sync_runtime(task_id,runtime_id,lease_owner,lease_until) VALUES (" + id
                + ",'old-runtime','old-worker',DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE))");
    }
    private void execute(String sql) throws Exception {
        try (var statement = session.getConnection().createStatement()) {
            statement.execute(sql);
        }
    }
}
