package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.runtime.SyncRuntimeLeasedException;
import java.sql.*;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.ibatis.exceptions.PersistenceException;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.*;
import org.apache.ibatis.datasource.unpooled.UnpooledDataSource;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;

/** Opt-in disposable local MySQL. Creates and drops only a fresh randomly named fixture database. */
class WorkerPolicyMysqlTest {
    private SqlSessionFactory sessions;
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
        sessions = new SqlSessionFactoryBuilder().build(configuration);
        session = sessions.openSession(true);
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
                max_attempts INT DEFAULT 3,last_error TEXT,created_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
                next_run_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),updated_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3))
                """);
        execute("""
                CREATE TABLE sync_runtime (task_id BIGINT PRIMARY KEY,runtime_id VARCHAR(36),worker_ip VARCHAR(255),
                worker_ip_runtime_id VARCHAR(128),takeover_count INT DEFAULT 0,recovery_action VARCHAR(64),
                phase VARCHAR(32),lease_owner VARCHAR(160),lease_until DATETIME(3),fencing_generation BIGINT DEFAULT 0,
                heartbeat_at DATETIME(3),started_at DATETIME(3),spool_bytes BIGINT DEFAULT 0,last_error VARCHAR(1024),
                target_fence_generation BIGINT,fence_published_at DATETIME(3),flush_started_epoch VARCHAR(36) NULL)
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
    void claimTimingKeepsTheOriginalAgeAndTracksTheLatestDueDateAcrossDeferralAndReclaim() throws Exception {
        insert(1, "{}");
        execute("""
                UPDATE async_job SET created_at=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 120 SECOND),
                  next_run_at=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 60 SECOND)
                """);
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        assertEquals(1, jobs.claim("SYNC_START", "first", 60, "me", 60, true));
        var first = jobs.findClaimed("first");
        assertEquals(1, first.attempt());
        assertTrue(first.dueMs() >= 60_000);
        assertEquals(60_000, first.ageMs() - first.dueMs());

        assertEquals(1, jobs.defer(1, "first", 5, "capacity"));
        // Move the due date into the past without sleeping. Deferral returns the attempt.
        execute("UPDATE async_job SET next_run_at=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 2 SECOND)");
        assertEquals(1, jobs.claim("SYNC_START", "later", 60, "me", 60, true));
        var later = jobs.findClaimed("later");
        assertEquals(1, later.attempt());
        assertTrue(later.ageMs() - later.dueMs() >= 118_000);

        execute("UPDATE async_job SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 SECOND)");
        assertEquals(1, jobs.claim("SYNC_START", "reclaimed", 60, "me", 60, true));
        var reclaimed = jobs.findClaimed("reclaimed");
        assertEquals(2, reclaimed.attempt());
        assertEquals(later.ageMs() - later.dueMs(), reclaimed.ageMs() - reclaimed.dueMs());
    }

    @Test
    void onlyTheCurrentUnexpiredControlTokenCanRenewAndRuntimeIsUntouched() throws Exception {
        insert(1, "{}");
        execute("UPDATE async_job SET job_type='SYNC_PRECHECK'");
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        assertEquals(1, jobs.claim("SYNC_PRECHECK", "claim-a", 30, "me", 60, true));
        assertEquals(0, jobs.renew(1, "CLAIM-A", 90));
        assertEquals(0, jobs.renew(2, "claim-a", 90));
        assertEquals(1L, jobs.lockClaim(1, "claim-a"));
        assertEquals(1, jobs.renew(1, "claim-a", 90));
        try (var statement = session.getConnection().createStatement();
                var row = statement.executeQuery("""
                        SELECT j.attempts, j.lease_until>DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL 60 SECOND),
                          r.lease_until<CURRENT_TIMESTAMP(3)
                        FROM async_job j JOIN sync_runtime r ON r.task_id=j.biz_id WHERE j.id=1
                        """)) {
            assertTrue(row.next());
            assertEquals(1, row.getInt(1));
            assertTrue(row.getBoolean(2));
            assertTrue(row.getBoolean(3));
        }
        assertEquals(0, jobs.claim("SYNC_PRECHECK", "claim-b", 30, "other", 60, true));
        execute("UPDATE async_job SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 SECOND)");
        assertNull(jobs.findClaimed("claim-a"));
        assertNull(jobs.lockClaim(1, "claim-a"));
        assertEquals(0, jobs.complete(1, "claim-a"));
        assertEquals(0, jobs.defer(1, "claim-a", 10, "stale"));
        assertEquals(0, jobs.retryOrFail(1, "claim-a", "stale"));
        assertEquals(0, jobs.renew(1, "claim-a", 90));
        assertEquals(1, jobs.claim("SYNC_PRECHECK", "claim-b", 30, "other", 60, true));
        assertEquals(0, jobs.renew(1, "claim-a", 90));
        execute("UPDATE async_job SET status='RETRY'");
        assertEquals(0, jobs.renew(1, "claim-b", 90));
    }

    @Test
    void competingRoutedClaimCannotOverwriteTheWinnerAfterWaitingForItsRow() throws Exception {
        insert(1, "{}");
        execute("UPDATE async_job SET job_type='SYNC_RESUME'");
        try (var executor = Executors.newVirtualThreadPerTaskExecutor(); var first = sessions.openSession(false)) {
            first.getConnection().setCatalog(database);
            var winner = first.getMapper(WorkerControlJobMapper.class);
            assertEquals(1, winner.claimRouted("SYNC_RESUME", "first", "worker-a", 30, true));
            var competing = executor.submit(() -> {
                try (var other = sessions.openSession(true)) {
                    var connection = other.getConnection();
                    connection.setCatalog(database);
                    // The candidate query sees PENDING while the first update is uncommitted.
                    connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
                    return other.getMapper(WorkerControlJobMapper.class)
                            .claimRouted("SYNC_RESUME", "second", "worker-b", 30, true);
                }
            });
            awaitRowLock(competing, "async_job");
            first.commit();
            assertEquals(0, competing.get(5, TimeUnit.SECONDS));
        }
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        assertEquals(1L, jobs.findClaimed("first").id());
        assertNull(jobs.findClaimed("second"));
        execute("UPDATE async_job SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 SECOND)");
        assertEquals(1, jobs.claimRouted("SYNC_RESUME", "second", "worker-b", 30, true));
        assertEquals(0, jobs.renew(1, "first", 30));
    }

    @Test
    void completionRechecksExpiryAfterWaitingForTheJobLock() throws Exception {
        insert(1, "{}");
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        assertEquals(1, jobs.claim("SYNC_START", "claim-a", 30, "me", 60, true));
        try (var executor = Executors.newVirtualThreadPerTaskExecutor(); var holder = sessions.openSession(false)) {
            holder.getConnection().setCatalog(database);
            assertEquals(1L, holder.getMapper(WorkerControlJobMapper.class).lockClaim(1, "claim-a"));
            var completion = executor.submit(() -> {
                try (var other = sessions.openSession(false)) {
                    other.getConnection().setCatalog(database);
                    var repository = new WorkerMyBatisControlJobRepository(
                            other.getMapper(WorkerControlJobMapper.class));
                    assertThrows(IllegalStateException.class, () -> repository.complete(1, "claim-a"));
                    other.commit(true);
                }
                return null;
            });
            awaitRowLock(completion, "async_job");
            // The expiry is later than the waiting statement's frozen CURRENT_TIMESTAMP, but
            // no longer in the future when it gets the lock and starts a second statement.
            Thread.sleep(5); // Cross the DATETIME(3) precision boundary after observing the lock wait.
            try (var statement = holder.getConnection().createStatement()) {
                statement.executeUpdate("UPDATE async_job SET lease_until=CURRENT_TIMESTAMP(3) WHERE id=1");
            }
            holder.commit(true);
            completion.get(5, TimeUnit.SECONDS);
        }
        assertEquals("RUNNING", jobs.status(1));
        assertNull(jobs.findClaimed("claim-a"));
        assertEquals(1, jobs.claim("SYNC_START", "claim-b", 30, "other", 60, true));
    }

    private void awaitRowLock(Future<?> competing, String table) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try (var statement = session.getConnection().prepareStatement("""
                SELECT 1 FROM performance_schema.data_locks
                WHERE OBJECT_SCHEMA=DATABASE() AND OBJECT_NAME=? AND LOCK_STATUS='WAITING' LIMIT 1
                """)) {
            statement.setString(1, table);
            while (true) {
                try (var rows = statement.executeQuery()) {
                    if (rows.next())
                        return;
                }
                assertFalse(competing.isDone(), "the competing statement did not wait for the held " + table + " row");
                assertTrue(System.nanoTime() < deadline,
                        "the competing statement never reached the held " + table + " row");
                Thread.sleep(10);
            }
        }
    }

    private static final String FLUSH_INTENT = """
            UPDATE sync_task SET status='STARTING',desired_action='START',reset_mode='FLUSH',
              target_cluster_id=12,target_db=3,full_sync_epoch='epoch-a'
            """;

    private WorkerSyncTask prepareFlush() throws Exception {
        insert(1, "{}");
        execute(FLUSH_INTENT);
        var tasks = session.getMapper(WorkerSyncMapper.class);
        assertEquals(1, tasks.claimRuntime(1, "first", "worker-a", 60, "10.0.0.1"));
        return tasks.findTask(1);
    }

    private boolean beginFlush(WorkerSyncTask expected, String runtime, String owner) throws SQLException {
        try (var tx = sessions.openSession(false)) {
            tx.getConnection().setCatalog(database);
            var repository = new WorkerMyBatisSyncRepository(tx.getMapper(WorkerSyncMapper.class), "10.0.0.1");
            boolean registered = repository.beginTargetFlush(expected, runtime, owner);
            tx.commit(true);
            return registered;
        }
    }

    @Test
    void flushRegistrationSurvivesTakeoverAndRejectsRepetitionEvenAfterALimitsEdit() throws Exception {
        var expected = prepareFlush();
        var tasks = session.getMapper(WorkerSyncMapper.class);
        execute("UPDATE sync_task SET version=version+1,desired_action='RATE_LIMIT'");
        assertTrue(beginFlush(expected, "first", "worker-a"));
        assertEquals(1, tasks.renewRuntime(1, "first", "worker-a", 60, "PREPARED", 0));
        assertEquals(1, tasks.releaseRuntime(1, "first", "worker-a", "FAILED", "interrupted"));
        assertEquals(1, tasks.claimRuntime(1, "next", "worker-b", 60, "10.0.0.2"));
        assertThrows(SyncRuntimeLeasedException.class, () -> beginFlush(expected, "first", "worker-a"));

        // No event table yet. A failed event insert must also roll back the FAILED transition.
        var failure = assertThrows(PersistenceException.class, () -> beginFlush(expected, "next", "worker-b"));
        assertTrue(failure.getMessage().contains("insertEvent"));
        assertEquals("STARTING", tasks.findTask(1).status().name());
        execute("""
                CREATE TABLE sync_task_event (task_id BIGINT,from_status VARCHAR(32),to_status VARCHAR(32),
                  operator_id VARCHAR(128),message TEXT)
                """);
        assertFalse(beginFlush(expected, "next", "worker-b"));
        try (var statement = session.getConnection().createStatement();
                var rows = statement.executeQuery("""
                        SELECT t.status,t.version,t.last_error,e.from_status,e.to_status,e.message,r.flush_started_epoch
                        FROM sync_task t JOIN sync_task_event e ON t.id=e.task_id JOIN sync_runtime r ON r.task_id=t.id
                        """)) {
            assertTrue(rows.next());
            assertEquals("FAILED", rows.getString(1));
            assertEquals(2, rows.getLong(2));
            assertEquals(WorkerSyncStatePort.FLUSH_OUTCOME_UNKNOWN, rows.getString(3));
            assertEquals("STARTING", rows.getString(4));
            assertEquals("FAILED", rows.getString(5));
            assertEquals(WorkerSyncStatePort.FLUSH_OUTCOME_UNKNOWN, rows.getString(6));
            assertEquals("epoch-a", rows.getString(7));
            assertFalse(rows.next());
        }

        execute("UPDATE sync_task SET status='RESUMING',desired_action='RESTART_FULL',full_sync_epoch='epoch-b'");
        session.clearCache();
        var next = tasks.findTask(1);
        execute("UPDATE sync_task SET desired_action='RESUME'");
        assertThrows(SyncRuntimeLeasedException.class, () -> beginFlush(next, "next", "worker-b"));
        execute("UPDATE sync_task SET desired_action='RESTART_FULL'");
        assertTrue(beginFlush(next, "next", "worker-b"));
    }

    @Test
    void changedFlushIntentAndStaleClaimsLeaveTheEpochAvailableToItsCurrentOwner() throws Exception {
        var expected = prepareFlush();
        for (String change : List.of("target_cluster_id=13", "target_db=4", "reset_mode='PRESERVE'",
                "full_sync_epoch='epoch-b'", "status='CANCELLED'", "desired_action='CANCEL'")) {
            execute("UPDATE sync_task SET " + change);
            assertThrows(SyncRuntimeLeasedException.class, () -> beginFlush(expected, "first", "worker-a"), change);
            execute(FLUSH_INTENT);
        }
        assertThrows(SyncRuntimeLeasedException.class, () -> beginFlush(expected, "FIRST", "worker-a"));
        assertThrows(SyncRuntimeLeasedException.class, () -> beginFlush(expected, "first", "WORKER-A"));
        assertTrue(beginFlush(expected, "first", "worker-a"));
    }

    @Test
    void startupPublicationRequiresTheLiveClaimEvenWhenATakeoverKeptTheTaskVersion() throws Exception {
        var expected = prepareFlush();
        execute("""
                CREATE TABLE sync_task_event (task_id BIGINT,from_status VARCHAR(32),to_status VARCHAR(32),
                  operator_id VARCHAR(128),message TEXT)
                """);
        var tasks = session.getMapper(WorkerSyncMapper.class);
        assertEquals(1, tasks.releaseRuntime(1, "first", "worker-a", "FAILED", "interrupted"));
        assertEquals(1, tasks.claimRuntime(1, "second", "worker-b", 60, "10.0.0.2"));
        try (var tx = sessions.openSession(false)) {
            tx.getConnection().setCatalog(database);
            var repository = new WorkerMyBatisSyncRepository(tx.getMapper(WorkerSyncMapper.class), "10.0.0.1");
            for (String runtime : new String[]{null, "first", "SECOND", "second"}) {
                String owner = "SECOND".equals(runtime) ? "worker-b" : "worker-a";
                assertThrows(SyncRuntimeLeasedException.class, () -> repository.startupTransition(1,
                        expected.version(), SyncContractStatus.FAILED, runtime, owner, "late", "failed"));
            }
            repository.startupTransition(1, expected.version(), SyncContractStatus.FULL_SYNCING, "second",
                    "worker-b", null, "started");
            tx.commit(true);
        }
        session.clearCache();
        assertEquals(SyncContractStatus.FULL_SYNCING, tasks.findTask(1).status());
        assertEquals(expected.version() + 1, tasks.findTask(1).version());
    }

    @Test
    void flushRechecksLeaseOnDatabaseClockAfterLockWait() throws Exception {
        var expected = prepareFlush();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor(); var holder = sessions.openSession(false)) {
            holder.getConnection().setCatalog(database);
            try (var statement = holder.getConnection().createStatement()) {
                statement.executeUpdate("UPDATE sync_runtime SET phase='PREPARED' WHERE task_id=1");
                var waiting = executor.submit(() -> assertThrows(SyncRuntimeLeasedException.class,
                        () -> beginFlush(expected, "first", "worker-a")));
                awaitRowLock(waiting, "sync_runtime");
                Thread.sleep(5); // Cross DATETIME(3) precision after the competing statement starts.
                statement.executeUpdate("UPDATE sync_runtime SET lease_until=CURRENT_TIMESTAMP(3) WHERE task_id=1");
                holder.commit(true);
                waiting.get(5, TimeUnit.SECONDS);
            }
        }
        assertEquals(1, session.getMapper(WorkerSyncMapper.class).claimRuntime(1, "next", "worker-b", 60, "10.0.0.2"));
        assertTrue(beginFlush(expected, "next", "worker-b"));
    }

    @Test
    void orphanedPauseRechecksBothLeasesAndNeverTreatsAHeartbeatAsConfirmation() throws Exception {
        execute("""
                CREATE TABLE sync_task_event (task_id BIGINT,from_status VARCHAR(32),to_status VARCHAR(32),
                  operator_id VARCHAR(160) NOT NULL,message TEXT)
                """);
        insert(1, "{}");
        execute("UPDATE sync_task SET status='PAUSING',desired_action='PAUSE',version=3");
        execute("UPDATE async_job SET job_type='SYNC_PAUSE'");
        execute("UPDATE sync_runtime SET phase='PAUSED',spool_bytes=900,fencing_generation=11,"
                + "lease_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE)");
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        var tasks = session.getMapper(WorkerSyncMapper.class);
        assertEquals(0, jobs.claimRouted("SYNC_PAUSE", "other", "new-worker", 60, true));
        assertEquals(1, jobs.claimRouted("SYNC_PAUSE", "original", "old-worker", 60, true));
        var original = jobs.findClaimed("original");
        var state = new WorkerMyBatisSyncRepository(tasks, "10.0.0.12");
        assertTrue(state.pauseCurrent(original, "old-runtime", "old-worker"));
        assertFalse(state.pauseCurrent(original, "old-runtime", "OLD-WORKER"));
        execute("UPDATE sync_runtime SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE)");
        assertEquals(0, jobs.claimRouted("SYNC_PAUSE", "other", "new-worker", 60, true));
        assertTrue(tasks.findExpiredRecoverableTasks(10).isEmpty());
        execute("UPDATE async_job SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE)");
        assertEquals(1, jobs.claimRouted("SYNC_PAUSE", "other", "new-worker", 60, true));
        var other = jobs.findClaimed("other");

        try (var tx = sessions.openSession(false)) {
            tx.getConnection().setCatalog(database);
            var repository = new WorkerMyBatisSyncRepository(tx.getMapper(WorkerSyncMapper.class), "10.0.0.12");
            repository.finishPause(original, "old-runtime", "old-worker");
            tx.commit(true);
            // Another live owner appeared between routing and settlement, even with a parked phase.
            execute("UPDATE sync_runtime SET lease_owner='third',phase='SHUTDOWN',"
                    + "lease_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE)");
            assertThrows(SyncRuntimeLeasedException.class, () -> repository.finishPause(other, null, "new-worker"));
            tx.rollback(true);
            assertEquals("RUNNING", jobs.status(1));
            execute("UPDATE sync_runtime SET phase='PAUSED',lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE)");
            repository.finishPause(other, null, "new-worker");
            tx.commit();
        }
        session.clearCache();
        assertEquals("SUCCEEDED", jobs.status(1));
        assertTrue(tasks.findExpiredRecoverableTasks(10).isEmpty());
        try (var statement = session.getConnection().createStatement();
                var row = statement.executeQuery("""
                        SELECT t.status,t.blocked_reason,t.version,e.from_status,e.to_status,
                          r.lease_owner,r.runtime_id,r.fencing_generation,r.spool_bytes
                        FROM sync_task t JOIN sync_task_event e ON t.id=e.task_id JOIN sync_runtime r ON r.task_id=t.id
                        """)) {
            assertTrue(row.next());
            assertEquals("BLOCKED", row.getString(1));
            assertEquals("BLOCKED_PAUSE_UNCONFIRMED", row.getString(2));
            assertEquals(4, row.getLong(3));
            assertEquals("PAUSING", row.getString(4));
            assertEquals("BLOCKED", row.getString(5));
            assertEquals("third", row.getString(6));
            assertEquals("old-runtime", row.getString(7));
            assertEquals(11, row.getLong(8));
            assertEquals(900, row.getLong(9));
            assertFalse(row.next());
        }
    }

    @Test
    void onlyTheLiveClaimOfTheLatestPrecheckCanPublish() throws Exception {
        execute("""
                CREATE TABLE sync_precheck_report (id BIGINT AUTO_INCREMENT PRIMARY KEY,task_id BIGINT,
                  status VARCHAR(32),report_json JSON,checked_at DATETIME(3),valid_until DATETIME(3))
                """);
        execute("""
                CREATE TABLE sync_task_event (task_id BIGINT,from_status VARCHAR(32),to_status VARCHAR(32),
                  operator_id VARCHAR(160) NOT NULL,message TEXT)
                """);
        insert(1, "{}");
        execute("UPDATE sync_task SET status='CHECKING',desired_action='PRECHECK',version=4");
        execute("UPDATE async_job SET job_type='SYNC_PRECHECK'");
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        var now = java.time.Instant.now();
        var report = new io.github.susongyan.redisops.worker.domain.WorkerSyncPrecheckReport(
                1, "PASSED", "{}", now, now.plusSeconds(600));
        try (var tx = sessions.openSession(false)) {
            tx.getConnection().setCatalog(database);
            var state = new WorkerMyBatisSyncRepository(tx.getMapper(WorkerSyncMapper.class), "10.0.0.12");
            assertEquals(1, jobs.claim("SYNC_PRECHECK", "claim-a", 60, "me", 60, true));
            var first = jobs.findClaimed("claim-a");
            assertTrue(state.precheckCurrent(first));
            var wrongCase = new io.github.susongyan.redisops.worker.runtime.WorkerControlJob(
                    first.id(), first.type(), first.taskId(), "CLAIM-A", null);
            assertFalse(state.precheckCurrent(wrongCase));
            state.finishPrecheck(wrongCase, report, "worker");
            tx.commit(true);

            execute("UPDATE async_job SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 SECOND)");
            assertFalse(state.precheckCurrent(first));
            state.finishPrecheck(first, report, "worker");
            tx.commit(true);
            assertEquals(1, jobs.claim("SYNC_PRECHECK", "claim-b", 60, "me", 60, true));
            var reclaimed = jobs.findClaimed("claim-b");
            execute("INSERT INTO async_job(id,biz_id,job_type,status) VALUES (2,1,'SYNC_PRECHECK','PENDING')");
            assertFalse(state.precheckCurrent(reclaimed));
            state.finishPrecheck(reclaimed, report, "worker");
            tx.commit();
            assertEquals("SUCCEEDED", jobs.status(1));
            assertNull(session.getMapper(WorkerSyncMapper.class).latestPrecheckExpired(1));

            assertEquals(1, jobs.claim("SYNC_PRECHECK", "claim-c", 60, "me", 60, true));
            var current = jobs.findClaimed("claim-c");
            assertTrue(state.precheckCurrent(current));
            tx.commit(true);
            execute("UPDATE sync_task SET version=version+1");
            // Fail the last insert. The claim, task transition and report must all roll back.
            var failed = assertThrows(PersistenceException.class, () -> state.finishPrecheck(current, report, null));
            assertTrue(failed.getMessage().contains("insertEvent"));
            tx.rollback(true);
            try (var statement = session.getConnection().createStatement();
                    var row = statement.executeQuery("""
                            SELECT j.status,t.status,t.version,(SELECT COUNT(*) FROM sync_precheck_report)
                            FROM async_job j JOIN sync_task t ON t.id=j.biz_id WHERE j.id=2
                            """)) {
                assertTrue(row.next());
                assertEquals("RUNNING", row.getString(1));
                assertEquals("CHECKING", row.getString(2));
                assertEquals(5, row.getLong(3));
                assertEquals(0, row.getInt(4));
            }
            state.finishPrecheck(current, report, "worker");
            tx.commit();
            assertEquals("SUCCEEDED", jobs.status(2));
        }
        try (var statement = session.getConnection().createStatement();
                var row = statement.executeQuery("""
                        SELECT t.status,t.version,r.status,e.from_status,e.to_status
                        FROM sync_task t JOIN sync_precheck_report r ON r.task_id=t.id
                        JOIN sync_task_event e ON e.task_id=t.id
                        """)) {
            assertTrue(row.next());
            assertEquals("READY", row.getString(1));
            assertEquals(6, row.getLong(2));
            assertEquals("PASSED", row.getString(3));
            assertEquals("CHECKING", row.getString(4));
            assertEquals("READY", row.getString(5));
            assertFalse(row.next());
        }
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

    @Test
    void reportedLocationDoesNotReserveOrDelayUnassignedJobs() throws Exception {
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        insert(1, "{}");
        execute("ALTER TABLE sync_worker_registry ADD region_code VARCHAR(64), ADD idc_code VARCHAR(64),"
                + " ADD location_reported_at DATETIME(3)");
        execute("INSERT INTO sync_worker_registry(instance_name,heartbeat_at,region_code,idc_code,location_reported_at)"
                + " VALUES ('located',CURRENT_TIMESTAMP(3),'east','a',CURRENT_TIMESTAMP(3)),"
                + " ('unknown',CURRENT_TIMESTAMP(3),NULL,NULL,NULL)");
        assertEquals(0, jobs.claim("SYNC_START", "full", 30, "located", 60, false));
        assertEquals(1, jobs.claim("SYNC_START", "available", 30, "unknown", 60, true));
        execute("UPDATE async_job SET job_type='SYNC_PRECHECK',status='PENDING',attempts=0,lease_until=NULL,"
                + "lease_owner=NULL,created_at=CURRENT_TIMESTAMP(3),next_run_at=created_at");
        execute("UPDATE sync_task SET assigned_worker='unknown'");
        assertEquals(0, jobs.claim("SYNC_PRECHECK", "other", 30, "located", 60, true));
        assertEquals(1, jobs.claim("SYNC_PRECHECK", "manual", 30, "unknown", 60, false));
    }

    @Test
    void originalWorkerPreferenceIsBoundedAndFilteredBeforePaging() throws Exception {
        insert(1, "{\"policyVersion\":\"v1\"}");
        insert(2, "{\"policyVersion\":\"v1\"}");
        execute("UPDATE sync_runtime SET lease_owner=CONCAT('worker-east-',UUID()) WHERE task_id=1");
        execute("INSERT INTO sync_worker_registry(instance_name,heartbeat_at) VALUES ('worker-east',CURRENT_TIMESTAMP(3))");
        var tasks = session.getMapper(WorkerSyncMapper.class);
        assertEquals(2, tasks.findExpiredRecoverableTasks(5).size());
        assertEquals(2, tasks.findRecoverableWithPreference(5, "worker-east", 120000, 60).size());
        assertEquals(2L, tasks.findRecoverableWithPreference(1, "worker", 120000, 60).getFirst().id());
        assertEquals(2, tasks.findRecoverableWithPreference(5, "worker", 1000, 60).size());
        execute("UPDATE sync_worker_registry SET heartbeat_at=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 2 MINUTE)");
        session.clearCache();
        assertEquals(2, tasks.findRecoverableWithPreference(5, "worker", 120000, 60).size());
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
