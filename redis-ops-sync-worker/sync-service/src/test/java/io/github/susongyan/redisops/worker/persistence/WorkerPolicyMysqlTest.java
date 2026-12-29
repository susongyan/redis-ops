package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncChannelCheckpoint;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.runtime.SyncRuntimeLeasedException;
import io.github.susongyan.redisops.worker.runtime.WorkerControlJob;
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
                + ", assigned_worker VARCHAR(128), dispatch_owner VARCHAR(180), dispatch_until DATETIME(3),"
                + "dispatch_kind VARCHAR(16), dispatch_job_id BIGINT, PRIMARY KEY(id))");
        execute("""
                CREATE TABLE async_job (id BIGINT PRIMARY KEY,job_type VARCHAR(64),biz_id BIGINT,status VARCHAR(32),payload_json JSON,
                lease_owner VARCHAR(160),lease_until DATETIME(3),attempts INT DEFAULT 0,
                max_attempts INT DEFAULT 3,last_error TEXT,created_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
                next_run_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),updated_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3))
                """);
        execute("""
                CREATE TABLE sync_runtime (task_id BIGINT PRIMARY KEY,runtime_id VARCHAR(36),worker_ip VARCHAR(255),
                worker_ip_runtime_id VARCHAR(128),takeover_count INT DEFAULT 0,recovery_action VARCHAR(64),
                phase VARCHAR(32),lease_owner VARCHAR(180),lease_until DATETIME(3),fencing_generation BIGINT DEFAULT 0,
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
    void blockingClearsStaleRpoAndRejectsAnInflightSample() throws Exception {
        insert(1, "{}");
        var tasks = session.getMapper(WorkerSyncMapper.class);
        assertEquals(1, tasks.transitionTask(1, 0, "CAUGHT_UP", 0L, null, null));
        assertEquals(0L, tasks.findTask(1).lastRpoSeconds());
        assertEquals(1, tasks.transitionTask(1, 1, "BLOCKED", null, "BLOCKED_RPO_UPDATE", null));
        assertNull(tasks.findTask(1).lastRpoSeconds());
        assertEquals(0, tasks.updateTaskRpo(1, 0L));
        assertNull(tasks.findTask(1).lastRpoSeconds());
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
        dispatch("RECOVER", "worker");
        assertEquals(List.of(100L),
                tasks.findExpiredRecoverableTasks("worker", 50).stream().map(WorkerSyncTask::id).toList());
        dispatch("CONTROL", "me");
        assertEquals(1, jobs.claimRouted("SYNC_START", "job-owner", "me", 30, true));
        assertEquals(100, jobs.findClaimed("job-owner").taskId());
        assertEquals(0, jobs.claimRouted("SYNC_START", "another-job-owner", "me", 30, true));
        dispatch("CONTROL", "worker");
        for (int i = 0; i < incompatible.size(); i++)
            assertEquals(0, tasks.claimRuntime(i + 1, "new-runtime", "worker", 30, "127.0.0.1", runningControl(i + 1)));
        assertEquals(1, tasks.claimRuntime(100, "new-runtime", "worker", 30, "127.0.0.1", runningControl(100)));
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
        assertEquals(1, jobs.claimRouted("SYNC_START", "first", "me", 60, true));
        var first = jobs.findClaimed("first");
        assertEquals(1, first.attempt());
        assertTrue(first.dueMs() >= 60_000);
        assertEquals(60_000, first.ageMs() - first.dueMs());

        assertEquals(1, jobs.defer(1, "first", 5, "capacity"));
        // Move the due date into the past without sleeping. Deferral returns the attempt.
        execute("UPDATE async_job SET next_run_at=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 2 SECOND)");
        assertEquals(1, jobs.claimRouted("SYNC_START", "later", "me", 60, true));
        var later = jobs.findClaimed("later");
        assertEquals(1, later.attempt());
        assertTrue(later.ageMs() - later.dueMs() >= 118_000);

        execute("UPDATE async_job SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 SECOND)");
        assertEquals(1, jobs.claimRouted("SYNC_START", "reclaimed", "me", 60, true));
        var reclaimed = jobs.findClaimed("reclaimed");
        assertEquals(2, reclaimed.attempt());
        assertEquals(later.ageMs() - later.dueMs(), reclaimed.ageMs() - reclaimed.dueMs());
    }

    @Test
    void onlyTheCurrentUnexpiredControlTokenCanRenewAndRuntimeIsUntouched() throws Exception {
        insert(1, "{}");
        execute("UPDATE async_job SET job_type='SYNC_PRECHECK'");
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        assertEquals(1, jobs.claimRouted("SYNC_PRECHECK", "claim-a", "me", 30, true));
        assertEquals(0, jobs.renew(1, "CLAIM-A", 90));
        assertEquals(0, jobs.renew(2, "claim-a", 90));
        assertEquals(1L, jobs.lockClaim(1, "claim-a"));
        assertTrue(new WorkerMyBatisControlJobRepository(jobs).renew(1, "claim-a", "me",
                java.time.Duration.ofSeconds(90)));
        try (var statement = session.getConnection().createStatement();
                var row = statement.executeQuery("""
                        SELECT j.attempts, j.lease_until>DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL 60 SECOND),
                          r.lease_until<CURRENT_TIMESTAMP(3),t.dispatch_until>=j.lease_until
                        FROM async_job j JOIN sync_runtime r ON r.task_id=j.biz_id
                        JOIN sync_task t ON t.id=j.biz_id WHERE j.id=1
                        """)) {
            assertTrue(row.next());
            assertEquals(1, row.getInt(1));
            assertTrue(row.getBoolean(2));
            assertTrue(row.getBoolean(3));
            assertTrue(row.getBoolean(4));
        }
        assertEquals(0, jobs.claimRouted("SYNC_PRECHECK", "claim-b", "other", 30, true));
        execute("UPDATE async_job SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 SECOND)");
        assertNull(jobs.findClaimed("claim-a"));
        assertNull(jobs.lockClaim(1, "claim-a"));
        assertEquals(0, jobs.complete(1, "claim-a"));
        assertEquals(0, jobs.defer(1, "claim-a", 10, "stale"));
        assertEquals(0, jobs.retryOrFail(1, "claim-a", "stale"));
        assertEquals(0, jobs.renew(1, "claim-a", 90));
        dispatch("CONTROL", "other");
        assertEquals(1, jobs.claimRouted("SYNC_PRECHECK", "claim-b", "other", 30, true));
        assertEquals(0, jobs.renew(1, "claim-a", 90));
        execute("UPDATE async_job SET status='RETRY'");
        assertEquals(0, jobs.renew(1, "claim-b", 90));
    }

    @Test
    void competingRoutedClaimCannotOverwriteTheWinnerAfterWaitingForItsRow() throws Exception {
        insert(1, "{}");
        execute("UPDATE async_job SET job_type='SYNC_RESUME'");
        dispatch("CONTROL", "worker-a");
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
                            .claimRouted("SYNC_RESUME", "second", "worker-a", 30, true);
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
        dispatch("CONTROL", "worker-b");
        assertEquals(1, jobs.claimRouted("SYNC_RESUME", "second", "worker-b", 30, true));
        assertEquals(0, jobs.renew(1, "first", 30));
    }

    @Test
    void dispatchThatExpiresWhileWaitingForTheTaskLockCannotBeConsumed() throws Exception {
        insert(1, "{}");
        try (var executor = Executors.newVirtualThreadPerTaskExecutor(); var holder = sessions.openSession(false)) {
            holder.getConnection().setCatalog(database);
            try (var statement = holder.getConnection().createStatement()) {
                statement.executeUpdate("UPDATE sync_task SET assigned_worker='me' WHERE id=1");
                var claim = executor.submit(() -> {
                    try (var other = sessions.openSession(false)) {
                        other.getConnection().setCatalog(database);
                        var mapper = other.getMapper(WorkerControlJobMapper.class);
                        int claimed = mapper.claimRouted("SYNC_START", "late", "me", 30, true);
                        other.commit(true);
                        return claimed;
                    }
                });
                awaitRowLock(claim, "sync_task");
                Thread.sleep(5); // The waiting statement's database clock precedes this deadline.
                statement.executeUpdate("UPDATE sync_task SET dispatch_until=CURRENT_TIMESTAMP(3) WHERE id=1");
                holder.commit(true);
                assertEquals(0, claim.get(5, TimeUnit.SECONDS));
            }
        }
        assertEquals("PENDING", session.getMapper(WorkerControlJobMapper.class).status(1));
    }

    @Test
    void completionRechecksExpiryAfterWaitingForTheJobLock() throws Exception {
        insert(1, "{}");
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        assertEquals(1, jobs.claimRouted("SYNC_START", "claim-a", "me", 30, true));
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
        dispatch("CONTROL", "other");
        assertEquals(1, jobs.claimRouted("SYNC_START", "claim-b", "other", 30, true));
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
        dispatch("CONTROL", "worker-a");
        assertEquals(1, tasks.claimRuntime(1, "first", "worker-a", 60, "10.0.0.1", runningControl(1)));
        return tasks.findTask(1);
    }

    @Test
    void clusterSlotObservationsIgnorePriorStartsAndRejectDelayedWriters() throws Exception {
        prepareFlush();
        execute("""
                CREATE TABLE sync_task_event (task_id BIGINT,from_status VARCHAR(32),to_status VARCHAR(32),
                  created_at DATETIME(3))
                """);
        execute("""
                CREATE TABLE sync_channel_checkpoint (task_id BIGINT, channel_id VARCHAR(160),
                  source_node_id VARCHAR(160),slot_ranges VARCHAR(1024),replication_id VARCHAR(80),
                  received_offset BIGINT,applied_offset BIGINT,status VARCHAR(32),last_heartbeat_at DATETIME(3),
                  updated_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
                  UNIQUE KEY uk_sync_channel(task_id,channel_id))
                """);
        execute("""
                INSERT INTO sync_task_event VALUES
                  (1,'READY','STARTING',NOW(3)-INTERVAL 3 HOUR),
                  (1,'READY','STARTING',NOW(3)-INTERVAL 1 HOUR),
                  (1,'STARTING','STARTING',NOW(3)+INTERVAL 1 HOUR),
                  (1,'PAUSED','RESUMING',NOW(3)+INTERVAL 1 HOUR),
                  (2,'READY','STARTING',NOW(3)+INTERVAL 1 HOUR)
                """);
        execute("""
                INSERT INTO sync_channel_checkpoint(task_id,channel_id,slot_ranges,updated_at)
                VALUES(1,'master-previous','["0-9"]',NOW(3)-INTERVAL 2 HOUR)
                """);
        var repository = new WorkerMyBatisSyncRepository(session.getMapper(WorkerSyncMapper.class), "10.0.0.1");
        var current = new WorkerSyncChannelCheckpoint(1, "master-a", "a:6379", "[\"0-9\"]", "repl-a",
                120, 100, "RUNNING", null, java.time.Instant.now());
        var delayed = new WorkerSyncChannelCheckpoint(1, "master-a", "b:6379", "[\"10-19\"]", "repl-b",
                140, 130, "RUNNING", null, java.time.Instant.now());
        repository.upsertChannel(current, "epoch-a", 1);
        repository.upsertChannel(delayed, "EPOCH-A", 1);
        repository.upsertChannel(delayed, "epoch-a", 0);
        var rows = repository.sourceChannels(1);
        assertEquals(1, rows.size());
        assertEquals(current.channelId(), rows.getFirst().channelId());
        assertEquals(current.slotRangesJson(), rows.getFirst().slotRangesJson());
        assertEquals(current.sourceNode(), rows.getFirst().sourceNode());
        assertEquals(current.appliedOffset(), rows.getFirst().appliedOffset());
        execute("UPDATE sync_runtime SET lease_until=NOW(3)-INTERVAL 1 MINUTE");
        repository.upsertChannel(delayed, "epoch-a", 1);
        assertEquals(current.sourceNode(), repository.sourceChannels(1).getFirst().sourceNode());
        execute("UPDATE sync_runtime SET fencing_generation=2, lease_until=NOW(3)+INTERVAL 1 MINUTE");
        repository.upsertChannel(delayed, "epoch-a", 2);
        repository.upsertChannel(current, "epoch-a", 1);
        assertEquals(delayed.sourceNode(), repository.sourceChannels(1).getFirst().sourceNode());
        try (var statement = session.getConnection().createStatement();
                var count = statement.executeQuery("SELECT COUNT(*) FROM sync_channel_checkpoint")) {
            assertTrue(count.next());
            assertEquals(2, count.getInt(1), "the history filter must not delete a prior observation");
        }
        var anchor = new WorkerSyncChannelCheckpoint(1, "master-a", "a:6379", "[\"0-16383\"]", null,
                -1, -1, "FULL_SYNCING", null, java.time.Instant.now());
        repository.registerSourceChannels(List.of(anchor), "epoch-a", 2);
        repository.registerSourceChannels(List.of(anchor), "epoch-a", 2);
        var registered = repository.sourceChannels(1).getFirst();
        assertEquals(anchor.slotRangesJson(), registered.slotRangesJson());
        assertEquals(anchor.sourceNode(), registered.sourceNode());
        assertNull(registered.replicationId());
        assertEquals(-1, registered.appliedOffset());
        execute("DELETE FROM sync_task_event WHERE task_id=1");
        assertTrue(repository.sourceChannels(1).isEmpty(), "no start evidence must admit no old channels");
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
        dispatch("CONTROL", "worker-b");
        assertEquals(1, tasks.claimRuntime(1, "next", "worker-b", 60, "10.0.0.2", runningControl(1)));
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
        dispatch("CONTROL", "worker-b");
        assertEquals(1, tasks.claimRuntime(1, "second", "worker-b", 60, "10.0.0.2", runningControl(1)));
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
        dispatch("CONTROL", "worker-b");
        assertEquals(1,
                session.getMapper(WorkerSyncMapper.class).claimRuntime(1, "next", "worker-b", 60, "10.0.0.2",
                        runningControl(1)));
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
        dispatch("CONTROL", "new-worker");
        assertEquals(0, jobs.claimRouted("SYNC_PAUSE", "other", "new-worker", 60, true));
        dispatch("CONTROL", "old-worker");
        assertEquals(1, jobs.claimRouted("SYNC_PAUSE", "original", "old-worker", 60, true));
        var original = jobs.findClaimed("original");
        var state = new WorkerMyBatisSyncRepository(tasks, "10.0.0.12");
        assertTrue(state.pauseCurrent(original, "old-runtime", "old-worker"));
        assertFalse(state.pauseCurrent(original, "old-runtime", "OLD-WORKER"));
        execute("UPDATE sync_runtime SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE)");
        dispatch("CONTROL", "new-worker");
        assertEquals(0, jobs.claimRouted("SYNC_PAUSE", "other", "new-worker", 60, true));
        dispatch("RECOVER", "worker");
        assertTrue(tasks.findExpiredRecoverableTasks("worker", 10).isEmpty());
        execute("UPDATE async_job SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE)");
        dispatch("CONTROL", "new-worker");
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
        dispatch("RECOVER", "worker");
        assertTrue(tasks.findExpiredRecoverableTasks("worker", 10).isEmpty());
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
            assertEquals(1, jobs.claimRouted("SYNC_PRECHECK", "claim-a", "me", 60, true));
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
            assertEquals(1, jobs.claimRouted("SYNC_PRECHECK", "claim-b", "me", 60, true));
            var reclaimed = jobs.findClaimed("claim-b");
            execute("INSERT INTO async_job(id,biz_id,job_type,status) VALUES (2,1,'SYNC_PRECHECK','PENDING')");
            assertFalse(state.precheckCurrent(reclaimed));
            state.finishPrecheck(reclaimed, report, "worker");
            tx.commit();
            assertEquals("SUCCEEDED", jobs.status(1));
            assertNull(session.getMapper(WorkerSyncMapper.class).latestPrecheckExpired(1));

            assertEquals(0, jobs.claimRouted("SYNC_PRECHECK", "stale-route", "me", 60, true));
            execute("UPDATE sync_task SET dispatch_job_id=2");
            assertEquals(1, jobs.claimRouted("SYNC_PRECHECK", "claim-c", "me", 60, true));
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
        assertEquals(1, jobs.claimRouted("SYNC_START", "owner", "me", 30, true));
        assertEquals("original", jobs.findClaimed("owner").fullSyncEpoch());
    }
    @Test
    void fullRestartBecomesRecoverableOnlyAfterTheVersionedTransitionSucceeds() throws Exception {
        insert(1, "{}");
        execute("UPDATE sync_task SET status='RESUMING',desired_action='RESTART_FULL',version=3");
        execute("UPDATE async_job SET job_type='SYNC_RESTART_FULL'");
        var tasks = session.getMapper(WorkerSyncMapper.class);
        dispatch("RECOVER", "worker");
        assertTrue(tasks.findExpiredRecoverableTasks("worker", 10).isEmpty());
        assertEquals(0, tasks.transitionTask(1, 2, "FULL_SYNCING", null, null, null));
        assertEquals("RESTART_FULL", tasks.findTask(1).desiredAction());
        dispatch("RECOVER", "worker");
        assertTrue(tasks.findExpiredRecoverableTasks("worker", 10).isEmpty());

        dispatch("CONTROL", "worker");
        assertEquals(1, tasks.claimRuntime(1, "restart", "worker", 30, "127.0.0.1", runningControl(1)));
        assertEquals(1, tasks.transitionTask(1, 3, "FULL_SYNCING", null, null, null));
        assertNull(tasks.findTask(1).desiredAction());
        dispatch("RECOVER", "worker");
        assertTrue(tasks.findExpiredRecoverableTasks("worker", 10).isEmpty());
        // The owner dies after publishing FULL_SYNCING, before acknowledging the control job.
        execute("UPDATE sync_runtime SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE)");
        session.clearCache();
        assertEquals(List.of(1L),
                tasks.findExpiredRecoverableTasks("worker", 10).stream().map(WorkerSyncTask::id).toList());
        dispatch("RECOVER", "replacement");
        assertEquals(1, tasks.claimRuntime(1, "next", "replacement", 30, "127.0.0.1", null));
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
        dispatch("RECOVER", "worker");
        var eligible = List.of(1L, 2L, 3L, 4L);
        assertEquals(eligible,
                tasks.findExpiredRecoverableTasks("worker", 10).stream().map(WorkerSyncTask::id).sorted().toList());
        for (long id = 1; id <= 3; id++) {
            assertEquals(1, tasks.transitionTask(id, 0, "RESUMING", null, null, null));
            assertNull(tasks.findTask(id).desiredAction());
        }
        assertEquals(1, tasks.transitionTask(4, 0, "FULL_SYNCING", null, null, null));
        assertEquals("RESUME", tasks.findTask(4).desiredAction());
        assertEquals(eligible,
                tasks.findExpiredRecoverableTasks("worker", 10).stream().map(WorkerSyncTask::id).sorted().toList());
    }

    @Test
    void sameOwnerCannotRenewReleaseParkOrReportForItsSupersededClaim() throws Exception {
        insert(1, "{}");
        var tasks = session.getMapper(WorkerSyncMapper.class);
        dispatch("CONTROL", "worker");
        assertEquals(1, tasks.claimRuntime(1, "first", "worker", 30, "127.0.0.1", runningControl(1)));
        dispatch("CONTROL", "worker");
        assertEquals(1, tasks.claimRuntime(1, "next", "worker", 30, "127.0.0.1", runningControl(1)));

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
            assertEquals(1, jobs.claimRouted("SYNC_START", "legacy-" + i, "me", 30, true));
            assertEquals(i + 1, jobs.findClaimed("legacy-" + i).taskId());
        }
    }
    @Test
    void preclaimFailureRequiresTheCurrentJobOrEligibleStartingRecovery() throws Exception {
        execute("""
                CREATE TABLE sync_task_event (task_id BIGINT,from_status VARCHAR(32),to_status VARCHAR(32),
                  operator_id VARCHAR(128),message TEXT)
                """);
        insert(1, "{}");
        insert(2, "{}");
        execute(FLUSH_INTENT);
        var tasks = session.getMapper(WorkerSyncMapper.class);
        var state = new WorkerMyBatisSyncRepository(tasks, "10.0.0.1");
        var first = runningControl(1);
        state.failPendingStartup(1, 0, "me", first, "prepare failed", "failed");
        assertEquals(SyncContractStatus.FAILED, state.get(1).status());
        dispatch("RECOVER", "replacement");
        assertThrows(SyncRuntimeLeasedException.class, () -> state.failPendingStartup(2, 0, "replacement",
                null, "prepare failed", "START job still pending"));
        execute("UPDATE async_job SET status='FAILED' WHERE id=2");
        state.failPendingStartup(2, 0, "replacement", null, "prepare failed", "failed");
        assertEquals(SyncContractStatus.FAILED, state.get(2).status());
    }

    @Test
    void aNewJobOrTokenOnTheSameProcessInvalidatesTheOldRuntimeClaim() throws Exception {
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        var tasks = session.getMapper(WorkerSyncMapper.class);
        var state = new WorkerMyBatisSyncRepository(tasks, "10.0.0.1");
        insert(1, "{}");
        execute("INSERT INTO async_job(id,biz_id,job_type,status) VALUES (2,1,'SYNC_START','PENDING')");
        execute("UPDATE sync_task SET dispatch_job_id=2");
        assertEquals(1, jobs.claimRouted("SYNC_START", "first", "me", 30, true));
        var first = jobs.findClaimed("first");
        assertEquals(2, first.id());
        assertEquals(0, jobs.claimRouted("SYNC_START", "wrong-job", "me", 30, true));
        execute("UPDATE sync_task SET dispatch_job_id=1, dispatch_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL 5 SECOND)");
        assertThrows(SyncRuntimeLeasedException.class, () -> state.failPendingStartup(1, 0, "me", first,
                "stale", "must not fail the replacement"));
        assertFalse(state.claimRuntime(1, "stale", "me", 30, first));
        assertTrue(
                new WorkerMyBatisControlJobRepository(jobs).renew(2, "first", "me", java.time.Duration.ofMinutes(1)));
        try (var statement = session.getConnection().createStatement();
                var result = statement
                        .executeQuery("SELECT dispatch_until<DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL 10 SECOND)"
                                + " FROM sync_task WHERE id=1")) {
            assertTrue(result.next());
            assertTrue(result.getBoolean(1), "old job must not renew a different dispatch");
        }
        execute("UPDATE sync_task SET dispatch_job_id=2, dispatch_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE)");
        execute("UPDATE async_job SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 SECOND) WHERE id=2");
        assertFalse(state.claimRuntime(1, "expired", "me", 30, first));
        assertEquals(1, jobs.claimRouted("SYNC_START", "second", "me", 30, true));
        assertThrows(SyncRuntimeLeasedException.class, () -> state.failPendingStartup(1, 0, "me", first,
                "old", "same job reclaimed with a new token"));
        assertFalse(state.claimRuntime(1, "old", "me", 30, first));
        assertTrue(state.claimRuntime(1, "current", "me", 30, jobs.findClaimed("second")));
    }

    @Test
    void onlyTheLiveProcessDispatchCanAdmitAControlOrRuntimeClaim() throws Exception {
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        var tasks = session.getMapper(WorkerSyncMapper.class);
        insert(1, "{}");
        execute("UPDATE sync_task SET assigned_worker='me',dispatch_owner=NULL,dispatch_kind=NULL,dispatch_until=NULL");
        assertEquals(0, jobs.claimRouted("SYNC_START", "unassigned", "me", 30, true));
        assertEquals(0, tasks.claimRuntime(1, "unassigned", "me", 30, "10.0.0.1", startToken(1)));
        dispatch("RECOVER", "me");
        assertEquals(0, jobs.claimRouted("SYNC_START", "wrong-kind", "me", 30, true));
        assertEquals(0, tasks.claimRuntime(1, "wrong-kind", "me", 30, "10.0.0.1", startToken(1)));
        dispatch("CONTROL", "me-process-a");
        assertEquals(0, tasks.claimRuntime(1, "wrong-kind", "me-process-a", 30, "10.0.0.1", null));
        for (String other : List.of("other", "me", "me-process-b", "ME-PROCESS-A")) {
            assertEquals(0, jobs.claimRouted("SYNC_START", "wrong-owner", other, 30, true));
            assertEquals(0, tasks.claimRuntime(1, "wrong-owner", other, 30, "10.0.0.1", startToken(1)));
        }
        execute("UPDATE sync_task SET dispatch_until=CURRENT_TIMESTAMP(3)");
        assertEquals(0, jobs.claimRouted("SYNC_START", "expired", "me-process-a", 30, true));
        assertEquals(0, tasks.claimRuntime(1, "expired", "me-process-a", 30, "10.0.0.1", startToken(1)));

        // A missing or stale registry heartbeat cannot authorize a different worker.
        execute("INSERT INTO sync_worker_registry(instance_name,heartbeat_at)"
                + " VALUES ('me',DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 10 MINUTE))");
        dispatch("CONTROL", "me-process-a");
        assertEquals(0, jobs.claimRouted("SYNC_START", "old", "third", 30, true));
        execute("DELETE FROM sync_worker_registry");
        assertEquals(0, jobs.claimRouted("SYNC_START", "missing", "third", 30, true));
        // Simulate a Platform handover while the first worker is preparing its runner.
        assertEquals(1L, jobs.lockCandidate("SYNC_START", "me-process-a", true));
        dispatch("CONTROL", "third");
        assertEquals(0, jobs.claimLocked(1, "SYNC_START", "stale", "me-process-a", 30, true));
        assertEquals(0, tasks.claimRuntime(1, "stale", "me-process-a", 30, "10.0.0.1", startToken(1)));
        assertEquals(1, jobs.claimRouted("SYNC_START", "new", "third", 30, true));
        assertEquals(1, jobs.findClaimed("new").attempt());
        assertEquals(1, tasks.claimRuntime(1, "live", "third", 30, "10.0.0.1", jobs.findClaimed("new")));
        execute("UPDATE sync_task SET dispatch_until=NULL,dispatch_kind=NULL,dispatch_owner=NULL");
        assertEquals(1, tasks.renewRuntime(1, "live", "third", 30, "RUNNING", 10));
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
    void workerLocationAndManualNamesCannotOverrideAPlatformAssignment() throws Exception {
        var jobs = session.getMapper(WorkerControlJobMapper.class);
        insert(1, "{}");
        execute("ALTER TABLE sync_worker_registry ADD region_code VARCHAR(64), ADD idc_code VARCHAR(64),"
                + " ADD location_reported_at DATETIME(3)");
        execute("INSERT INTO sync_worker_registry(instance_name,heartbeat_at,region_code,idc_code,location_reported_at)"
                + " VALUES ('located',CURRENT_TIMESTAMP(3),'east','a',CURRENT_TIMESTAMP(3)),"
                + " ('unknown',CURRENT_TIMESTAMP(3),NULL,NULL,NULL)");
        dispatch("CONTROL", "unknown");
        assertEquals(0, jobs.claimRouted("SYNC_START", "full", "located", 30, true));
        assertEquals(1, jobs.claimRouted("SYNC_START", "available", "unknown", 30, true));
        execute("UPDATE async_job SET job_type='SYNC_PRECHECK',status='PENDING',attempts=0,lease_until=NULL,"
                + "lease_owner=NULL,created_at=CURRENT_TIMESTAMP(3),next_run_at=created_at");
        execute("UPDATE sync_task SET assigned_worker='unknown'");
        assertEquals(0, jobs.claimRouted("SYNC_PRECHECK", "other", "located", 30, true));
        assertEquals(1, jobs.claimRouted("SYNC_PRECHECK", "manual", "unknown", 30, true));
    }

    @Test
    void recoveryPreparationOnlyExtendsLiveEligibleDispatchesAndSkipsLockedRows() throws Exception {
        for (int i = 1; i <= 10; i++)
            insert(i, "{}");
        dispatch("RECOVER", "worker");
        execute("UPDATE sync_task SET dispatch_owner='WORKER' WHERE id=2");
        execute("UPDATE sync_task SET dispatch_kind='CONTROL' WHERE id=3");
        execute("UPDATE sync_task SET dispatch_job_id=4 WHERE id=4");
        execute("UPDATE sync_task SET dispatch_until=CURRENT_TIMESTAMP(3) WHERE id=5");
        execute("UPDATE sync_task SET status='PAUSED' WHERE id=6");
        execute("UPDATE sync_runtime SET lease_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE) WHERE task_id=7");
        execute("UPDATE sync_runtime SET lease_owner=NULL WHERE task_id=8");
        execute("UPDATE sync_task SET dispatch_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL 1 HOUR) WHERE id=9");
        try (var holder = sessions.openSession(false); var tx = sessions.openSession(false)) {
            holder.getConnection().setCatalog(database);
            tx.getConnection().setCatalog(database);
            try (var lock = holder.getConnection().createStatement()) {
                lock.executeUpdate("UPDATE sync_task SET assigned_worker='other' WHERE id=10");
            }
            var state = new WorkerMyBatisSyncRepository(tx.getMapper(WorkerSyncMapper.class), "10.0.0.1");
            for (int i = 1; i <= 10; i++)
                state.renewRecoveryDispatch(i, "worker", 120);
            tx.commit(true);
            holder.rollback(true);
        }
        try (var query = session.getConnection().createStatement();
                var rows = query.executeQuery("""
                        SELECT t.id, TIMESTAMPDIFF(SECOND,CURRENT_TIMESTAMP(3),t.dispatch_until),
                               r.runtime_id,r.fencing_generation,t.version
                        FROM sync_task t JOIN sync_runtime r ON t.id=r.task_id ORDER BY t.id
                        """)) {
            for (int i = 1; i <= 10; i++) {
                assertTrue(rows.next());
                assertEquals(i, rows.getInt(1));
                int remaining = rows.getInt(2);
                if (i == 1)
                    assertTrue(remaining > 90 && remaining <= 120);
                else if (i == 9)
                    assertTrue(remaining > 3000);
                else
                    assertTrue(remaining <= 30, "unexpected dispatch extension for task " + i);
                assertEquals("old-runtime", rows.getString(3));
                assertEquals(0, rows.getLong(4));
                assertEquals(0, rows.getLong(5));
            }
        }
        dispatch("CONTROL", "worker");
        var state = new WorkerMyBatisSyncRepository(session.getMapper(WorkerSyncMapper.class), "10.0.0.1");
        assertFalse(state.claimRuntime(1, "superseded", "worker", 120, null));
    }

    @Test
    void onlyAssignedRecoveriesArePagedAndAllEligibilityIsRecheckedAtClaim() throws Exception {
        insert(1, "{}");
        insert(2, "{}");
        var tasks = session.getMapper(WorkerSyncMapper.class);
        assertTrue(tasks.findExpiredRecoverableTasks("me", 5).isEmpty());
        dispatch("RECOVER", "worker");
        execute("UPDATE sync_task SET dispatch_owner='worker-other' WHERE id=1");
        assertEquals(2L, tasks.findExpiredRecoverableTasks("worker", 1).getFirst().id());
        assertTrue(tasks.findExpiredRecoverableTasks("WORKER", 5).isEmpty());
        assertEquals(0, tasks.claimRuntime(1, "wrong", "worker", 30, "10.0.0.1", null));
        execute("UPDATE sync_task SET dispatch_until=CURRENT_TIMESTAMP(3) WHERE id=2");
        assertTrue(tasks.findExpiredRecoverableTasks("worker", 5).isEmpty());
        assertEquals(0, tasks.claimRuntime(2, "late", "worker", 30, "10.0.0.1", null));
        dispatch("RECOVER", "worker");
        for (String status : List.of("PAUSING", "PAUSED", "BLOCKED", "CANCELLED", "STARTING")) {
            execute("UPDATE sync_task SET status='" + status + "' WHERE id=2");
            // STARTING still has a live START job.
            assertEquals(0, tasks.claimRuntime(2, "withdrawn", "worker", 30, "10.0.0.1", null), status);
        }
        execute("UPDATE async_job SET status='FAILED' WHERE id=2");
        execute("UPDATE sync_runtime SET phase='SHUTDOWN',lease_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE)");
        assertTrue(tasks.findExpiredRecoverableTasks("worker", 5).isEmpty());
        assertEquals(0, tasks.claimRuntime(2, "too-soon", "worker", 30, "10.0.0.1", null));
        execute("UPDATE sync_runtime SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 SECOND)");
        assertEquals(2, tasks.findExpiredRecoverableTasks("worker", 5).size());
        var state = new WorkerMyBatisSyncRepository(tasks, "10.0.0.1");
        assertTrue(state.claimRuntime(2, "next", "worker", 30, null));
        // Even a second lease expiry inside the original grant TTL cannot reuse the old dispatch.
        execute("UPDATE sync_runtime SET lease_until=NOW(3)-INTERVAL 1 SECOND WHERE task_id=2");
        assertEquals(List.of(1L),
                tasks.findExpiredRecoverableTasks("worker", 5).stream().map(WorkerSyncTask::id).toList());
        assertEquals(0, tasks.claimRuntime(2, "duplicate", "worker", 30, "10.0.0.1", null));
    }

    private void insert(long id, String policy) throws Exception {
        try (var insert = session.getConnection().prepareStatement(
                "INSERT INTO sync_task(id,command_policy_json,status,dispatch_owner,dispatch_kind,dispatch_until,dispatch_job_id)"
                        + " VALUES (?,?,'INCR_SYNCING','me','CONTROL',DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL 30 SECOND),?)")) {
            insert.setLong(1, id);
            insert.setString(2, policy);
            insert.setLong(3, id);
            insert.executeUpdate();
        }
        execute("INSERT INTO async_job(id,biz_id,job_type,status) VALUES (" + id + "," + id
                + ",'SYNC_START','PENDING')");
        execute("INSERT INTO sync_runtime(task_id,runtime_id,lease_owner,lease_until) VALUES (" + id
                + ",'old-runtime','old-worker',DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 MINUTE))");
    }
    private static WorkerControlJob startToken(long taskId) {
        return new WorkerControlJob(taskId, "SYNC_START", taskId, "control-" + taskId, null);
    }

    private WorkerControlJob runningControl(long taskId) throws Exception {
        var token = startToken(taskId).leaseOwner();
        execute("UPDATE async_job SET status='RUNNING',lease_owner='" + token
                + "',lease_until=DATE_ADD(CURRENT_TIMESTAMP(3), INTERVAL 1 MINUTE) WHERE id=" + taskId);
        return session.getMapper(WorkerControlJobMapper.class).findClaimed(token);
    }

    private void dispatch(String kind, String process) throws SQLException {
        session.clearCache();
        try (var statement = session.getConnection().prepareStatement("""
                UPDATE sync_task SET dispatch_kind=?,dispatch_owner=?,dispatch_job_id=IF(?='CONTROL',id,NULL),
                    dispatch_until=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL 30 SECOND)
                """)) {
            statement.setString(1, kind);
            statement.setString(2, process);
            statement.setString(3, kind);
            statement.executeUpdate();
        }
    }

    private void execute(String sql) throws Exception {
        session.clearCache();
        try (var statement = session.getConnection().createStatement()) {
            statement.execute(sql);
        }
    }
}
