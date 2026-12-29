package io.github.susongyan.redisops.platform.bootstrap;

import io.github.susongyan.redisops.platform.application.sync.SyncDispatchService;
import io.github.susongyan.redisops.platform.infrastructure.persistence.SyncDispatchMapper;
import io.github.susongyan.redisops.platform.infrastructure.persistence.SyncMapper;
import java.sql.Connection;
import java.sql.Statement;
import java.util.*;
import org.apache.ibatis.datasource.unpooled.UnpooledDataSource;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.*;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "SYNC_POLICY_TEST_MYSQL", matches = "jdbc:mysql://127\\.0\\.0\\.1:[0-9]+/")
class SyncDispatchMysqlTest {
    private SqlSessionFactory sessions;
    private String database;
    private SqlSession session;
    private Statement sql;
    private SyncDispatchMapper mapper;
    private SyncDispatchService service;

    @BeforeEach
    void prepare() throws Exception {
        var source = new UnpooledDataSource("com.mysql.cj.jdbc.Driver", System.getenv("SYNC_POLICY_TEST_MYSQL"), "root",
                "");
        var config = new Configuration(new Environment("fixture", new JdbcTransactionFactory(), source));
        config.setMapUnderscoreToCamelCase(true);
        config.addMapper(SyncDispatchMapper.class);
        config.addMapper(SyncMapper.class);
        sessions = new SqlSessionFactoryBuilder().build(config);
        session = sessions.openSession(false);
        session.getConnection().setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
        sql = session.getConnection().createStatement();
        String name = "sync_dispatch_test_" + UUID.randomUUID().toString().replace("-", "");
        sql.execute("CREATE DATABASE " + name);
        database = name;
        sql.execute("USE " + database);
        sql.execute(
                """
                        CREATE TABLE sync_task(id BIGINT PRIMARY KEY, status VARCHAR(32), desired_action VARCHAR(32),
                          command_policy_json JSON, version BIGINT DEFAULT 5,
                          updated_at DATETIME(3) DEFAULT '2020-01-01' ON UPDATE CURRENT_TIMESTAMP(3),
                          write_fenced BOOLEAN, write_fence_note VARCHAR(32),blocked_reason VARCHAR(32),full_sync_epoch VARCHAR(36),
                          rate_limit_ops BIGINT, bandwidth_limit_bytes_per_second BIGINT, spool_limit_bytes BIGINT,
                          full_apply_concurrency INT,full_apply_pipeline_size INT,incremental_apply_pipeline_size INT,
                          reset_mode VARCHAR(32),buffer_mode VARCHAR(32),last_rpo_seconds BIGINT,last_error VARCHAR(32),
                          finished_at DATETIME(3)) ENGINE=InnoDB
                        """);
        sql.execute("""
                CREATE TABLE sync_runtime(task_id BIGINT PRIMARY KEY,lease_owner VARCHAR(160),lease_until DATETIME(3),
                  phase VARCHAR(32), heartbeat_at DATETIME(3)) ENGINE=InnoDB
                """);
        sql.execute("""
                CREATE TABLE async_job(id BIGINT PRIMARY KEY,biz_id BIGINT,job_type VARCHAR(64),
                  status VARCHAR(32) DEFAULT 'PENDING',next_run_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
                  lease_until DATETIME(3)) ENGINE=InnoDB
                """);
        sql.execute("CREATE TABLE sync_task_event(operator_id VARCHAR(128) NOT NULL) ENGINE=InnoDB");
        for (String migration : List.of("V39__sync_worker_registry_and_task_assignment.sql",
                "V51__sync_worker_location.sql",
                "V53__sync_dispatch.sql",
                "V54__sync_event_operator_width.sql"))
            ScriptUtils.executeSqlScript(session.getConnection(), new ClassPathResource("db/migration/" + migration));
        sql.execute(
                """
                        INSERT INTO sync_worker_registry(instance_name,runtime_owner,heartbeat_at,dispatch_reported_at,max_tasks,max_prechecks)
                        VALUES ('a','a-process',NOW(3),NOW(3),1,1),('b','b-process',NOW(3),NOW(3),1,1),
                          ('offline','old',NOW(3)-INTERVAL 1 DAY,NOW(3)-INTERVAL 1 DAY,10,10),
                          ('downgraded','obsolete',NOW(3),NOW(3)-INTERVAL 1 DAY,10,10),('legacy',NULL,NOW(3),NULL,NULL,NULL)
                        """);
        sql.execute(
                """
                        INSERT INTO sync_task(id,status,command_policy_json) VALUES
                          (1,'STARTING',JSON_OBJECT('policyVersion','v3')),(2,'STARTING',JSON_OBJECT()),(3,'STARTING',JSON_OBJECT()),
                          (4,'CHECKING',JSON_OBJECT()),(5,'INCR_SYNCING',JSON_OBJECT()),(6,'RESUMING',JSON_OBJECT()),
                          (7,'PAUSED',JSON_OBJECT()),(8,'STARTING',JSON_OBJECT('policyVersion','v4'))
                        """);
        session.commit(true);
        mapper = session.getMapper(SyncDispatchMapper.class);
        service = new SyncDispatchService(mapper,
                org.mockito.Mockito.mock(io.github.susongyan.redisops.platform.domain.sync.SyncRepository.class), 60,
                30);
    }

    @AfterEach
    void close() throws Exception {
        if (session == null)
            return;
        try (var closedSession = session; var closedStatement = sql) {
            session.rollback(true);
            if (database != null)
                sql.execute("DROP DATABASE " + database);
        }
    }

    private String read(String query) throws Exception {
        try (var row = sql.executeQuery(query)) {
            assertTrue(row.next());
            return row.getString(1);
        }
    }

    @Test
    void platformMutexIsReleasedOnRollbackWithoutAnOwnerTimeout() throws Exception {
        try (var second = sessions.openSession(false)) {
            second.getConnection().setCatalog(database);
            assertTrue(mapper.lockDispatcher().isPresent());
            var peer = second.getMapper(SyncDispatchMapper.class);
            assertTrue(peer.lockDispatcher().isEmpty());
            session.rollback(true);
            second.clearCache();
            assertTrue(peer.lockDispatcher().isPresent());
        }
    }

    @Test
    void baselineMixedCollationsPreserveManualAssignment() throws Exception {
        sql.execute(
                "ALTER TABLE sync_worker_registry MODIFY instance_name VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL");
        sql.execute(
                "ALTER TABLE sync_task MODIFY assigned_worker VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
        sql.execute("UPDATE sync_task SET assigned_worker='b' WHERE id=1");
        sql.execute("INSERT INTO async_job(id,biz_id,job_type) VALUES (21,1,'SYNC_START')");
        assertEquals("b", mapper.pending(60).getFirst().manual());
        assertEquals(1, service.dispatch());
        assertEquals("b-process", read("SELECT dispatch_owner FROM sync_task WHERE id=1"));
    }

    @Test
    void reservationsAndLeaseOccupancyAreNotDoubleCounted() throws Exception {
        sql.execute("UPDATE sync_task SET assigned_worker='b',updated_at=updated_at WHERE id=1");
        sql.execute("UPDATE sync_worker_registry SET region_code='ignored',idc_code='ignored' WHERE instance_name='a'");
        sql.execute("""
                INSERT INTO async_job(id,biz_id,job_type) VALUES
                  (21,1,'SYNC_START'),(22,2,'SYNC_START'),(23,3,'SYNC_START'),(24,4,'SYNC_PRECHECK'),
                  (25,5,'SYNC_PAUSE'),(26,8,'SYNC_START')
                """);
        sql.execute("INSERT INTO sync_runtime VALUES(5,'a-process',NOW(3)+INTERVAL 1 MINUTE,'INCR_SYNCING',NOW(3))");
        assertEquals(2, mapper.workers(60).size());
        assertEquals(3, service.dispatch());
        assertEquals("1:b-process,4:a-process,5:a-process",
                read("SELECT GROUP_CONCAT(CONCAT(id,':',dispatch_owner) ORDER BY id) FROM sync_task"));
        assertEquals("1", read("SELECT MIN(version=5 AND updated_at='2020-01-01') FROM sync_task"));
        session.commit(true);
        assertEquals(0, service.dispatch());
        sql.execute("UPDATE async_job SET status='SUCCEEDED' WHERE id=21");
        sql.execute("UPDATE sync_runtime SET phase='FAILED' WHERE task_id=5");
        session.commit(true);
        assertEquals(2, service.dispatch());
    }

    @Test
    void validControlLeaseBlocksRedeliveryAndExpiryPermitsAnotherProcess() throws Exception {
        sql.execute("""
                INSERT INTO async_job(id,biz_id,job_type,status,lease_until) VALUES
                  (50,5,'SYNC_RATE_LIMIT','RUNNING',NOW(3)+INTERVAL 60 SECOND)
                """);
        sql.execute(
                "UPDATE sync_task SET dispatch_owner='a-process',dispatch_kind='CONTROL',dispatch_job_id=50,dispatch_until=NOW(3)-INTERVAL 1 SECOND WHERE id=5");
        assertEquals(0, service.dispatch());
        assertEquals("a-process", read("SELECT dispatch_owner FROM sync_task WHERE id=5"));
        sql.execute("UPDATE async_job SET lease_until=NOW(3)-INTERVAL 1 SECOND WHERE id=50");
        session.commit(true);
        assertEquals(1, service.dispatch());
        assertEquals("b-process", read("SELECT dispatch_owner FROM sync_task WHERE id=5"));
    }

    @Test
    void sameTaskGetsANewGrantForItsNextJobOnlyAfterAClaimEnds() throws Exception {
        sql.execute("INSERT INTO async_job(id,biz_id,job_type) VALUES(44,4,'SYNC_PRECHECK')");
        assertEquals(1, service.dispatch());
        assertEquals("44", read("SELECT dispatch_job_id FROM sync_task WHERE id=4"));
        sql.execute("UPDATE async_job SET status='RUNNING',lease_until=NOW(3)+INTERVAL 1 MINUTE WHERE id=44");
        sql.execute("INSERT INTO async_job(id,biz_id,job_type) VALUES(45,4,'SYNC_START')");
        session.commit(true);
        assertEquals(0, service.dispatch());
        assertEquals("44", read("SELECT dispatch_job_id FROM sync_task WHERE id=4"));
        sql.execute("UPDATE async_job SET status='SUCCEEDED',lease_until=NULL WHERE id=44");
        session.commit(true);
        assertEquals(1, service.dispatch());
        assertEquals("45", read("SELECT dispatch_job_id FROM sync_task WHERE id=4"));
    }

    @Test
    void recoveryComparesProcessHeartbeatToLastRuntimeRenewal() throws Exception {
        sql.execute(
                "INSERT INTO sync_runtime VALUES(5,'a-process',NOW(3)-INTERVAL 1 SECOND,'INCR_SYNCING',NOW(3)-INTERVAL 31 SECOND)");
        sql.execute(
                "UPDATE sync_worker_registry SET heartbeat_at=NOW(3)-INTERVAL 34 SECOND,dispatch_reported_at=heartbeat_at WHERE instance_name='a'");
        assertEquals(1, service.dispatch());
        assertEquals("b-process", read("SELECT dispatch_owner FROM sync_task WHERE id=5"));
        sql.execute(
                "UPDATE sync_worker_registry SET heartbeat_at=NOW(3),dispatch_reported_at=heartbeat_at WHERE instance_name='a'");
        sql.execute("UPDATE sync_task SET dispatch_owner=NULL,dispatch_kind=NULL,dispatch_until=NULL WHERE id=5");
        session.commit(true);
        assertEquals(1, service.dispatch());
        assertEquals("a-process", read("SELECT dispatch_owner FROM sync_task WHERE id=5"));
    }

    @Test
    void progressUsesCurrentFullEpochAndLatestMetricPerActiveChannel() throws Exception {
        sql.execute("ALTER TABLE sync_task ADD created_at DATETIME(3) DEFAULT '2020-01-01'");
        sql.execute(
                "ALTER TABLE sync_runtime ADD fencing_generation BIGINT DEFAULT 7, ADD spool_bytes BIGINT DEFAULT 88");
        sql.execute(
                "ALTER TABLE sync_task_event ADD task_id BIGINT, ADD from_status VARCHAR(32), ADD to_status VARCHAR(32), ADD created_at DATETIME(3)");
        ScriptUtils.executeSqlScript(session.getConnection(),
                new ClassPathResource("db/migration/V11__sync_full_progress.sql"));
        sql.execute(
                "CREATE TABLE sync_channel_checkpoint(task_id BIGINT, channel_id VARCHAR(160),replication_id VARCHAR(80),received_offset BIGINT,applied_offset BIGINT, updated_at DATETIME(3))");
        sql.execute(
                "CREATE TABLE sync_metric_snapshot(id BIGINT PRIMARY KEY,task_id BIGINT,channel_id VARCHAR(160),offset_gap_bytes BIGINT,backlog_bytes BIGINT,collected_at DATETIME(3),KEY idx_sync_metric_task_time(task_id,collected_at))");
        sql.execute("UPDATE sync_task SET status='FULL_SYNCING',full_sync_epoch='new' WHERE id=1");
        sql.execute("UPDATE sync_task SET status='CAUGHT_UP' WHERE id IN (2,3)");
        sql.execute(
                "INSERT INTO sync_runtime(task_id,lease_owner,lease_until) SELECT id,'a-process',NOW(3)+INTERVAL 1 MINUTE FROM sync_task");
        sql.execute("UPDATE sync_runtime SET lease_until=NOW(3)-INTERVAL 1 SECOND WHERE task_id=2");
        sql.execute("""
                INSERT INTO sync_full_progress(task_id,full_sync_epoch,channel_id,lane,stage,parsed_bytes,status)
                VALUES (1,'old','old',-1,'RESTORING',8,'COMPLETED'),(1,'new','m',0,'RESTORING',2,'RUNNING'),
                       (1,'new','m',-1,'RESTORING',10,'RUNNING')
                """);
        sql.execute("INSERT INTO sync_task_event VALUES('test',5,'READY','STARTING',NOW(3)-INTERVAL 1 DAY)");
        sql.execute("""
                INSERT INTO sync_channel_checkpoint VALUES(5,'a','r',100,60,NOW(3)),(5,'b','r',20,20,NOW(3)),
                    (5,'retired','r',0,0,NOW(3)-INTERVAL 2 DAY)
                """);
        sql.execute("""
                INSERT INTO sync_metric_snapshot VALUES(21,5,'a',50,90,NOW(3)-INTERVAL 1 SECOND),
                    (22,5,'a',40,80,NOW(3)),(23,5,'b',0,0,NOW(3)-INTERVAL 1 DAY)
                """);
        var rows = session.getMapper(SyncMapper.class).findRunningProgress(300);
        assertEquals(4, rows.size());
        assertEquals(10, rows.get(0).parsed());
        assertEquals("RUNNING", rows.get(0).fullStatus());
        assertEquals(3, rows.get(1).taskId());
        assertNull(rows.get(1).channel());
        assertEquals("a", rows.get(2).channel());
        assertEquals(7, rows.get(2).generation());
        assertEquals(22L, rows.get(2).metricId());
        assertEquals(80, rows.get(2).backlog());
        assertEquals(88, rows.get(2).spoolBytes());
        assertNotNull(rows.get(2).observedAt());
        assertNull(rows.get(3).metricId());
    }

    @Test
    void recoversOnlyExpiredEligibleRuntimeAndWaitsForDelayedStart() throws Exception {
        sql.execute("""
                INSERT INTO sync_runtime(task_id,lease_owner,lease_until,phase)
                SELECT id,CONCAT('b-',UUID()),NOW(3)-INTERVAL 1 SECOND,'SHUTDOWN' FROM sync_task
                """);
        sql.execute("UPDATE sync_runtime SET lease_until=NOW(3)+INTERVAL 1 MINUTE WHERE task_id IN (2,3)");
        sql.execute("UPDATE sync_task SET dispatch_owner='a-process',dispatch_kind='CONTROL',dispatch_job_id=99,"
                + "dispatch_until=NOW(3)+INTERVAL 10 SECOND WHERE id=5");
        sql.execute("UPDATE sync_task SET desired_action='RESTART_FULL' WHERE id=6");
        sql.execute(
                "INSERT INTO async_job(id,biz_id,job_type,next_run_at) VALUES(101,1,'SYNC_START',NOW(3)+INTERVAL 1 MINUTE)");
        assertEquals(1, service.dispatch());
        assertNull(read("SELECT dispatch_job_id FROM sync_task WHERE id=5"));
        assertEquals("5:b-process:RECOVER",
                read("SELECT GROUP_CONCAT(CONCAT(id,':',dispatch_owner,':',dispatch_kind)) FROM sync_task"));
    }

    @Test
    void longestWorkerIdentityFitsTheLeaseAndEventWithoutTruncation() throws Exception {
        sql.execute("INSERT INTO sync_runtime(task_id) VALUES(7)");
        sql.execute("UPDATE sync_runtime SET lease_owner=CONCAT(REPEAT('x',128),'-',UUID()) WHERE task_id=7");
        assertEquals("165", read("SELECT LENGTH(lease_owner) FROM sync_runtime WHERE task_id=7"));
        sql.execute("INSERT INTO sync_task_event SELECT CONCAT('sync:',lease_owner) FROM sync_runtime WHERE task_id=7");
        assertEquals("170", read("SELECT LENGTH(operator_id) FROM sync_task_event"));
        assertEquals("sync:" + read("SELECT lease_owner FROM sync_runtime WHERE task_id=7"),
                read("SELECT operator_id FROM sync_task_event"));
    }

    @Test
    void manualReassignmentClearsTheOldGrantAndAStaleVersionCannotReinstallIt() throws Exception {
        sql.execute("INSERT INTO async_job(id,biz_id,job_type) VALUES(42,4,'SYNC_PRECHECK')");
        var before = mapper.pending(60).getFirst();
        var beforeWorker = mapper.workers(60).getFirst();
        assertEquals(1, service.dispatch());
        SyncMapper.TaskRow row = new SyncMapper.TaskRow();
        row.id = 4L;
        row.assignedWorker = "b";
        row.status = "CHECKING";
        row.desiredAction = "PRECHECK";
        assertEquals(1, session.getMapper(SyncMapper.class).updateTask(row, 5));
        assertEquals("1", read(
                "SELECT dispatch_owner IS NULL AND dispatch_until IS NULL AND dispatch_kind IS NULL AND dispatch_job_id IS NULL FROM sync_task WHERE id=4"));
        assertEquals(0, mapper.assign(before, beforeWorker, 30, 60));
        assertEquals(1, service.dispatch());
        assertEquals("b-process", read("SELECT dispatch_owner FROM sync_task WHERE id=4"));
    }

    @Test
    void staleCandidateCannotOverrideAClaimOrAReplacedProcess() throws Exception {
        sql.execute("INSERT INTO async_job(id,biz_id,job_type) VALUES(88,4,'SYNC_PRECHECK')");
        var before = mapper.pending(60).getFirst();
        var beforeWorker = mapper.workers(60).getFirst();
        sql.execute("UPDATE async_job SET status='RUNNING',lease_until=NOW(3)+INTERVAL 60 SECOND WHERE id=88");
        assertEquals(0, mapper.assign(before, beforeWorker, 30, 60));
        sql.execute("UPDATE async_job SET status='RETRY',lease_until=NULL WHERE id=88");
        sql.execute("UPDATE sync_worker_registry SET runtime_owner='a-restart' WHERE instance_name='a'");
        assertEquals(0, mapper.assign(before, beforeWorker, 30, 60));
        session.clearCache();
        assertEquals(1, mapper.assign(before, mapper.workers(60).getFirst(), 30, 60));
    }
}
