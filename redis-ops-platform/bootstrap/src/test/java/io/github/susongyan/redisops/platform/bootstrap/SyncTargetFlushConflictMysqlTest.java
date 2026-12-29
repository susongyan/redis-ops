package io.github.susongyan.redisops.platform.bootstrap;

import io.github.susongyan.redisops.platform.infrastructure.persistence.MyBatisSyncRepository;
import io.github.susongyan.redisops.platform.infrastructure.persistence.SyncMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.ibatis.datasource.unpooled.UnpooledDataSource;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

/** Two independent Platform admission transactions against a disposable local schema. */
@EnabledIfEnvironmentVariable(named = "SYNC_POLICY_TEST_MYSQL", matches = "jdbc:mysql://127\\.0\\.0\\.1:[0-9]+/")
class SyncTargetFlushConflictMysqlTest {
    private SqlSessionFactory sessions;
    private String database;

    @BeforeEach
    void createFixture() throws Exception {
        var dataSource = new UnpooledDataSource("com.mysql.cj.jdbc.Driver", System.getenv("SYNC_POLICY_TEST_MYSQL"),
                "root", "");
        var configuration = new Configuration(new Environment("fixture", new JdbcTransactionFactory(), dataSource));
        configuration.addMapper(SyncMapper.class);
        sessions = new SqlSessionFactoryBuilder().build(configuration);
        try (var admin = sessions.openSession(true); var sql = admin.getConnection().createStatement()) {
            String name = "sync_admission_" + UUID.randomUUID().toString().replace("-", "");
            sql.execute("CREATE DATABASE " + name);
            database = name;
            sql.execute("USE " + database);
            sql.execute("CREATE TABLE redis_cluster(id BIGINT PRIMARY KEY, deleted_at DATETIME(3)) ENGINE=InnoDB");
            sql.execute("""
                    CREATE TABLE sync_task(id BIGINT PRIMARY KEY, target_cluster_id BIGINT, target_db INT,
                      status VARCHAR(32), desired_action VARCHAR(32), reset_mode VARCHAR(32),
                      KEY(target_cluster_id)) ENGINE=InnoDB
                    """);
            sql.execute("""
                    CREATE TABLE sync_runtime(task_id BIGINT PRIMARY KEY, lease_owner VARCHAR(160),
                      lease_until DATETIME(3), phase VARCHAR(32)) ENGINE=InnoDB
                    """);
            sql.execute("INSERT INTO redis_cluster VALUES (22,NULL)");
            sql.execute("INSERT INTO sync_task VALUES (1,22,0,'READY',NULL,'PRESERVE'),"
                    + "(2,22,0,'READY',NULL,'PRESERVE'),(3,22,1,'PAUSED',NULL,'FLUSH')");
        }
    }

    @AfterEach
    void dropFixture() throws Exception {
        if (database != null)
            try (var admin = sessions.openSession(true); var sql = admin.getConnection().createStatement()) {
                sql.execute("DROP DATABASE " + database);
            }
    }

    private MyBatisSyncRepository repository(SqlSession session) throws Exception {
        session.getConnection().setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
        session.getConnection().setCatalog(database);
        return new MyBatisSyncRepository(session.getMapper(SyncMapper.class), null);
    }

    @Test
    void workerGrantTemplateAllowsStartToCheckExpiryWithoutReadingReportContents() throws Exception {
        var grants = Files.readAllLines(Path.of("..", "sql", "10-worker-grants.sql.template")).stream()
                .filter(line -> line.startsWith("GRANT ")
                        && line.contains(" ON redis_governance.sync_precheck_report "))
                .toList();
        assertFalse(grants.isEmpty());
        var worker = "w_" + UUID.randomUUID().toString().replace("-", "").substring(0, 24);
        var account = "'" + worker + "'@'%'";
        var password = UUID.randomUUID().toString();
        try (var admin = sessions.openSession(true); var sql = admin.getConnection().createStatement()) {
            sql.execute("USE " + database);
            sql.execute("""
                    CREATE TABLE sync_precheck_report(id BIGINT AUTO_INCREMENT PRIMARY KEY,task_id BIGINT,
                      status VARCHAR(32),report_json JSON,checked_at DATETIME(3),valid_until DATETIME(3))
                    """);
            sql.execute("CREATE USER " + account + " IDENTIFIED BY '" + password + "'");
            try {
                for (var grant : grants) {
                    assertTrue(grant.endsWith(" TO 'redis_ops_worker'@'REPLACE_WORKER_HOST';"));
                    sql.execute(grant.replace("redis_governance.", database + ".")
                            .replace("'redis_ops_worker'@'REPLACE_WORKER_HOST'", account));
                }
                var restricted = new UnpooledDataSource("com.mysql.cj.jdbc.Driver",
                        System.getenv("SYNC_POLICY_TEST_MYSQL") + database, worker, password);
                try (var connection = restricted.getConnection(); var statement = connection.createStatement()) {
                    // The previous attempt ran on a worker whose clock was ahead.
                    statement.execute("""
                            INSERT INTO sync_precheck_report(task_id,status,report_json,checked_at,valid_until)
                            VALUES(1,'FAILED',JSON_OBJECT(),NOW(3)+INTERVAL 1 MINUTE,NULL),
                                  (1,'PASSED',JSON_OBJECT(),NOW(3),NOW(3)+INTERVAL 10 MINUTE)
                            """);
                    assertEquals("PASSED", admin.getMapper(SyncMapper.class).findLatestPrecheck(1).status());
                    // WorkerSyncMapper.latestPrecheckExpired, executed with the template's grants only.
                    try (var rows = statement.executeQuery(
                            """
                                    SELECT CASE WHEN status<>'PASSED' OR valid_until IS NULL OR valid_until<=CURRENT_TIMESTAMP(3)
                                      THEN 1 ELSE 0 END FROM sync_precheck_report WHERE task_id=1 ORDER BY id DESC LIMIT 1
                                    """)) {
                        assertTrue(rows.next());
                        assertEquals(0, rows.getInt(1));
                    }
                    var denied = assertThrows(SQLException.class,
                            () -> statement.executeQuery("SELECT report_json FROM sync_precheck_report"));
                    assertEquals("42000", denied.getSQLState());
                }
            } finally {
                sql.execute("DROP USER " + account);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"FLUSH,true", "FLUSH,false", "PRESERVE,true", "PRESERVE,false"})
    void secondTransactionSeesCommittedIntentDespiteOlderSnapshot(String firstMode, boolean secondFlush)
            throws Exception {
        try (var executor = Executors.newSingleThreadExecutor(); var first = sessions.openSession(false)) {
            assertTrue(repository(first).lockTargetAndFindFlushConflict(1, 22, 0, firstMode.equals("FLUSH")).isEmpty());
            var snapshotRead = new CountDownLatch(1);
            var result = executor.submit(() -> {
                try (var second = sessions.openSession(false)) {
                    var incoming = repository(second);
                    try (var sql = second.getConnection().createStatement();
                            var rows = sql.executeQuery("SELECT status FROM sync_task WHERE id=1")) {
                        assertTrue(rows.next());
                        assertEquals("READY", rows.getString(1));
                    }
                    snapshotRead.countDown();
                    return incoming.lockTargetAndFindFlushConflict(2, 22, 0, secondFlush);
                }
            });
            assertTrue(snapshotRead.await(5, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> result.get(100, TimeUnit.MILLISECONDS));
            try (var sql = first.getConnection().prepareStatement(
                    "UPDATE sync_task SET status='STARTING',desired_action='START',reset_mode=? WHERE id=1")) {
                sql.setString(1, firstMode);
                assertEquals(1, sql.executeUpdate());
            }
            first.commit(true);
            assertEquals(secondFlush || firstMode.equals("FLUSH") ? Optional.of(1L) : Optional.empty(),
                    result.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void protectsRecoverableTasksWithoutReservingTargetsForDormantRuntimes() throws Exception {
        try (var session = sessions.openSession(false)) {
            var repository = repository(session);
            try (Statement sql = session.getConnection().createStatement()) {
                // Clear MyBatis' transaction-local cache after each direct JDBC change.
                for (String status : List.of("STARTING", "FULL_SYNCING", "INCR_SYNCING", "CAUGHT_UP", "PAUSING",
                        "PAUSED", "RESUMING", "STOPPING", "BLOCKED")) {
                    sql.execute("UPDATE sync_task SET status='" + status + "' WHERE id=1");
                    session.clearCache();
                    assertEquals(Optional.of(1L), repository.lockTargetAndFindFlushConflict(2, 22, 0, true), status);
                    assertTrue(repository.lockTargetAndFindFlushConflict(2, 22, 0, false).isEmpty(), status);
                    assertTrue(repository.lockTargetAndFindFlushConflict(1, 22, 0, true).isEmpty(), status);
                }
                sql.execute(
                        "UPDATE sync_task SET status='RESUMING',desired_action='RESTART_FULL',reset_mode='FLUSH' WHERE id=1");
                session.clearCache();
                assertEquals(Optional.of(1L), repository.lockTargetAndFindFlushConflict(2, 22, 0, false));
                sql.execute("UPDATE sync_task SET desired_action='RESUME' WHERE id=1");
                session.clearCache();
                assertTrue(repository.lockTargetAndFindFlushConflict(2, 22, 0, false).isEmpty());
                sql.execute("UPDATE sync_task SET status='CANCELLED' WHERE id=1");
                sql.execute("INSERT INTO sync_runtime VALUES (1,'worker',NOW(3)+INTERVAL 1 MINUTE,'PREPARED')");
                session.clearCache();
                assertEquals(Optional.of(1L), repository.lockTargetAndFindFlushConflict(2, 22, 0, true));
                sql.execute("UPDATE sync_runtime SET lease_until=NOW(3)-INTERVAL 1 SECOND");
                session.clearCache();
                assertTrue(repository.lockTargetAndFindFlushConflict(2, 22, 0, true).isEmpty());
                sql.execute("UPDATE sync_task SET status='FAILED' WHERE id=1");
                sql.execute("UPDATE sync_runtime SET phase='FAILED',lease_until=NOW(3)+INTERVAL 1 MINUTE");
                session.clearCache();
                assertTrue(repository.lockTargetAndFindFlushConflict(2, 22, 0, true).isEmpty());
            }
        }
    }
}
