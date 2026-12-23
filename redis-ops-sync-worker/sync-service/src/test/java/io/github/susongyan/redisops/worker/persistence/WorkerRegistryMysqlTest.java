package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.worker.runtime.WorkerHeartbeat;
import io.github.susongyan.redisops.worker.runtime.WorkerIdentity;
import org.apache.ibatis.datasource.unpooled.UnpooledDataSource;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.boot.info.BuildProperties;

import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** Opt-in local MySQL fixture isolated from the control-job tests. */
class WorkerRegistryMysqlTest {
    @Test
    void heartbeatsSurviveSchemaUpgradeLocationChangesAndWorkerRollback() throws Exception {
        String url = System.getenv("SYNC_POLICY_TEST_MYSQL");
        Assumptions.assumeTrue(url != null && url.startsWith("jdbc:mysql://127.0.0.1:"));
        var configuration = new Configuration(new Environment("fixture", new JdbcTransactionFactory(),
                new UnpooledDataSource("com.mysql.cj.jdbc.Driver", url, "root", "")));
        configuration.addMapper(WorkerRegistryMapper.class);
        String database = "sync_registry_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var session = new SqlSessionFactoryBuilder().build(configuration).openSession(true);
                var sql = session.getConnection().createStatement()) {
            sql.execute("CREATE DATABASE " + database);
            try {
                sql.execute("USE " + database);
                sql.execute("""
                        CREATE TABLE sync_worker_registry (
                          instance_name VARCHAR(128) PRIMARY KEY,worker_ip VARCHAR(64),worker_port INT,
                          version VARCHAR(128),started_at TIMESTAMP(3),heartbeat_at TIMESTAMP(3) NOT NULL)
                        """);
                var registry = session.getMapper(WorkerRegistryMapper.class);
                var heartbeat = new WorkerHeartbeat(registry,
                        new WorkerIdentity("worker-1", "10.0.0.1", 8081, -1, "east", "a"),
                        new DefaultListableBeanFactory().getBeanProvider(BuildProperties.class));
                heartbeat.onReady();
                try (var row = sql.executeQuery("SELECT heartbeat_at FROM sync_worker_registry")) {
                    assertTrue(row.next());
                    assertNotNull(row.getTimestamp(1));
                }
                sql.execute("""
                        ALTER TABLE sync_worker_registry ADD region_code VARCHAR(64), ADD idc_code VARCHAR(64),
                          ADD location_reported_at TIMESTAMP(3) NULL
                        """);
                heartbeat.beat();
                assertLocation(sql, "worker-1", "east", "a", true);
                sql.execute("""
                        ALTER TABLE sync_worker_registry ADD runtime_owner VARCHAR(180), ADD max_tasks INT,
                        ADD max_prechecks INT, ADD dispatch_reported_at DATETIME(3)
                        """);
                heartbeat.beat();
                try (var row = sql.executeQuery(
                        "SELECT runtime_owner,max_tasks,max_prechecks,dispatch_reported_at=heartbeat_at FROM sync_worker_registry")) {
                    assertTrue(row.next());
                    assertTrue(row.getString(1).startsWith("worker-1-"));
                    assertEquals(2, row.getInt(2));
                    assertEquals(1, row.getInt(3));
                    assertTrue(row.getBoolean(4));
                }
                Instant started = Instant.now();
                registry.upsertWithLocation("worker-2", "10.0.0.2", 8081, "new", started, "west", "b");
                assertLocation(sql, "worker-2", "west", "b", true);
                registry.upsertWithLocation("worker-2", "10.0.0.2", 8081, "new", started, "north", "c");
                assertLocation(sql, "worker-2", "north", "c", true);
                registry.upsertWithLocation("worker-2", "10.0.0.2", 8081, "new", started, "", "");
                assertLocation(sql, "worker-2", null, null, true);

                // Separate the old writer's heartbeat from the last location sample without sleeping.
                sql.execute("""
                        UPDATE sync_worker_registry SET heartbeat_at=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL 1 SECOND),
                          location_reported_at=heartbeat_at WHERE instance_name='worker-1'
                        """);
                registry.upsert("worker-1", "10.0.0.1", 8081, "old", started);
                assertLocation(sql, "worker-1", "east", "a", false);
            } finally {
                sql.execute("DROP DATABASE " + database);
            }
        }
    }

    private static void assertLocation(Statement sql, String worker, String region, String idc, boolean current)
            throws SQLException {
        try (var query = sql.getConnection().prepareStatement("""
                SELECT region_code,idc_code,location_reported_at=heartbeat_at FROM sync_worker_registry
                WHERE instance_name=?
                """)) {
            query.setString(1, worker);
            try (var row = query.executeQuery()) {
                assertTrue(row.next());
                assertEquals(region, row.getString(1));
                assertEquals(idc, row.getString(2));
                assertEquals(current, row.getBoolean(3));
                assertFalse(row.wasNull());
            }
        }
    }
}
