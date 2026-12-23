package io.github.susongyan.redisops.platform.bootstrap;

import io.github.susongyan.redisops.platform.infrastructure.persistence.SyncMapper;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import org.apache.ibatis.datasource.unpooled.UnpooledDataSource;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import static org.junit.jupiter.api.Assertions.*;

class SyncWorkerLocationMigrationTest {
    private static final String LOCATION = "db/migration/V51__sync_worker_location.sql";

    @Test
    void migrationAddsNullableColumnsToRegistry() throws Exception {
        var resources = new PathMatchingResourcePatternResolver().getResources("classpath*:db/migration/V51__*.sql");
        assertEquals(1, resources.length);
        String sql = new ClassPathResource(LOCATION).getContentAsString(StandardCharsets.UTF_8);
        assertTrue(sql.contains("ALTER TABLE sync_worker_registry"));
        assertTrue(sql.contains("ADD COLUMN region_code VARCHAR(64) NULL"));
        assertTrue(sql.contains("ADD COLUMN idc_code VARCHAR(64) NULL"));
        assertTrue(sql.contains("ADD COLUMN location_reported_at TIMESTAMP(3) NULL"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "SYNC_POLICY_TEST_MYSQL", matches = "jdbc:mysql://127\\.0\\.0\\.1:[0-9]+/")
    void legacyRowsAndDowngradedHeartbeatsDoNotAdvertiseStaleLocations() throws Exception {
        String url = System.getenv("SYNC_POLICY_TEST_MYSQL");
        var configuration = new Configuration(new Environment("fixture", new JdbcTransactionFactory(),
                new UnpooledDataSource("com.mysql.cj.jdbc.Driver", url, "root", "")));
        configuration.setMapUnderscoreToCamelCase(true);
        configuration.addMapper(SyncMapper.class);
        String database = "sync_location_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var session = new SqlSessionFactoryBuilder().build(configuration).openSession(true);
                var statement = session.getConnection().createStatement()) {
            statement.execute("CREATE DATABASE " + database);
            try {
                statement.execute("USE " + database);
                statement.execute("CREATE TABLE sync_task (id BIGINT PRIMARY KEY, command_policy_json JSON)");
                statement.execute("CREATE TABLE sync_task_event (operator_id VARCHAR(128) NOT NULL)");
                for (String script : List.of("V39__sync_worker_registry_and_task_assignment.sql",
                        "V43__sync_worker_registry_port.sql"))
                    ScriptUtils.executeSqlScript(session.getConnection(),
                            new ClassPathResource("db/migration/" + script));
                statement.execute("INSERT INTO sync_worker_registry(instance_name,worker_port,heartbeat_at) "
                        + "VALUES ('worker-a',8081,CURRENT_TIMESTAMP(3))");
                ScriptUtils.executeSqlScript(session.getConnection(), new ClassPathResource(LOCATION));
                statement.execute(
                        "CREATE TABLE sync_runtime (lease_owner VARCHAR(160), lease_until DATETIME(3), phase VARCHAR(32))");
                statement.execute(
                        "CREATE TABLE async_job (biz_id BIGINT, status VARCHAR(32), job_type VARCHAR(64), lease_until DATETIME(3))");
                ScriptUtils.executeSqlScript(session.getConnection(),
                        new ClassPathResource("db/migration/V53__sync_dispatch.sql"));
                var mapper = session.getMapper(SyncMapper.class);
                var legacy = mapper.findWorker("worker-a", 60);
                assertTrue(legacy.online());
                assertEquals(8081, legacy.workerPort());
                assertNull(legacy.regionCode());
                assertNull(legacy.idcCode());

                statement.execute("UPDATE sync_worker_registry SET region_code='cn-east', idc_code='sh-idc-01', "
                        + "heartbeat_at=CURRENT_TIMESTAMP(3),location_reported_at=CURRENT_TIMESTAMP(3)");
                session.clearCache();
                var located = mapper.findWorker("worker-a", 60);
                assertEquals("cn-east", located.regionCode());
                assertEquals("sh-idc-01", located.idcCode());
                assertEquals(List.of(located), mapper.findWorkers(60));

                statement.execute("UPDATE sync_worker_registry SET runtime_owner='a-process', "
                        + "dispatch_reported_at=heartbeat_at, max_tasks=2, max_prechecks=1");
                statement.execute("""
                        INSERT INTO sync_runtime VALUES
                          ('a-process', NOW(3)+INTERVAL 1 HOUR, 'PAUSED'),
                          ('a-process', NOW(3)+INTERVAL 1 HOUR, 'BLOCKED'),
                          ('a-process', NOW(3)-INTERVAL 1 HOUR, 'INCR_SYNCING'),
                          ('old-process', NOW(3)+INTERVAL 1 HOUR, 'INCR_SYNCING')
                        """);
                session.clearCache();
                var capacity = mapper.findWorkers(60).getFirst();
                assertEquals(1, capacity.runningTasks());
                assertEquals(2, capacity.maxTasks());

                statement.execute(
                        "UPDATE sync_worker_registry SET heartbeat_at=DATE_ADD(heartbeat_at,INTERVAL 1 SECOND)");
                session.clearCache();
                var downgraded = mapper.findWorker("worker-a", 60);
                assertTrue(downgraded.online());
                assertNull(downgraded.regionCode());
                assertNull(downgraded.idcCode());
                assertEquals(List.of(downgraded), mapper.findWorkers(60));
            } finally {
                statement.execute("DROP DATABASE " + database);
            }
        }
    }
}
