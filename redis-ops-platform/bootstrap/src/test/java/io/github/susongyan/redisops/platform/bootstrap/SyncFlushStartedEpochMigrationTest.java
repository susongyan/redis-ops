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

class SyncFlushStartedEpochMigrationTest {
    private static final String MIGRATION = "db/migration/V52__sync_flush_started_epoch.sql";

    @Test
    void migrationMarksOnlyExistingRuntimeRowsForPendingFullResets() throws Exception {
        var resources = new PathMatchingResourcePatternResolver().getResources("classpath*:db/migration/V52__*.sql");
        assertEquals(1, resources.length);
        String sql = new ClassPathResource(MIGRATION).getContentAsString(StandardCharsets.UTF_8);
        assertTrue(sql.contains("ALTER TABLE sync_runtime"));
        assertTrue(sql.contains("ADD COLUMN flush_started_epoch VARCHAR(36) NULL"));
        assertTrue(sql.contains("UPDATE sync_runtime r JOIN sync_task t ON t.id=r.task_id"));
        assertTrue(sql.contains("SET r.flush_started_epoch=t.full_sync_epoch"));
        assertTrue(sql.contains("WHERE t.reset_mode='FLUSH' AND t.full_sync_epoch IS NOT NULL"));
        assertTrue(sql.contains("(t.status='STARTING' OR (t.status='RESUMING' AND t.desired_action='RESTART_FULL'))"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "SYNC_POLICY_TEST_MYSQL", matches = "jdbc:mysql://127\\.0\\.0\\.1:[0-9]+/")
    void legacyFlushBackfillSurvivesPlatformRuntimeUpdates() throws Exception {
        var dataSource = new UnpooledDataSource("com.mysql.cj.jdbc.Driver", System.getenv("SYNC_POLICY_TEST_MYSQL"),
                "root", "");
        var configuration = new Configuration(new Environment("fixture", new JdbcTransactionFactory(), dataSource));
        configuration.addMapper(SyncMapper.class);
        String database = "sync_flush_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var session = new SqlSessionFactoryBuilder().build(configuration).openSession(true);
                var statement = session.getConnection().createStatement()) {
            statement.execute("CREATE DATABASE " + database);
            try {
                statement.execute("USE " + database);
                statement.execute(
                        "CREATE TABLE sync_task (id BIGINT PRIMARY KEY, status VARCHAR(32), tool_type VARCHAR(32))");
                statement.execute("CREATE TABLE switchover (operator_id VARCHAR(32))");
                for (String script : List.of("V7__native_sync_engine.sql", "V9__sync_runtime_fence_observability.sql",
                        "V10__sync_command_policy.sql", "V38__sync_task_reset_mode.sql"))
                    ScriptUtils.executeSqlScript(session.getConnection(),
                            new ClassPathResource("db/migration/" + script));
                statement.execute("""
                        INSERT INTO sync_task(id,status,desired_action,reset_mode,full_sync_epoch,
                          include_patterns_json,exclude_patterns_json,command_policy_json) VALUES
                        (1,'STARTING','START','FLUSH','first','[]','[]','{}'),
                        (2,'STARTING','RATE_LIMIT','FLUSH','legacy','[]','[]','{}'),
                        (3,'RESUMING','RESTART_FULL','FLUSH','restart','[]','[]','{}'),
                        (4,'RESUMING','RESUME','FLUSH','resume','[]','[]','{}'),
                        (5,'FULL_SYNCING','START','FLUSH','running','[]','[]','{}'),
                        (6,'STARTING','START','PRESERVE','preserve','[]','[]','{}'),
                        (7,'STARTING','START','FLUSH',NULL,'[]','[]','{}'),
                        (8,'STARTING','START','FLUSH','queued','[]','[]','{}')
                        """);
                statement.execute("""
                        INSERT INTO sync_runtime(task_id,runtime_id,phase,updated_at)
                        SELECT id,UUID(),'IDLE','2020-01-01' FROM sync_task WHERE id<>8
                        """);
                ScriptUtils.executeSqlScript(session.getConnection(), new ClassPathResource(MIGRATION));
                try (var rows = statement.executeQuery("""
                        SELECT COUNT(*),GROUP_CONCAT(CONCAT(task_id,':',flush_started_epoch) ORDER BY task_id),
                          MAX(updated_at)=CAST('2020-01-01' AS DATETIME(3)) FROM sync_runtime
                        """)) {
                    assertTrue(rows.next());
                    assertEquals(7, rows.getInt(1));
                    assertEquals("1:first,2:legacy,3:restart", rows.getString(2));
                    assertTrue(rows.getBoolean(3));
                }

                var mapper = session.getMapper(SyncMapper.class);
                mapper.ensureRuntime(1, "other");
                assertEquals(1, mapper.claimRuntime(1, "runtime-1", "worker-a", 60));
                assertEquals(1, mapper.renewRuntime(1, "worker-a", 60, "STARTING", 0));
                assertEquals(1, mapper.updateRuntimeObservation(1, "worker-a", "STARTING", 1L, null, "CLAIMED", null));
                assertEquals(1, mapper.releaseRuntime(1, "worker-a", "STOPPED", null));
                assertEquals(1, mapper.claimRuntime(1, "runtime-2", "worker-b", 60));
                try (var row = statement.executeQuery("SELECT flush_started_epoch FROM sync_runtime WHERE task_id=1")) {
                    assertTrue(row.next());
                    assertEquals("first", row.getString(1));
                }
            } finally {
                statement.execute("DROP DATABASE " + database);
            }
        }
    }
}
