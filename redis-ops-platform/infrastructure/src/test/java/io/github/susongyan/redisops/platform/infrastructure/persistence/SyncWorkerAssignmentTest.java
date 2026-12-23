package io.github.susongyan.redisops.platform.infrastructure.persistence;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SyncWorkerAssignmentTest {
    @Test
    void locksTheTargetBeforeLookingForOtherTasksUsingThatDatabase() {
        var mapper = mock(SyncMapper.class);
        when(mapper.lockTargetCluster(22L)).thenReturn(22L);
        when(mapper.findFlushConflict(8, 22, 4, true)).thenReturn(9L);
        var repository = new MyBatisSyncRepository(mapper, mock(ActorSnapshots.class));
        assertEquals(9L, repository.lockTargetAndFindFlushConflict(8, 22, 4, true).orElseThrow());
        var order = inOrder(mapper);
        order.verify(mapper).lockTargetCluster(22);
        order.verify(mapper).findFlushConflict(8, 22, 4, true);
    }

    @Test
    void targetAdmissionUsesCurrentReadsEvenIfAnEarlierReadCreatedASnapshot() {
        var configuration = new org.apache.ibatis.session.Configuration();
        configuration.addMapper(SyncMapper.class);
        String prefix = SyncMapper.class.getName() + ".";
        assertTrue(configuration.getMappedStatement(prefix + "lockTargetCluster")
                .getBoundSql(Map.of("targetClusterId", 22))
                .getSql().endsWith("FOR UPDATE"));
        var query = configuration.getMappedStatement(prefix + "findFlushConflict")
                .getBoundSql(Map.of("taskId", 8, "targetClusterId", 22, "targetDb", 4, "flush", true));
        for (String fragment : List.of("t.target_cluster_id=? AND t.target_db=? AND t.id<>?", "'PAUSED'",
                "'BLOCKED'", "t.desired_action='RESTART_FULL'", "r.lease_until>=CURRENT_TIMESTAMP(3)"))
            assertTrue(query.getSql().contains(fragment), fragment);
        assertTrue(query.getSql().stripTrailing().endsWith("LIMIT 1 LOCK IN SHARE MODE"), query.getSql());
    }

    @Test
    void workerQueriesReadLocationOnlyFromTheLatestHeartbeat() {
        var configuration = new org.apache.ibatis.session.Configuration();
        configuration.addMapper(SyncMapper.class);
        for (String method : List.of("findWorker", "findWorkers")) {
            String sql = configuration.getMappedStatement(SyncMapper.class.getName() + "." + method)
                    .getBoundSql(Map.of("instanceName", "worker-a", "staleSeconds", 60L)).getSql()
                    .replaceAll("\\s+", " ").trim();
            assertTrue(sql.contains("heartbeat_at>=DATE_SUB(CURRENT_TIMESTAMP(3),INTERVAL ? SECOND) online, "
                    + "CASE WHEN location_reported_at=heartbeat_at THEN region_code END region_code, "
                    + "CASE WHEN location_reported_at=heartbeat_at THEN idc_code END idc_code"), sql);
            assertTrue(sql.endsWith(method.equals("findWorker") ? "WHERE instance_name=?" : "ORDER BY instance_name"),
                    sql);
            if (method.equals("findWorkers")) {
                assertTrue(sql.contains("w.dispatch_reported_at=w.heartbeat_at"));
                assertTrue(sql.contains("COALESCE(active.running,0) END running_tasks"));
                assertTrue(sql.contains("active.owner=BINARY w.runtime_owner"));
                assertTrue(sql.contains("THEN w.max_tasks END max_tasks"));
            } else {
                assertFalse(sql.contains("sync_runtime"));
            }
        }
    }

    @Test
    void batchSqlUsesDatabaseClockAndRejectsStaleMachineIdentity() {
        var configuration = new org.apache.ibatis.session.Configuration();
        configuration.addMapper(SyncMapper.class);
        var query = configuration.getMappedStatement(SyncMapper.class.getName() + ".findWorkerAssignments")
                .getBoundSql(Map.of("taskIds", List.of(1L, 2L)));
        for (String fragment : List.of("LEFT JOIN sync_runtime", "worker_ip_runtime_id=r.runtime_id",
                "r.lease_until <= CURRENT_TIMESTAMP(3)", "'EXPIRED'", "'UNASSIGNED'"))
            assertTrue(query.getSql().contains(fragment), fragment);
        assertFalse(query.getSql().contains("sync_worker_registry"));
        assertEquals(2, query.getParameterMappings().size());
    }

    @Test
    void emptyBatchDoesNotIssueInvalidSql() {
        SyncMapper mapper = mock(SyncMapper.class);
        assertTrue(new MyBatisSyncRepository(mapper, org.mockito.Mockito.mock(ActorSnapshots.class))
                .findWorkerAssignments(List.of()).isEmpty());
        verifyNoInteractions(mapper);
    }
}
