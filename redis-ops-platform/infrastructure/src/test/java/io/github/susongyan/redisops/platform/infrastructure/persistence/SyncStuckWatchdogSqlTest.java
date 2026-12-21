package io.github.susongyan.redisops.platform.infrastructure.persistence;

import io.github.susongyan.redisops.platform.domain.alert.AlertEvent;
import io.github.susongyan.redisops.platform.domain.alert.AlertSeverity;
import io.github.susongyan.redisops.platform.domain.alert.AlertStatus;
import io.github.susongyan.redisops.platform.domain.sync.SyncRepository;
import io.github.susongyan.redisops.platform.domain.sync.SyncTaskStatus;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.ibatis.session.Configuration;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class SyncStuckWatchdogSqlTest {

    @Test
    void watchdogAndDedupSqlStatementsBindWithDatabaseClockAndLocks() {
        Configuration config = new Configuration();
        config.addMapper(SyncMapper.class);
        config.addMapper(JobMapper.class);
        config.addMapper(AlertMapper.class);

        String intermediateSql = config.getMappedStatement(SyncMapper.class.getName()
                + ".findIntermediateTasksWithEntryTime").getBoundSql(Map.of()).getSql();
        for (String fragment : List.of("TIMESTAMPDIFF(SECOND", "CURRENT_TIMESTAMP(3)", "e.to_status=t.status",
                "e.from_status<>e.to_status", "'STARTING','RESUMING','PAUSING','STOPPING'"))
            assertTrue(intermediateSql.contains(fragment), fragment);

        var existsBound = config.getMappedStatement(SyncMapper.class.getName() + ".existsStuckEventSince")
                .getBoundSql(Map.of("taskId", 1L, "enteredAt", Instant.now(), "cooldownSeconds", 1800L));
        assertTrue(existsBound.getSql().contains("SYNC_TASK_STUCK %"));
        assertTrue(existsBound.getSql().contains("CURRENT_TIMESTAMP(3)"));
        assertEquals(3, existsBound.getParameterMappings().size());

        String lockSql = config.getMappedStatement(SyncMapper.class.getName() + ".lockTaskStatus")
                .getBoundSql(Map.of("taskId", 1L)).getSql();
        assertTrue(lockSql.contains("FOR UPDATE"));

        var latestJobBound = config.getMappedStatement(JobMapper.class.getName() + ".findLatestByBizId")
                .getBoundSql(Map.of("bizId", 7L, "jobTypePrefix", "SYNC_"));
        assertTrue(latestJobBound.getSql().contains("job_type LIKE CONCAT"));
        assertTrue(latestJobBound.getSql().contains("ORDER BY id DESC LIMIT 1"));
        assertEquals(2, latestJobBound.getParameterMappings().size());

        AlertMapper.EventRow row = new AlertMapper.EventRow();
        row.ruleId = 1L;
        row.resourceType = "SYNC_TASK";
        row.resourceId = "7";
        row.severity = "P2";
        row.title = "stuck";
        row.evidenceJson = "{}";
        String insertIgnoreSql = config.getMappedStatement(AlertMapper.class.getName() + ".insertIgnoreOpen")
                .getBoundSql(row).getSql();
        assertTrue(insertIgnoreSql.contains("INSERT IGNORE INTO alert_event"));
        String reopenSql = config.getMappedStatement(AlertMapper.class.getName() + ".reopenIfResolved")
                .getBoundSql(row).getSql();
        assertTrue(reopenSql.contains("status='RESOLVED'"));
    }

    @Test
    void alertRepositoryOpenIfUnresolvedReturnsEventOnlyWhenInsertOrReopenWins() {
        AlertMapper mapper = mock(AlertMapper.class);
        MyBatisAlertRepository repo = new MyBatisAlertRepository(mapper, mock(ActorSnapshots.class));
        AlertEvent event = new AlertEvent(10L, 1L, "SYNC_TASK", "7", AlertStatus.OPEN, AlertSeverity.P2, "t", "{}",
                Instant.now(), Instant.now(), null, null, null, null, 0);

        // Case 1: insertIgnoreOpen wins -> reopenIfResolved is not called.
        when(mapper.insertIgnoreOpen(any())).thenReturn(1);
        when(mapper.eventByKey(any())).thenReturn(event);
        assertEquals(event, repo.openIfUnresolved(1L, "SYNC_TASK", "7", AlertSeverity.P2, "t", "{}").orElseThrow());
        verify(mapper, never()).reopenIfResolved(any());

        // Case 2: insertIgnoreOpen loses, reopenIfResolved wins.
        reset(mapper);
        when(mapper.insertIgnoreOpen(any())).thenReturn(0);
        when(mapper.reopenIfResolved(any())).thenReturn(1);
        when(mapper.eventByKey(any())).thenReturn(event);
        assertEquals(event, repo.openIfUnresolved(1L, "SYNC_TASK", "7", AlertSeverity.P2, "t", "{}").orElseThrow());

        // Case 3: already OPEN/ACKNOWLEDGED -> both return 0 -> empty.
        reset(mapper);
        when(mapper.insertIgnoreOpen(any())).thenReturn(0);
        when(mapper.reopenIfResolved(any())).thenReturn(0);
        assertTrue(repo.openIfUnresolved(1L, "SYNC_TASK", "7", AlertSeverity.P2, "t", "{}").isEmpty());
        verify(mapper, never()).eventByKey(any());
    }

    @Test
    void syncRepositoryAppendStuckEventChecksLockStatusAndCooldown() {
        SyncMapper mapper = mock(SyncMapper.class);
        ActorSnapshots actors = mock(ActorSnapshots.class);
        MyBatisSyncRepository repo = new MyBatisSyncRepository(mapper, actors);
        Instant entered = Instant.now().minusSeconds(400);

        when(mapper.lockTaskStatus(7L)).thenReturn(SyncTaskStatus.FULL_SYNCING);
        assertEquals(SyncRepository.StuckEventAppendResult.STATUS_CHANGED,
                repo.appendStuckEventIfStillInStatus(7L, SyncTaskStatus.STARTING, entered, 1800, "sync-watchdog",
                        "SYNC_TASK_STUCK msg"));
        verify(mapper, never()).insertEvent(any());

        when(mapper.lockTaskStatus(7L)).thenReturn(SyncTaskStatus.STARTING);
        when(mapper.existsStuckEventSince(7L, entered, 1800)).thenReturn(true);
        assertEquals(SyncRepository.StuckEventAppendResult.COOLDOWN_ACTIVE,
                repo.appendStuckEventIfStillInStatus(7L, SyncTaskStatus.STARTING, entered, 1800, "sync-watchdog",
                        "SYNC_TASK_STUCK msg"));
        verify(mapper, never()).insertEvent(any());

        when(mapper.existsStuckEventSince(7L, entered, 1800)).thenReturn(false);
        assertEquals(SyncRepository.StuckEventAppendResult.APPENDED,
                repo.appendStuckEventIfStillInStatus(7L, SyncTaskStatus.STARTING, entered, 1800, "sync-watchdog",
                        "SYNC_TASK_STUCK msg"));
        verify(mapper).insertEvent(any());
    }
}
