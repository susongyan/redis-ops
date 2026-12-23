package io.github.susongyan.redisops.platform.application.relation;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.platform.application.sync.SyncService;
import io.github.susongyan.redisops.platform.common.BusinessException;
import io.github.susongyan.redisops.platform.domain.audit.AuditRepository;
import io.github.susongyan.redisops.platform.domain.relation.*;
import io.github.susongyan.redisops.platform.domain.sync.*;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** 灾备切换工单状态机与保险丝分发(灾备切换设计_精简定稿 §4)。 */
class RelationFailoverServiceTest {
    private final ClusterRelationRepository relations = mock(ClusterRelationRepository.class);
    private final RelationFailoverRepository failovers = mock(RelationFailoverRepository.class);
    private final SyncRepository sync = mock(SyncRepository.class);
    private final SyncService syncService = mock(SyncService.class);
    private final AuditRepository audits = mock(AuditRepository.class);
    private final RelationFailoverService service = new RelationFailoverService(relations, failovers, sync,
            syncService, audits, new ObjectMapper());

    // ------------------------------------------------------------------ fixtures

    private ClusterRelation relation(RelationStatus status, ActiveSide side) {
        return new ClusterRelation(3L, "dr", RelationType.DISASTER_RECOVERY, 11, 22, status, 30, null,
                4, Instant.now(), Instant.now(), side, "svc.example");
    }

    /** version=2 的工单;state 由用例指定。 */
    private RelationFailover ticket(FailoverMode mode, FailoverState state) {
        return new RelationFailover(9L, 3L, FailoverSwitchType.SWITCHOVER, mode, false, false, state,
                11, 22, null, false, "{}", "op", null, null, 2, Instant.now(), Instant.now(), null);
    }

    /** relation=3、方向 11→22 的任务,version=2。 */
    private SyncTask task(long id, SyncTaskStatus status, Long rpo) {
        Instant now = Instant.now();
        return new SyncTask(id, "SYNC-" + id, 3L, 11, 22, SyncPurpose.DISASTER_RECOVERY,
                SyncMode.FULL_AND_INCREMENTAL, status, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]",
                50_000, 100L * 1024 * 1024, 50L * 1024 * 1024 * 1024, 4, 100, 100, null, false,
                null, null, "epoch", rpo, null, 2, now, now, null);
    }

    private RelationFailover withId(RelationFailover t, long id) {
        return new RelationFailover(id, t.relationId(), t.switchType(), t.mode(), t.postHoc(), t.forced(),
                t.state(), t.fromClusterId(), t.toClusterId(), t.rpoSecondsAtSwitch(), t.rpoUnknown(),
                t.precheckJson(), t.operator(), t.note(), t.switchedAt(), t.version(), t.createdAt(),
                t.updatedAt(), t.finishedAt());
    }

    // ------------------------------------------------------------------ init

    @Test
    void plannedInitOpensPrecheckingTicketWithoutTouchingTasks() {
        when(relations.lock(3)).thenReturn(Optional.of(relation(RelationStatus.ACTIVE, ActiveSide.PRIMARY)));
        when(failovers.countOpen(3)).thenReturn(0L);
        when(sync.findTasks(3L)).thenReturn(List.of(task(8, SyncTaskStatus.CAUGHT_UP, 2L)));
        when(failovers.save(any())).thenAnswer(i -> withId(i.getArgument(0), 9L));
        when(relations.update(any(ClusterRelation.class), anyLong())).thenReturn(true);

        var saved = service.init(3, FailoverMode.PLANNED, FailoverSwitchType.SWITCHOVER, "drill", "op");

        assertEquals(FailoverState.PRECHECKING, saved.state());
        verify(syncService, never()).requestCancel(anyLong(), anyLong(), anyString(), anyString());
        verify(syncService, never()).requestPause(anyLong(), anyLong(), anyString(), anyString());
        var relCaptor = ArgumentCaptor.forClass(ClusterRelation.class);
        verify(relations).update(relCaptor.capture(), eq(4L));
        assertEquals(RelationStatus.SWITCHING, relCaptor.getValue().status());
        assertEquals(ActiveSide.PRIMARY, relCaptor.getValue().activeSide()); // 出票不翻指针
    }

    @Test
    void initRejectsDirectionMismatchAndOpenTicket() {
        when(relations.lock(3)).thenReturn(Optional.of(relation(RelationStatus.ACTIVE, ActiveSide.STANDBY)));
        var e = assertThrows(BusinessException.class,
                () -> service.init(3, FailoverMode.PLANNED, FailoverSwitchType.SWITCHOVER, null, "op"));
        assertEquals("INVALID_ARGUMENT", e.code());
        assertTrue(e.getMessage().contains("active_side"));

        when(relations.lock(3)).thenReturn(Optional.of(relation(RelationStatus.ACTIVE, ActiveSide.PRIMARY)));
        when(failovers.countOpen(3)).thenReturn(1L);
        assertThrows(BusinessException.class, () -> service.init(3, FailoverMode.PLANNED, null, null, "op"));
        verify(failovers, never()).save(any());
    }

    @Test
    void emergencyInitFusesImmediatelyAndRecordsTransientStragglers() {
        when(relations.lock(3)).thenReturn(Optional.of(relation(RelationStatus.ACTIVE, ActiveSide.PRIMARY)));
        when(failovers.countOpen(3)).thenReturn(0L);
        when(sync.findTasks(3L)).thenReturn(List.of(
                task(8, SyncTaskStatus.CAUGHT_UP, 3L),
                task(15, SyncTaskStatus.PAUSING, null)));
        when(failovers.save(any())).thenAnswer(i -> withId(i.getArgument(0), 9L));
        when(relations.update(any(ClusterRelation.class), anyLong())).thenReturn(true);

        var saved = service.init(3, FailoverMode.EMERGENCY, null, null, "op");

        assertEquals(FailoverState.AWAITING_TRAFFIC, saved.state());
        assertTrue(saved.rpoUnknown()); // 紧急场景最后已知 RPO 不可信
        assertEquals(3L, saved.rpoSecondsAtSwitch()); // 仍留档最后已知值
        assertTrue(saved.note().contains("15")); // 瞬态孤儿记账,confirm 清扫兜底
        verify(syncService).requestCancel(eq(8L), anyLong(), anyString(), anyString());
        verify(syncService, never()).requestCancel(eq(15L), anyLong(), anyString(), anyString());
    }

    // ------------------------------------------------------------------ pause-forward

    @Test
    void pauseForwardPausesRunnersCancelsStuckAndCapturesWorstRpo() {
        when(relations.lock(3)).thenReturn(Optional.of(relation(RelationStatus.SWITCHING, ActiveSide.PRIMARY)));
        when(failovers.find(9L)).thenReturn(Optional.of(ticket(FailoverMode.PLANNED, FailoverState.PRECHECKING)));
        when(sync.findTasks(3L)).thenReturn(List.of(
                task(8, SyncTaskStatus.INCR_SYNCING, 5L),
                task(12, SyncTaskStatus.BLOCKED, 0L),
                task(13, SyncTaskStatus.PAUSED, 2L)));
        when(failovers.update(any(RelationFailover.class), anyLong())).thenReturn(true);

        service.pauseForward(9, 2, false, "op");

        verify(syncService).requestPause(eq(8L), anyLong(), anyString(), anyString());
        verify(syncService).requestCancel(eq(12L), anyLong(), anyString(), anyString()); // 卡死任务没有暂停意义
        verify(syncService, never()).requestPause(eq(13L), anyLong(), anyString(), anyString()); // 本就暂停
        var captor = ArgumentCaptor.forClass(RelationFailover.class);
        verify(failovers).update(captor.capture(), eq(2L));
        assertEquals(FailoverState.AWAITING_TRAFFIC, captor.getValue().state());
        assertEquals(5L, captor.getValue().rpoSecondsAtSwitch());
        assertFalse(captor.getValue().rpoUnknown());
    }

    @Test
    void pauseForwardWithCancelCancelsEverythingIncludingPaused() {
        when(relations.lock(3)).thenReturn(Optional.of(relation(RelationStatus.SWITCHING, ActiveSide.PRIMARY)));
        when(failovers.find(9L)).thenReturn(Optional.of(ticket(FailoverMode.PLANNED, FailoverState.PRECHECKING)));
        when(sync.findTasks(3L)).thenReturn(List.of(
                task(8, SyncTaskStatus.CAUGHT_UP, 1L), task(13, SyncTaskStatus.PAUSED, null)));
        when(failovers.update(any(RelationFailover.class), anyLong())).thenReturn(true);

        service.pauseForward(9, 2, true, "op"); // 缓存型:一律取消

        verify(syncService).requestCancel(eq(8L), anyLong(), anyString(), anyString());
        verify(syncService).requestCancel(eq(13L), anyLong(), anyString(), anyString());
        verify(syncService, never()).requestPause(anyLong(), anyLong(), anyString(), anyString());
        var captor = ArgumentCaptor.forClass(RelationFailover.class);
        verify(failovers).update(captor.capture(), eq(2L));
        assertTrue(captor.getValue().rpoUnknown());
        assertEquals(1L, captor.getValue().rpoSecondsAtSwitch());
    }

    @Test
    void pauseForwardRejectsWhileTaskTransient() {
        when(relations.lock(3)).thenReturn(Optional.of(relation(RelationStatus.SWITCHING, ActiveSide.PRIMARY)));
        when(failovers.find(9L)).thenReturn(Optional.of(ticket(FailoverMode.PLANNED, FailoverState.PRECHECKING)));
        when(sync.findTasks(3L)).thenReturn(List.of(task(15, SyncTaskStatus.RESUMING, null)));

        var e = assertThrows(BusinessException.class, () -> service.pauseForward(9, 2, false, "op"));

        assertEquals("RESOURCE_IN_USE", e.code());
        assertTrue(e.getMessage().contains("15"));
        verify(syncService, never()).requestPause(anyLong(), anyLong(), anyString(), anyString());
        verify(failovers, never()).update(any(), anyLong());
    }

    @Test
    void emergencyTicketCannotPauseForwardAgain() {
        when(relations.lock(3)).thenReturn(Optional.of(relation(RelationStatus.SWITCHING, ActiveSide.PRIMARY)));
        when(failovers.find(9L))
                .thenReturn(Optional.of(ticket(FailoverMode.EMERGENCY, FailoverState.AWAITING_TRAFFIC)));

        var e = assertThrows(BusinessException.class, () -> service.pauseForward(9, 2, false, "op"));

        assertEquals("INVALID_ARGUMENT", e.code());
    }

    // ------------------------------------------------------------------ confirm / abort

    @Test
    void confirmCancelsPausedRemainderFlipsPointerAndClosesTicket() {
        when(relations.lock(3)).thenReturn(Optional.of(relation(RelationStatus.SWITCHING, ActiveSide.PRIMARY)));
        when(failovers.find(9L))
                .thenReturn(Optional.of(ticket(FailoverMode.PLANNED, FailoverState.AWAITING_TRAFFIC)));
        when(sync.findTasks(3L)).thenReturn(List.of(task(8, SyncTaskStatus.PAUSED, 2L)));
        when(relations.update(any(ClusterRelation.class), anyLong())).thenReturn(true);
        when(failovers.update(any(RelationFailover.class), anyLong())).thenReturn(true);

        service.confirm(9, 2, "op");

        // 存量型留下的 PAUSED 也必须终止:回切要建反向任务,单向守卫不允许它活着
        verify(syncService).requestCancel(eq(8L), anyLong(), anyString(), anyString());
        var relCaptor = ArgumentCaptor.forClass(ClusterRelation.class);
        verify(relations).update(relCaptor.capture(), anyLong());
        assertEquals(ActiveSide.STANDBY, relCaptor.getValue().activeSide()); // 账本指针翻转
        assertEquals(RelationStatus.ACTIVE, relCaptor.getValue().status());
        var captor = ArgumentCaptor.forClass(RelationFailover.class);
        verify(failovers).update(captor.capture(), eq(2L));
        assertEquals(FailoverState.DONE, captor.getValue().state());
        assertNotNull(captor.getValue().finishedAt());
    }

    @Test
    void confirmRejectsTransientForwardTask() {
        when(relations.lock(3)).thenReturn(Optional.of(relation(RelationStatus.SWITCHING, ActiveSide.PRIMARY)));
        when(failovers.find(9L))
                .thenReturn(Optional.of(ticket(FailoverMode.EMERGENCY, FailoverState.AWAITING_TRAFFIC)));
        when(sync.findTasks(3L)).thenReturn(List.of(task(15, SyncTaskStatus.PAUSING, null)));

        assertThrows(BusinessException.class, () -> service.confirm(9, 2, "op"));
        verify(relations, never()).update(any(ClusterRelation.class), anyLong());
        verify(failovers, never()).update(any(), anyLong());
    }

    @Test
    void abortResumesPausedTasksAndRestoresRelationWithoutFlipping() {
        when(relations.lock(3)).thenReturn(Optional.of(relation(RelationStatus.SWITCHING, ActiveSide.PRIMARY)));
        when(failovers.find(9L))
                .thenReturn(Optional.of(ticket(FailoverMode.PLANNED, FailoverState.AWAITING_TRAFFIC)));
        when(sync.findTasks(3L)).thenReturn(List.of(task(8, SyncTaskStatus.PAUSED, 2L)));
        when(relations.update(any(ClusterRelation.class), anyLong())).thenReturn(true);
        when(failovers.update(any(RelationFailover.class), anyLong())).thenReturn(true);

        service.abort(9, 2, "traffic not switched", "op");

        verify(syncService).requestResume(eq(8L), anyLong(), anyString(), anyString());
        var relCaptor = ArgumentCaptor.forClass(ClusterRelation.class);
        verify(relations).update(relCaptor.capture(), anyLong());
        assertEquals(ActiveSide.PRIMARY, relCaptor.getValue().activeSide()); // 中止不翻指针
        assertEquals(RelationStatus.ACTIVE, relCaptor.getValue().status());
        var captor = ArgumentCaptor.forClass(RelationFailover.class);
        verify(failovers).update(captor.capture(), eq(2L));
        assertEquals(FailoverState.ABORTED, captor.getValue().state());
        assertTrue(captor.getValue().note().contains("traffic not switched"));
    }

    // ------------------------------------------------------------------ register

    @Test
    void registerClosesPostHocTicketWithFlippedPointerAndUnknownRpo() {
        when(relations.lock(3)).thenReturn(Optional.of(relation(RelationStatus.ACTIVE, ActiveSide.PRIMARY)));
        when(failovers.countOpen(3)).thenReturn(0L);
        when(failovers.save(any())).thenAnswer(i -> withId(i.getArgument(0), 9L));
        when(relations.update(any(ClusterRelation.class), anyLong())).thenReturn(true);
        Instant when = Instant.now();

        var saved = service.register(3, FailoverSwitchType.SWITCHOVER, when, "switched while platform down", "op");

        assertEquals(FailoverState.DONE, saved.state());
        assertTrue(saved.postHoc());
        assertTrue(saved.rpoUnknown());
        assertEquals(when, saved.switchedAt());
        var relCaptor = ArgumentCaptor.forClass(ClusterRelation.class);
        verify(relations).update(relCaptor.capture(), anyLong());
        assertEquals(ActiveSide.STANDBY, relCaptor.getValue().activeSide());
        assertEquals(RelationStatus.ACTIVE, relCaptor.getValue().status());
    }

    @Test
    void registerRequiresSwitchedAt() {
        var e = assertThrows(BusinessException.class,
                () -> service.register(3, FailoverSwitchType.SWITCHOVER, null, null, "op"));
        assertEquals("INVALID_ARGUMENT", e.code());
    }
}
