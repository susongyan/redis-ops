package io.github.susongyan.redisops.platform.application.sync;

import io.github.susongyan.redisops.platform.application.alert.AlertService;
import io.github.susongyan.redisops.platform.domain.alert.AlertEvent;
import io.github.susongyan.redisops.platform.domain.alert.AlertSeverity;
import io.github.susongyan.redisops.platform.domain.alert.AlertStatus;
import io.github.susongyan.redisops.platform.domain.job.AsyncJobSummary;
import io.github.susongyan.redisops.platform.domain.job.JobRepository;
import io.github.susongyan.redisops.platform.domain.sync.SyncIntermediateTask;
import io.github.susongyan.redisops.platform.domain.sync.SyncRepository;
import io.github.susongyan.redisops.platform.domain.sync.SyncRuntime;
import io.github.susongyan.redisops.platform.domain.sync.SyncTaskStatus;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SyncStuckTaskWatchdogServiceTest {

    @Test
    void skipsTasksBelowPerStatusThresholdsWithoutExtraLookups() {
        Fixture fixture = new Fixture();
        Instant entered = Instant.now().minusSeconds(120);
        when(fixture.sync.findIntermediateTasksWithEntryTime()).thenReturn(List.of(
                new SyncIntermediateTask(1L, "SYNC-1", SyncTaskStatus.STARTING, "START", "worker-1", "PRESERVE",
                        entered, 299),
                new SyncIntermediateTask(2L, "SYNC-2", SyncTaskStatus.RESUMING, "RESUME", null, "PRESERVE",
                        entered, 299),
                new SyncIntermediateTask(3L, "SYNC-3", SyncTaskStatus.PAUSING, "PAUSE", null, "PRESERVE",
                        entered, 179),
                new SyncIntermediateTask(4L, "SYNC-4", SyncTaskStatus.STOPPING, "FINISH", null, "PRESERVE",
                        entered, 179)));

        var result = fixture.service.scanStuckTasks();

        assertEquals(new SyncStuckTaskWatchdogService.ScanResult(0, 0, 0), result);
        verifyNoInteractions(fixture.jobs, fixture.alerts);
        verify(fixture.sync, never()).findRuntime(anyLong());
        verify(fixture.sync, never()).appendStuckEventIfStillInStatus(anyLong(), any(), any(), anyLong(),
                anyString(), anyString());
    }

    @Test
    void recordsEventAndTriggersAlertWithJobAndRuntimeEvidence() {
        Fixture fixture = new Fixture();
        Instant entered = Instant.parse("2026-12-14T00:00:00Z");
        Instant nextRun = Instant.parse("2026-12-14T00:06:00Z");
        Instant leaseUntil = Instant.parse("2026-12-14T00:05:30Z");
        when(fixture.sync.findIntermediateTasksWithEntryTime()).thenReturn(List.of(
                new SyncIntermediateTask(12L, "SYNC-12", SyncTaskStatus.STARTING, "START", "worker-a", "FLUSH",
                        entered, 360)));
        when(fixture.jobs.findLatestByBizId(12L, "SYNC_")).thenReturn(Optional.of(new AsyncJobSummary(
                88L, "SYNC_START", "PENDING", 0, 3, null, nextRun, "sync worker concurrency limit reached")));
        when(fixture.sync.findRuntime(12L)).thenReturn(Optional.of(new SyncRuntime(
                12L, "rt-1", "worker-a-uuid", leaseUntil, 2L, "STARTING", entered, 0L, null, null, 0, null,
                "target flush slow", entered, entered)));
        when(fixture.sync.existsStuckEventSince(12L, entered, 1800)).thenReturn(false);
        when(fixture.sync.appendStuckEventIfStillInStatus(eq(12L), eq(SyncTaskStatus.STARTING), eq(entered),
                eq(1800L), eq("sync-watchdog"), anyString()))
                .thenReturn(SyncRepository.StuckEventAppendResult.APPENDED);
        when(fixture.alerts.triggerIfUnresolved(eq("SYNC_TASK_STUCK"), eq("SYNC_TASK"), eq("12"), eq(360.0),
                anyString())).thenReturn(Optional.of(fixture.openEvent(12L)));

        var result = fixture.service.scanStuckTasks();

        assertEquals(new SyncStuckTaskWatchdogService.ScanResult(1, 1, 1), result);
        ArgumentCaptor<String> eventMsg = ArgumentCaptor.forClass(String.class);
        verify(fixture.sync).appendStuckEventIfStillInStatus(eq(12L), eq(SyncTaskStatus.STARTING), eq(entered),
                eq(1800L), eq("sync-watchdog"), eventMsg.capture());
        assertTrue(eventMsg.getValue().startsWith("SYNC_TASK_STUCK "));
        assertTrue(eventMsg.getValue().contains("task=SYNC-12"));
        assertTrue(eventMsg.getValue().contains("resetMode=FLUSH(target flush may still be running)"));
        assertTrue(eventMsg.getValue().contains("job=SYNC_START#88 status=PENDING attempts=0/3"));
        assertTrue(eventMsg.getValue().contains("sync worker concurrency limit reached"));
        assertTrue(eventMsg.getValue().contains("runtime phase=STARTING leaseOwner=worker-a-uuid"));
        assertTrue(eventMsg.getValue().length() <= SyncStuckTaskWatchdogService.MAX_EVENT_MESSAGE_LENGTH);
    }

    @Test
    void suppressesDuplicateTimelineEventInsideCooldownWhileStillCheckingAlerts() {
        Fixture fixture = new Fixture();
        Instant entered = Instant.now().minusSeconds(600);
        when(fixture.sync.findIntermediateTasksWithEntryTime()).thenReturn(List.of(
                new SyncIntermediateTask(21L, "SYNC-21", SyncTaskStatus.PAUSING, "PAUSE", null, "PRESERVE",
                        entered, 200)));
        when(fixture.jobs.findLatestByBizId(21L, "SYNC_")).thenReturn(Optional.empty());
        when(fixture.sync.findRuntime(21L)).thenReturn(Optional.empty());
        when(fixture.sync.existsStuckEventSince(21L, entered, 1800)).thenReturn(true);
        when(fixture.alerts.triggerIfUnresolved(eq("SYNC_TASK_STUCK"), eq("SYNC_TASK"), eq("21"), eq(200.0),
                anyString())).thenReturn(Optional.of(fixture.openEvent(21L)));

        var result = fixture.service.scanStuckTasks();

        assertEquals(new SyncStuckTaskWatchdogService.ScanResult(1, 0, 1), result);
        verify(fixture.sync, never()).appendStuckEventIfStillInStatus(anyLong(), any(), any(), anyLong(),
                anyString(), anyString());
        verify(fixture.alerts).triggerIfUnresolved(eq("SYNC_TASK_STUCK"), eq("SYNC_TASK"), eq("21"), eq(200.0),
                contains("job=none; runtime=none"));
    }

    @Test
    void skipsAlertWhenStatusChangedBeforeLockVerification() {
        Fixture fixture = new Fixture();
        Instant entered = Instant.now().minusSeconds(400);
        when(fixture.sync.findIntermediateTasksWithEntryTime()).thenReturn(List.of(
                new SyncIntermediateTask(31L, "SYNC-31", SyncTaskStatus.RESUMING, "RESUME", null, "PRESERVE",
                        entered, 400)));
        when(fixture.jobs.findLatestByBizId(31L, "SYNC_")).thenReturn(Optional.empty());
        when(fixture.sync.findRuntime(31L)).thenReturn(Optional.empty());
        when(fixture.sync.existsStuckEventSince(31L, entered, 1800)).thenReturn(false);
        when(fixture.sync.appendStuckEventIfStillInStatus(eq(31L), eq(SyncTaskStatus.RESUMING), eq(entered),
                eq(1800L), eq("sync-watchdog"), anyString()))
                .thenReturn(SyncRepository.StuckEventAppendResult.STATUS_CHANGED);

        var result = fixture.service.scanStuckTasks();

        assertEquals(new SyncStuckTaskWatchdogService.ScanResult(0, 0, 0), result);
        verifyNoInteractions(fixture.alerts);
    }

    @Test
    void continuesToAlertWhenPeerWonTimelineAppendRaceAndIsolatesPerTaskErrors() {
        Fixture fixture = new Fixture();
        Instant entered = Instant.now().minusSeconds(400);
        when(fixture.sync.findIntermediateTasksWithEntryTime()).thenReturn(List.of(
                new SyncIntermediateTask(41L, "SYNC-41", SyncTaskStatus.STOPPING, "FINISH", null, "PRESERVE",
                        entered, 250),
                new SyncIntermediateTask(42L, "SYNC-42", SyncTaskStatus.STOPPING, "FINISH", null, "PRESERVE",
                        entered, 260)));
        when(fixture.jobs.findLatestByBizId(41L, "SYNC_")).thenThrow(new RuntimeException("transient db error"));
        when(fixture.jobs.findLatestByBizId(42L, "SYNC_")).thenReturn(Optional.empty());
        when(fixture.sync.findRuntime(42L)).thenReturn(Optional.empty());
        when(fixture.sync.existsStuckEventSince(42L, entered, 1800)).thenReturn(false);
        when(fixture.sync.appendStuckEventIfStillInStatus(eq(42L), eq(SyncTaskStatus.STOPPING), eq(entered),
                eq(1800L), eq("sync-watchdog"), anyString()))
                .thenReturn(SyncRepository.StuckEventAppendResult.COOLDOWN_ACTIVE);
        when(fixture.alerts.triggerIfUnresolved(eq("SYNC_TASK_STUCK"), eq("SYNC_TASK"), eq("42"), eq(260.0),
                anyString())).thenReturn(Optional.empty());

        var result = fixture.service.scanStuckTasks();

        assertEquals(new SyncStuckTaskWatchdogService.ScanResult(1, 0, 0), result);
        verify(fixture.alerts).triggerIfUnresolved(eq("SYNC_TASK_STUCK"), eq("SYNC_TASK"), eq("42"), eq(260.0),
                anyString());
    }

    @Test
    void checkingUsesItsOwnThreshold() {
        Fixture f = new Fixture();
        when(f.sync.findIntermediateTasksWithEntryTime()).thenReturn(List.of(
                new SyncIntermediateTask(10L, "SYNC-10", SyncTaskStatus.CHECKING, "PRECHECK", null, "PRESERVE",
                        Instant.EPOCH, 300)));
        assertEquals(1, f.service.scanStuckTasks().detected());
        verify(f.alerts).triggerIfUnresolved(eq("SYNC_TASK_STUCK"), eq("SYNC_TASK"), eq("10"), eq(300.0),
                contains("status=CHECKING"));
    }

    @Test
    void oneDiagnosticPerTaskContainsBothAffectedChannels() {
        Fixture f = new Fixture();
        when(f.sync.findRunningProgress(300)).thenReturn(List.of(
                SyncProgressWatchdogTest.sample("a", 0, 10, 10, 0, 1),
                SyncProgressWatchdogTest.sample("b", 0, 10, 10, 0, 1)));
        assertEquals(0, f.service.scanStuckTasks().detected());
        when(f.sync.findRunningProgress(300)).thenReturn(List.of(
                SyncProgressWatchdogTest.sample("a", 300, 10, 10, 0, 1),
                SyncProgressWatchdogTest.sample("b", 300, 50, 10, 40, 2)));
        assertEquals(1, f.service.scanStuckTasks().detected());
        verify(f.sync).appendStuckEventIfStillInStatus(eq(1L), eq(SyncTaskStatus.INCR_SYNCING), eq(Instant.EPOCH),
                eq(1800L), eq("sync-watchdog"), contains("affectedChannels=2"));
        verify(f.alerts).triggerIfUnresolved(eq("SYNC_TASK_STUCK"), eq("SYNC_TASK"), eq("1"), eq(300.0),
                contains("channel=b reason=APPLY_STALLED"));
        verifyNoInteractions(f.jobs);
    }

    private static final class Fixture {
        private final SyncRepository sync = mock(SyncRepository.class);
        private final JobRepository jobs = mock(JobRepository.class);
        private final AlertService alerts = mock(AlertService.class);
        private final SyncStuckTaskWatchdogService service = new SyncStuckTaskWatchdogService(
                sync, jobs, alerts, 300, 300, 300, 300, 180, 180, 1800);

        private AlertEvent openEvent(long taskId) {
            return new AlertEvent(100L, 5L, "SYNC_TASK", Long.toString(taskId), AlertStatus.OPEN, AlertSeverity.P2,
                    "stuck", "{}", Instant.now(), Instant.now(), null, null, null, null, 0);
        }
    }
}
