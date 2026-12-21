package io.github.susongyan.redisops.platform.application.alert;

import io.github.susongyan.redisops.platform.domain.alert.*;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class AlertServiceTest {

    @Test
    void hasUnresolvedFollowsTheFirstEnabledRuleOfTheType() {
        Fixture fixture = new Fixture();
        when(fixture.alerts.rules()).thenReturn(List.of(
                fixture.rule(1, "OTHER_TYPE", true),
                fixture.rule(2, "LARGE_KEY_FOUND", true)));
        when(fixture.alerts.findEventByKey(2L, "SYNC_TASK", "8"))
                .thenReturn(Optional.of(fixture.event(AlertStatus.OPEN)));
        assertTrue(fixture.service.hasUnresolved("LARGE_KEY_FOUND", "SYNC_TASK", "8"));
        verify(fixture.alerts, never()).findEventByKey(eq(1L), anyString(), anyString());
    }

    @Test
    void resolvedOrMissingEventsDoNotSuppressAndDisabledRulesAreSkipped() {
        Fixture fixture = new Fixture();
        when(fixture.alerts.rules()).thenReturn(List.of(
                fixture.rule(1, "LARGE_KEY_FOUND", false),
                fixture.rule(2, "LARGE_KEY_FOUND", true)));
        when(fixture.alerts.findEventByKey(2L, "SYNC_TASK", "8"))
                .thenReturn(Optional.of(fixture.event(AlertStatus.RESOLVED)))
                .thenReturn(Optional.empty());
        assertFalse(fixture.service.hasUnresolved("LARGE_KEY_FOUND", "SYNC_TASK", "8"));
        assertFalse(fixture.service.hasUnresolved("LARGE_KEY_FOUND", "SYNC_TASK", "8"));
    }

    @Test
    void acknowledgedStillCountsAsUnresolvedAndUnknownTypeIsFalse() {
        Fixture fixture = new Fixture();
        when(fixture.alerts.rules()).thenReturn(List.of(fixture.rule(2, "LARGE_KEY_FOUND", true)));
        when(fixture.alerts.findEventByKey(2L, "SYNC_TASK", "8"))
                .thenReturn(Optional.of(fixture.event(AlertStatus.ACKNOWLEDGED)));
        assertTrue(fixture.service.hasUnresolved("LARGE_KEY_FOUND", "SYNC_TASK", "8"));
        assertFalse(fixture.service.hasUnresolved("NO_SUCH_TYPE", "SYNC_TASK", "8"));
    }

    @Test
    void triggerIfUnresolvedEnqueuesOnlyWhenAtomicOpenWins() {
        Fixture fixture = new Fixture();
        when(fixture.alerts.rules()).thenReturn(List.of(fixture.rule(2, "SYNC_TASK_STUCK", true, 300.0, 11L)));
        AlertEvent opened = fixture.event(AlertStatus.OPEN);
        when(fixture.alerts.openIfUnresolved(eq(2L), eq("SYNC_TASK"), eq("8"), eq(AlertSeverity.P2), eq("rule-2"),
                anyString()))
                .thenReturn(Optional.of(opened))
                .thenReturn(Optional.empty());

        assertTrue(fixture.service.triggerIfUnresolved("SYNC_TASK_STUCK", "SYNC_TASK", "8", 350.0,
                "stuck\nline2").isPresent());
        assertTrue(fixture.service.triggerIfUnresolved("SYNC_TASK_STUCK", "SYNC_TASK", "8", 410.0,
                "still stuck").isEmpty());

        verify(fixture.deliveries, times(1)).enqueue(11L, 99L);
        verify(fixture.alerts).openIfUnresolved(eq(2L), eq("SYNC_TASK"), eq("8"), eq(AlertSeverity.P2), eq("rule-2"),
                eq("{\"value\":350.0,\"evidence\":\"stuck\\nline2\"}"));
    }

    @Test
    void triggerIfUnresolvedMatchesRuleThresholdsAndRespectsSilence() {
        Fixture fixture = new Fixture();
        when(fixture.alerts.rules()).thenReturn(List.of(
                fixture.rule(1, "SYNC_TASK_STUCK", true, 600.0, 10L),
                fixture.rule(2, "SYNC_TASK_STUCK", true, 300.0, 11L)));
        AlertEvent silenced = new AlertEvent(99L, 2L, "SYNC_TASK", "8", AlertStatus.OPEN, AlertSeverity.P2, "rule-2",
                "{}", Instant.now(), Instant.now(), null, null, null, Instant.now().plusSeconds(600), 0);
        when(fixture.alerts.openIfUnresolved(eq(2L), eq("SYNC_TASK"), eq("8"), eq(AlertSeverity.P2), eq("rule-2"),
                anyString())).thenReturn(Optional.of(silenced));

        assertTrue(fixture.service.triggerIfUnresolved("SYNC_TASK_STUCK", "SYNC_TASK", "8", 400.0,
                "evidence").isPresent());

        verify(fixture.alerts, never()).openIfUnresolved(eq(1L), anyString(), anyString(), any(), anyString(),
                anyString());
        verify(fixture.deliveries, never()).enqueue(anyLong(), anyLong());
    }

    private static final class Fixture {
        private final AlertRepository alerts = mock(AlertRepository.class);
        private final NotificationDeliveryRepository deliveries = mock(NotificationDeliveryRepository.class);
        private final AlertService service = new AlertService(alerts, deliveries);

        private AlertRule rule(long id, String type, boolean enabled) {
            return rule(id, type, enabled, null, null);
        }

        private AlertRule rule(long id, String type, boolean enabled, Double threshold, Long channelId) {
            return new AlertRule(id, "rule-" + id, type, AlertSeverity.P2, enabled, threshold, 0, channelId, 0,
                    Instant.now(), Instant.now());
        }

        private AlertEvent event(AlertStatus status) {
            return new AlertEvent(99L, 2L, "SYNC_TASK", "8", status, AlertSeverity.P2, "rule-2", "{}",
                    Instant.now(), Instant.now(), null, null, null, null, 0);
        }
    }
}
