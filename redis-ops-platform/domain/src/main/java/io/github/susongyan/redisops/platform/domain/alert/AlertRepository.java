package io.github.susongyan.redisops.platform.domain.alert;
import io.github.susongyan.redisops.platform.common.PageResult;
import java.time.Instant;
import java.util.*;
public interface AlertRepository {
    AlertRule saveRule(AlertRule rule);
    Optional<AlertRule> findRule(long id);
    List<AlertRule> rules();
    boolean updateRule(AlertRule rule, long version);
    AlertEvent upsertOpen(long ruleId, String resourceType, String resourceId, AlertSeverity severity, String title,
            String evidenceJson);
    /**
     * Atomically inserts an OPEN event or transitions an existing RESOLVED event back to OPEN via
     * {@code uk_alert_event_dedup}. Returns the event only when this call won the transition;
     * returns empty when an OPEN or ACKNOWLEDGED event already exists (or a concurrent instance won).
     */
    Optional<AlertEvent> openIfUnresolved(long ruleId, String resourceType, String resourceId, AlertSeverity severity,
            String title, String evidenceJson);
    Optional<AlertEvent> findEventByKey(long ruleId, String resourceType, String resourceId);
    Optional<AlertEvent> findEvent(long id);
    PageResult<AlertEvent> events(AlertStatus status, int page, int size);
    boolean acknowledge(long id, String operator, long version);
    boolean resolve(long id, long version);
    boolean silence(long id, Instant until, long version);
}
