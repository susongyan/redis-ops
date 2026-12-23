package io.github.susongyan.redisops.platform.application.sync;

import io.github.susongyan.redisops.platform.domain.sync.SyncProgressSample;
import io.github.susongyan.redisops.platform.domain.sync.SyncTaskStatus;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

/** Observations are disposable. After restart, collect a new window before raising an alert. */
final class SyncProgressWatchdog {
    private record Channel(long taskId, long generation, String epoch, String channel, String history, boolean full) {
    }
    private record Observation(SyncProgressSample sample, String reason, Instant since) {
    }
    record Finding(SyncProgressSample sample, Instant since, long seconds, String evidence) {
    }

    private Map<Channel, Observation> previous = Map.of();

    List<Finding> scan(List<SyncProgressSample> samples, long thresholdSeconds) {
        Map<Channel, Observation> current = new HashMap<>();
        List<Finding> findings = new ArrayList<>();
        Set<Long> restoring = new HashSet<>();
        for (var s : samples)
            if (s.status() == SyncTaskStatus.FULL_SYNCING && !"COMPLETED".equals(s.fullStatus()))
                restoring.add(s.taskId());
        for (var s : samples) {
            if (restoring.contains(s.taskId()) && "COMPLETED".equals(s.fullStatus()))
                continue;
            Channel key = new Channel(s.taskId(), s.generation(), s.epoch(), s.channel(), s.replicationId(),
                    s.status() == SyncTaskStatus.FULL_SYNCING);
            Observation last = previous.get(key);
            String reason = last == null ? null : diagnose(last.sample(), s);
            Instant since = reason == null
                    ? s.observedAt()
                    : reason.equals(last.reason()) ? last.since() : last.sample().observedAt();
            current.put(key, new Observation(s, reason, since));
            long seconds = Duration.between(since, s.observedAt()).getSeconds();
            if (reason != null && seconds >= thresholdSeconds) {
                String detail = "channel=" + Objects.toString(s.channel(), "unknown") + " reason=" + reason
                        + " seconds=" + seconds + " received=" + s.received() + " applied=" + s.applied()
                        + (key.full()
                                ? " stage=" + s.stage() + " parsedBytes=" + s.parsed() + " appliedKeys="
                                        + s.appliedKeys()
                                : " backlogBytes=" + s.backlog() + " gapBytes=" + s.gap())
                        + " taskSpoolBytes=" + s.spoolBytes();
                findings.add(new Finding(s, since, seconds, detail));
            }
        }
        previous = current;
        return findings;
    }

    private static String diagnose(SyncProgressSample old, SyncProgressSample now) {
        if (now.channel() == null)
            return "NO_PROGRESS_REPORT";
        if (now.status() == SyncTaskStatus.FULL_SYNCING) {
            return Objects.equals(old.stage(), now.stage()) && Objects.equals(old.fullStatus(), now.fullStatus())
                    && old.received() == now.received() && old.parsed() == now.parsed()
                    && old.applied() == now.applied() && old.appliedKeys() == now.appliedKeys()
                            ? "FULL_NO_PROGRESS"
                            : null;
        }
        if (now.received() < old.received() || now.applied() < old.applied())
            return null;
        boolean receiving = now.received() > old.received();
        boolean applying = now.applied() > old.applied();
        if (!receiving && !applying && (now.metricId() == null || now.metricId().equals(old.metricId())))
            return "NO_PROGRESS_REPORT";
        if (!applying && (now.received() > now.applied() || now.gap() > 0))
            return "APPLY_STALLED";
        // The watermark can reveal an upstream gap even when the local inbox is empty.
        if (!receiving && now.backlog() > now.gap() && now.backlog() > old.backlog())
            return "RECEIVE_STALLED";
        if (applying && now.backlog() > old.backlog())
            return "BACKLOG_GROWING";
        return null;
    }
}
