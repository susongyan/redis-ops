package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.*;
import io.github.susongyan.redisops.worker.runtime.SyncRuntimeLeasedException;
import io.github.susongyan.redisops.worker.runtime.WorkerControlJob;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** Worker-owned persistence adapter for the shared synchronization control schema. */
@Repository
public class WorkerMyBatisSyncRepository implements WorkerSyncStatePort, WorkerSyncExecutionPort {
    private static final Logger log = LoggerFactory.getLogger(WorkerMyBatisSyncRepository.class);
    private final WorkerSyncMapper mapper;
    private final String workerIp;

    public WorkerMyBatisSyncRepository(WorkerSyncMapper mapper,
            @org.springframework.beans.factory.annotation.Value("${sync.engine.worker-ip:}") String workerIp) {
        this.mapper = mapper;
        this.workerIp = resolveIp(workerIp);
    }

    public static String resolveIp(String configured) {
        String host = configured == null ? "" : configured.trim();
        if (host.isEmpty()) {
            try {
                var address = java.net.InetAddress.getLocalHost();
                if (usable(address))
                    return address.getHostAddress();
            } catch (java.net.UnknownHostException ignored) {
            }
            String scanned = firstInterfaceAddress();
            if (scanned != null)
                return scanned;
            log.error("worker ip auto-detection failed: hostname resolution is unusable and no usable "
                    + "network-interface address was found; heartbeat registers without worker_ip and machine-load "
                    + "fetches will fail — set sync.engine.worker-ip to a literal address");
            return null;
        }
        // Only literal addresses: never resolve an arbitrary configured hostname through DNS.
        if (!host.matches("(?:[0-9]{1,3}\\.){3}[0-9]{1,3}") && !host.matches("[0-9a-fA-F]*:[0-9a-fA-F:]+"))
            throw new IllegalArgumentException("worker-ip must be a literal IPv4 or IPv6 address");
        try {
            var address = java.net.InetAddress.getByName(host);
            if (!usable(address))
                throw new IllegalArgumentException("worker-ip must be a non-loopback unicast address");
            return address.getHostAddress();
        } catch (java.net.UnknownHostException ignored) {
            throw new IllegalArgumentException("worker-ip must be a valid IPv4 or IPv6 address");
        }
    }

    private static boolean usable(java.net.InetAddress address) {
        return !address.isLoopbackAddress() && !address.isAnyLocalAddress()
                && !address.isMulticastAddress() && !address.isLinkLocalAddress();
    }

    /**
     * getLocalHost() resolves the hostname, which many images map to a loopback entry (Debian's
     * 127.0.1.1) — a pod's real address lives on its first up interface, so scan those. IPv4 only:
     * consumers build plain {@code http://ip:port} URIs, which a bare IPv6 literal would break.
     */
    private static String firstInterfaceAddress() {
        try {
            for (var nics = java.net.NetworkInterface.getNetworkInterfaces(); nics.hasMoreElements();) {
                java.net.NetworkInterface nic = nics.nextElement();
                if (!nic.isUp() || nic.isLoopback() || nic.isPointToPoint())
                    continue;
                for (var addresses = nic.getInetAddresses(); addresses.hasMoreElements();) {
                    java.net.InetAddress address = addresses.nextElement();
                    if (address instanceof java.net.Inet4Address && usable(address))
                        return address.getHostAddress();
                }
            }
        } catch (java.net.SocketException ignored) {
        }
        return null;
    }

    @Override
    public WorkerSyncTask get(long taskId) {
        WorkerSyncTask task = mapper.findTask(taskId);
        if (task == null)
            throw new IllegalArgumentException("sync task not found: " + taskId);
        return task;
    }

    @Override
    public java.util.List<WorkerSyncTask> findTasks(java.util.Collection<Long> taskIds) {
        if (taskIds == null || taskIds.isEmpty())
            return java.util.List.of();
        return mapper.findTasks(taskIds);
    }

    @Override
    public Optional<WorkerSyncRuntime> runtime(long taskId) {
        return Optional.ofNullable(mapper.findRuntime(taskId));
    }

    @Override
    @Transactional
    public void renewRecoveryDispatch(long taskId, String owner, long leaseSeconds) {
        if (mapper.tryLockRecoveryDispatch(taskId, owner) != null)
            mapper.extendRecoveryDispatch(taskId, owner, leaseSeconds);
    }

    @Override
    @Transactional
    public boolean claimRuntime(long taskId, String runtimeId, String owner, long leaseSeconds, WorkerControlJob job) {
        if (mapper.lockRuntimeClaim(taskId, owner, job) == null)
            return false;
        if (job != null)
            mapper.ensureRuntime(taskId, runtimeId);
        if (mapper.claimRuntime(taskId, runtimeId, owner, leaseSeconds, workerIp, job) != 1)
            return false;
        if (job == null && mapper.consumeRecoveryDispatch(taskId, owner) != 1)
            throw new SyncRuntimeLeasedException();
        return true;
    }

    @Override
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean beginTargetFlush(WorkerSyncTask expected, String runtimeId, String owner) {
        String epoch = expected.fullSyncEpoch();
        boolean fresh = expected.status() == SyncContractStatus.STARTING
                ? "START".equals(expected.desiredAction()) || "RATE_LIMIT".equals(expected.desiredAction())
                : expected.status() == SyncContractStatus.RESUMING && "RESTART_FULL".equals(expected.desiredAction());
        if (!fresh || !expected.flushTarget() || epoch == null || epoch.isBlank()
                || runtimeId == null || runtimeId.isBlank() || owner == null || owner.isBlank())
            throw new SyncRuntimeLeasedException();
        var intent = mapper.lockTargetFlushIntent(expected);
        if (intent == null)
            throw new SyncRuntimeLeasedException();
        if (intent.started()) {
            // A former owner must not mistake a lost lease for an ambiguous flush and fail the task.
            if (mapper.failRepeatedFlush(expected.id(), runtimeId, owner, epoch, intent.version(),
                    FLUSH_OUTCOME_UNKNOWN) != 1)
                throw new SyncRuntimeLeasedException();
            mapper.insertEvent(expected.id(), expected.status().name(), SyncContractStatus.FAILED.name(),
                    startupOperator(owner, runtimeId), FLUSH_OUTCOME_UNKNOWN);
            return false;
        }
        if (mapper.markTargetFlush(expected.id(), runtimeId, owner, epoch) != 1)
            throw new SyncRuntimeLeasedException();
        return true;
    }

    @Override
    public boolean renewRuntime(long taskId, String runtimeId, String owner, long leaseSeconds, String phase,
            long spoolBytes) {
        return mapper.renewRuntime(taskId, runtimeId, owner, leaseSeconds, phase, spoolBytes) == 1;
    }

    @Override
    public void releaseRuntime(long taskId, String runtimeId, String owner, String phase, String error) {
        mapper.releaseRuntime(taskId, runtimeId, owner, phase, error);
    }

    @Override
    public void parkRuntime(long taskId, String runtimeId, String owner, String phase, String error) {
        mapper.parkRuntime(taskId, runtimeId, owner, phase, error);
    }

    @Override
    public List<WorkerSyncTask> findExpiredRecoverableTasks(String owner, int limit) {
        if (limit < 1)
            throw new IllegalArgumentException("recovery scan size must be positive");
        return mapper.findExpiredRecoverableTasks(owner, limit);
    }

    @Override
    public boolean canTransitionTo(long taskId, SyncContractStatus status) {
        return WorkerSyncTransitionPolicy.canTransition(get(taskId).status(), status);
    }

    private static String startupOperator(String owner, String runtimeId) {
        // operator_id holds 128 characters, lease_owner up to 180. Retain the unique suffix.
        String operator = "sync:" + owner;
        if (operator.length() <= 128)
            return operator;
        return runtimeId == null ? "sync:" + owner.substring(owner.length() - 123) : "sync:runtime:" + runtimeId;
    }

    @Override
    @Transactional
    public void failPendingStartup(long taskId, long version, String owner, WorkerControlJob job, String error,
            String message) {
        requirePendingDispatch(taskId, version, owner, job);
        engineTransition(taskId, version, SyncContractStatus.FAILED, null, null, error, message,
                startupOperator(owner, null));
    }

    @Override
    @Transactional
    public void blockPendingResume(long taskId, long version, String owner, WorkerControlJob job, String reason,
            String error) {
        requirePendingDispatch(taskId, version, owner, job);
        if (get(taskId).status() != SyncContractStatus.RESUMING || !"SYNC_RESUME".equals(job.type()))
            throw new SyncRuntimeLeasedException();
        engineTransition(taskId, version, SyncContractStatus.BLOCKED, null, reason, error, error,
                startupOperator(owner, null));
    }

    private void requirePendingDispatch(long taskId, long version, String owner, WorkerControlJob job) {
        if (mapper.lockRuntimeClaim(taskId, owner, job) == null
                || mapper.pendingStartupVersion(taskId, version, owner, job) == null)
            throw new SyncRuntimeLeasedException();
    }

    @Override
    @Transactional
    public void startupTransition(long taskId, long version, SyncContractStatus status, String runtimeId,
            String owner, String error, String message) {
        if (runtimeId == null
                || mapper.lockStartupVersion(taskId, version) == null
                || !Boolean.TRUE.equals(mapper.ownsStartup(taskId, runtimeId, owner)))
            throw new SyncRuntimeLeasedException();
        engineTransition(taskId, version, status, null, null, error, message, startupOperator(owner, runtimeId));
    }

    @Override
    @Transactional
    public void engineTransition(long taskId, long version, SyncContractStatus status, Long rpoSeconds,
            String blockedReason, String error, String message, String operator) {
        WorkerSyncTask previous = get(taskId);
        if (!WorkerSyncTransitionPolicy.canTransition(previous.status(), status))
            throw new IllegalStateException("illegal engine transition: " + previous.status() + " -> " + status);
        if (status == SyncContractStatus.CAUGHT_UP && rpoSeconds == null)
            throw new IllegalArgumentException("RPO is required when caught up");
        if (mapper.transitionTask(taskId, version, status.name(), rpoSeconds, blockedReason, error) != 1)
            throw new IllegalStateException("sync task version conflict: " + taskId);
        mapper.insertEvent(taskId, previous.status().name(), status.name(), operator, message);
    }

    @Override
    public void appendEngineEvent(long taskId, String message, String operator) {
        WorkerSyncTask task = get(taskId);
        mapper.insertEvent(taskId, task.status().name(), task.status().name(), operator, message);
    }

    @Override
    public void appendTaskEvent(long taskId, String operator, String message) {
        appendEngineEvent(taskId, message, operator);
    }

    @Override
    public List<Long> findSpoolPurgeTaskIds(java.util.Collection<Long> taskIds, long graceSeconds) {
        return taskIds.isEmpty() ? List.of() : mapper.findSpoolPurgeTaskIds(taskIds, graceSeconds);
    }

    @Override
    public void zeroRuntimeSpoolBytes(long taskId) {
        mapper.zeroRuntimeSpoolBytes(taskId);
    }

    @Override
    public boolean precheckCurrent(WorkerControlJob job) {
        return "SYNC_PRECHECK".equals(job.type()) && mapper.precheckCurrent(job);
    }

    @Override
    @Transactional
    public void finishPrecheck(WorkerControlJob job, WorkerSyncPrecheckReport report, String operator) {
        if (!"SYNC_PRECHECK".equals(job.type()) || mapper.lockPrecheckJob(job) == null)
            return;
        // Limits edits can advance the version during a scan. Read the latest request only after
        // locking the task, which the platform updates before enqueuing a new precheck.
        Long version = mapper.lockCheckingVersion(job.taskId());
        boolean current = version != null && mapper.latestPrecheckJob(job);
        if (current && (report == null || report.taskId() != job.taskId()))
            throw new IllegalStateException("missing or mismatched precheck report for task " + job.taskId());
        // Recheck expiry after any lock wait. Completion rolls back with the report and transition.
        if (mapper.completePrecheck(job) != 1 || !current)
            return;
        boolean passed = report.validAt(Instant.now());
        String status = passed ? SyncContractStatus.READY.name() : SyncContractStatus.FAILED.name();
        if (mapper.transitionTask(job.taskId(), version, status, null, null, passed ? null : "precheck failed") != 1)
            throw new IllegalStateException("sync task version conflict: " + job.taskId());
        mapper.insertPrecheck(WorkerSyncMapper.PrecheckRow.from(report));
        mapper.insertEvent(job.taskId(), SyncContractStatus.CHECKING.name(), status, operator,
                "precheck " + report.status());
    }

    @Override
    public boolean pauseCurrent(WorkerControlJob job, String runtimeId, String owner) {
        return runtimeId != null && "SYNC_PAUSE".equals(job.type()) && mapper.pauseCurrent(job)
                && Boolean.TRUE.equals(mapper.ownsStartup(job.taskId(), runtimeId, owner));
    }

    @Override
    @Transactional
    public void finishPause(WorkerControlJob job, String runtimeId, String owner) {
        if (!"SYNC_PAUSE".equals(job.type()) || mapper.lockPauseJob(job) == null)
            return;
        long taskId = job.taskId();
        Long version = mapper.lockPausingVersion(taskId);
        if (version == null || !mapper.latestPauseJob(job)) {
            mapper.completePause(job);
            return;
        }
        boolean orphaned = runtimeId == null;
        Boolean eligible = orphaned ? mapper.pauseLeaseAbsent(taskId) : mapper.ownsStartup(taskId, runtimeId, owner);
        if (!Boolean.TRUE.equals(eligible))
            throw new SyncRuntimeLeasedException();
        // The job may have expired during either lock wait. No Redis calls inside this transaction.
        if (mapper.completePause(job) != 1)
            return;
        String status = orphaned ? SyncContractStatus.BLOCKED.name() : SyncContractStatus.PAUSED.name();
        String reason = orphaned ? "BLOCKED_PAUSE_UNCONFIRMED" : null;
        String message = orphaned
                ? "Pause ended without a live runtime. Target writes unconfirmed. Inspect the target before manual resume."
                : "target writes paused at a safe boundary";
        if (mapper.transitionTask(taskId, version, status, null, reason, orphaned ? message : null) != 1)
            throw new IllegalStateException("sync task version conflict: " + taskId);
        mapper.insertEvent(taskId, SyncContractStatus.PAUSING.name(), status, startupOperator(owner, runtimeId),
                message);
    }

    @Override
    public boolean isPrecheckExpired(long taskId) {
        return Integer.valueOf(1).equals(mapper.latestPrecheckExpired(taskId));
    }

    @Override
    public void upsertFullProgress(WorkerSyncFullProgress progress) {
        mapper.upsertFullProgress(progress);
    }
    @Override
    public void deleteFullProgress(long taskId, String fullSyncEpoch, String channelId) {
        mapper.deleteFullProgress(taskId, fullSyncEpoch, channelId);
    }
    @Override
    public boolean hasUnfinishedFullProgress(long taskId, String fullSyncEpoch) {
        return fullSyncEpoch != null && mapper.countUnfinishedFullProgress(taskId, fullSyncEpoch) > 0;
    }

    @Override
    @Transactional
    public void registerSourceChannels(List<WorkerSyncChannelCheckpoint> channels, String epoch, long generation) {
        long taskId = channels.getFirst().taskId();
        var expected = new java.util.HashMap<String, WorkerSyncChannelCheckpoint>();
        for (var channel : channels) {
            if (channel.taskId() != taskId || expected.put(channel.channelId(), channel) != null)
                throw new IllegalArgumentException("invalid Cluster source assignment");
            mapper.upsertOwnedChannel(channel, epoch, generation);
        }
        // A duplicate-key update can report zero affected rows even for an idempotent success.
        // Read back the assignment in the same transaction, filtered to this start by the DB clock.
        for (var row : mapper.sourceChannels(taskId)) {
            var channel = expected.remove(row.channelId());
            if (channel == null || !channel.slotRangesJson().equals(row.slotRangesJson())
                    || !channel.sourceNode().equals(row.sourceNode()) || !"FULL_SYNCING".equals(row.status())
                    || row.replicationId() != null || row.receivedOffset() != -1 || row.appliedOffset() != -1)
                throw new IllegalStateException("Cluster source assignment changed before import");
        }
        if (!expected.isEmpty())
            throw new IllegalStateException("incomplete Cluster source assignment before import");
    }

    @Override
    public List<WorkerSyncChannelCheckpoint> sourceChannels(long taskId) {
        return mapper.sourceChannels(taskId);
    }

    @Override
    public void upsertChannel(WorkerSyncChannelCheckpoint checkpoint) {
        mapper.upsertChannel(checkpoint);
    }
    @Override
    public void upsertChannel(WorkerSyncChannelCheckpoint checkpoint, String epoch, long generation) {
        mapper.upsertOwnedChannel(checkpoint, epoch, generation);
    }
    @Override
    public void saveMetric(WorkerSyncMetricSnapshot metric) {
        mapper.insertMetric(metric);
    }
    @Override
    public void updateTaskRpo(long taskId, Long rpoSeconds) {
        mapper.updateTaskRpo(taskId, rpoSeconds);
    }

    @Override
    public void updateRuntimeObservation(WorkerRuntimeObservation observation) {
        if (mapper.updateRuntimeObservation(observation.taskId(), observation.owner(), observation.phase(),
                observation.targetFenceGeneration(), observation.fencePublishedAt(), observation.recoveryAction(),
                observation.error()) != 1)
            throw new IllegalStateException("runtime lease lost: " + observation.taskId());
    }
}
