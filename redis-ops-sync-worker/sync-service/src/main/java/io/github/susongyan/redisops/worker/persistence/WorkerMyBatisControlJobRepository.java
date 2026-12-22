package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.worker.runtime.WorkerControlJob;
import io.github.susongyan.redisops.worker.runtime.WorkerControlJobPort;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.util.Optional;

@Repository
public class WorkerMyBatisControlJobRepository implements WorkerControlJobPort {
    private final WorkerControlJobMapper mapper;
    public WorkerMyBatisControlJobRepository(WorkerControlJobMapper mapper) {
        this.mapper = mapper;
    }
    @Override
    @Transactional
    public Optional<WorkerControlJob> claim(String type, String owner, Duration duration, String instanceName,
            long staleSeconds, boolean allowUnassigned) {
        return mapper.claim(type, owner, duration.toSeconds(), instanceName, staleSeconds, allowUnassigned) == 1
                ? Optional.ofNullable(mapper.findClaimed(owner))
                : Optional.empty();
    }
    @Override
    @Transactional
    public Optional<WorkerControlJob> claimForRuntime(String type, String owner, String runtimeOwner, Duration duration,
            boolean allowExpiredRuntime) {
        return mapper.claimRouted(type, owner, runtimeOwner, duration.toSeconds(), allowExpiredRuntime) == 1
                ? Optional.ofNullable(mapper.findClaimed(owner))
                : Optional.empty();
    }
    @Override
    @Transactional
    public boolean renew(long id, String owner, Duration duration) {
        long seconds = duration.toSeconds();
        if (seconds < 1)
            throw new IllegalArgumentException("control job lease must be at least one second");
        // MySQL fixes CURRENT_TIMESTAMP at statement start. Check it again after a row-lock wait.
        return mapper.lockClaim(id, owner) != null && mapper.renew(id, owner, seconds) == 1;
    }
    @Override
    @Transactional
    public void complete(long id, String owner) {
        if (mapper.lockClaim(id, owner) == null || mapper.complete(id, owner) != 1)
            throw new IllegalStateException("job lease lost: " + id);
    }
    @Override
    @Transactional
    public void defer(long id, String owner, Duration delay, String error) {
        long delaySeconds = Math.max(1L, delay == null ? 1L : delay.toSeconds());
        // A 0-row update means the job lease already expired or was reclaimed elsewhere; stay quiet
        // so deferring backpressure never aborts the control poll loop (ADR-050).
        if (mapper.lockClaim(id, owner) != null)
            mapper.defer(id, owner, delaySeconds, error);
    }
    @Override
    @Transactional
    public boolean retryOrFail(long id, String owner, String error) {
        if (mapper.lockClaim(id, owner) == null || mapper.retryOrFail(id, owner, error) != 1)
            throw new IllegalStateException("job lease lost: " + id);
        return "FAILED".equals(mapper.status(id));
    }
}
