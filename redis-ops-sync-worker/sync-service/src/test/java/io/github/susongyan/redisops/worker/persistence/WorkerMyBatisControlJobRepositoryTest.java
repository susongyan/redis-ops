package io.github.susongyan.redisops.worker.persistence;

import io.github.susongyan.redisops.worker.runtime.WorkerControlJob;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

class WorkerMyBatisControlJobRepositoryTest {
    private final WorkerControlJobMapper mapper = mock(WorkerControlJobMapper.class);
    private final WorkerMyBatisControlJobRepository repository = new WorkerMyBatisControlJobRepository(mapper);

    @Test
    void claimsRoutedJobWithRuntimeOwnerAndLease() {
        WorkerControlJob job = new WorkerControlJob(9, "SYNC_RESUME", 7, "worker-a", null);
        when(mapper.claimRouted("SYNC_RESUME", "worker-a", "runtime-a", 30, true)).thenReturn(1);
        when(mapper.findClaimed("worker-a")).thenReturn(job);

        assertThat(repository.claimForRuntime("SYNC_RESUME", "worker-a", "runtime-a", Duration.ofSeconds(30), true))
                .contains(job);
        verify(mapper).claimRouted("SYNC_RESUME", "worker-a", "runtime-a", 30, true);
    }

    @Test
    void failsClosedWhenCompletionOrRetryLostLease() {
        when(mapper.complete(9, "old-worker")).thenReturn(0);
        when(mapper.retryOrFail(9, "old-worker", "failure")).thenReturn(0);

        assertThatThrownBy(() -> repository.complete(9, "old-worker"))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("lease lost");
        assertThatThrownBy(() -> repository.retryOrFail(9, "old-worker", "failure"))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("lease lost");
    }

    @Test
    void claimsUnroutedJobPassingAllowUnassignedFlag() {
        WorkerControlJob job = new WorkerControlJob(9, "SYNC_START", 7, "worker-a", "epoch");
        when(mapper.claim("SYNC_START", "worker-a", 30, "inst-a", 60, false)).thenReturn(1);
        when(mapper.findClaimed("worker-a")).thenReturn(job);

        assertThat(repository.claim("SYNC_START", "worker-a", Duration.ofSeconds(30), "inst-a", 60, false))
                .contains(job);
        verify(mapper).claim("SYNC_START", "worker-a", 30, "inst-a", 60, false);
    }

    @Test
    void defersJobQuietlyEvenWhenLeaseWasAlreadyReclaimed() {
        when(mapper.defer(9, "worker-a", 5, "at capacity")).thenReturn(1);
        when(mapper.defer(10, "worker-a", 1, "at capacity")).thenReturn(0);

        repository.defer(9, "worker-a", Duration.ofSeconds(5), "at capacity");
        repository.defer(10, "worker-a", Duration.ZERO, "at capacity");

        verify(mapper).defer(9, "worker-a", 5, "at capacity");
        verify(mapper).defer(10, "worker-a", 1, "at capacity");
    }

    @Test
    void controlJobSqlCoversRunningReclaimAllowUnassignedAndDefer() {
        org.apache.ibatis.session.Configuration configuration = new org.apache.ibatis.session.Configuration();
        configuration.addMapper(WorkerControlJobMapper.class);

        String claimSql = configuration.getMappedStatement(WorkerControlJobMapper.class.getName() + ".claim")
                .getBoundSql(java.util.Map.of("type", "SYNC_START", "owner", "w", "leaseSeconds", 30L,
                        "instanceName", "inst", "staleSeconds", 60L, "allowUnassigned", false))
                .getSql();
        assertThat(claimSql).contains("capability_task.assigned_worker=?").contains("?=TRUE")
                .contains("capability_task.assigned_worker IS NULL");

        String routedSql = configuration.getMappedStatement(WorkerControlJobMapper.class.getName() + ".claimRouted")
                .getBoundSql(java.util.Map.of("type", "SYNC_RESUME", "owner", "w", "runtimeOwner", "r",
                        "leaseSeconds", 30L, "allowExpiredRuntime", true))
                .getSql();
        // S4: routed claims must also reclaim expired RUNNING jobs.
        assertThat(routedSql).contains("j.status IN ('PENDING','RETRY','RUNNING')")
                .contains("j.lease_until IS NULL OR j.lease_until<CURRENT_TIMESTAMP(3)");

        String deferSql = configuration.getMappedStatement(WorkerControlJobMapper.class.getName() + ".defer")
                .getBoundSql(java.util.Map.of("id", 9L, "owner", "w", "delaySeconds", 5L, "error", "full"))
                .getSql();
        assertThat(deferSql).contains("status='PENDING'", "lease_owner=NULL", "lease_until=NULL",
                "attempts=GREATEST(attempts-1,0)", "next_run_at=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL ? SECOND)");
    }

    @Test
    void reportsWhetherRetryReachedTerminalFailure() {
        when(mapper.retryOrFail(9, "worker-a", "failure")).thenReturn(1);
        when(mapper.status(9)).thenReturn("RETRY", "FAILED");

        assertThat(repository.retryOrFail(9, "worker-a", "failure")).isFalse();
        assertThat(repository.retryOrFail(9, "worker-a", "failure")).isTrue();
    }
}
