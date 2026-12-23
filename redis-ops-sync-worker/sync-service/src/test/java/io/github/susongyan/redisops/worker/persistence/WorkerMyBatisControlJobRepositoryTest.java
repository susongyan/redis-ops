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
    void renewsOnlyTheClaimedControlJobAndReportsLeaseLoss() {
        when(mapper.lockClaim(9, "claim-token")).thenReturn(9L, 9L, null);
        when(mapper.renew(9, "claim-token", 30)).thenReturn(1, 0);
        assertThat(repository.renew(9, "claim-token", "runtime-a", Duration.ofSeconds(30))).isTrue();
        assertThat(repository.renew(9, "claim-token", "runtime-a", Duration.ofSeconds(30))).isFalse();
        assertThat(repository.renew(9, "claim-token", "runtime-a", Duration.ofSeconds(30))).isFalse();
        verify(mapper, times(3)).lockClaim(9, "claim-token");
        verify(mapper, times(2)).renew(9, "claim-token", 30);
        verify(mapper).extendDispatch(9, "claim-token", "runtime-a");
        verifyNoMoreInteractions(mapper);
    }

    @Test
    void invalidRenewalCannotShortenTheExistingLease() {
        assertThatThrownBy(() -> repository.renew(9, "claim-token", "runtime-a", Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(mapper);
    }

    @Test
    void failsClosedWhenCompletionOrRetryLostLease() {
        when(mapper.lockClaim(9, "old-worker")).thenReturn(9L);
        when(mapper.complete(9, "old-worker")).thenReturn(0);
        when(mapper.retryOrFail(9, "old-worker", "failure")).thenReturn(0);

        assertThatThrownBy(() -> repository.complete(9, "old-worker"))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("lease lost");
        assertThatThrownBy(() -> repository.retryOrFail(9, "old-worker", "failure"))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("lease lost");
    }

    @Test
    void anExpiredClaimCannotSettleAfterLosingItsRowLock() {
        when(mapper.lockClaim(9, "stale")).thenReturn(null);
        assertThatThrownBy(() -> repository.complete(9, "stale")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> repository.retryOrFail(9, "stale", "error"))
                .isInstanceOf(IllegalStateException.class);
        repository.defer(9, "stale", Duration.ZERO, "busy");
        verify(mapper, times(3)).lockClaim(9, "stale");
        verifyNoMoreInteractions(mapper);
    }

    @Test
    void claimsStartOnlyOnTheAssignedProcess() {
        WorkerControlJob job = new WorkerControlJob(9, "SYNC_START", 7, "worker-a", "epoch", 1, 30000, 120);
        when(mapper.claimRouted("SYNC_START", "worker-a", "inst-a-process", 30, true)).thenReturn(1);
        when(mapper.findClaimed("worker-a")).thenReturn(job);

        assertThat(repository.claimForRuntime("SYNC_START", "worker-a", "inst-a-process", Duration.ofSeconds(30), true))
                .contains(job);
        verify(mapper).claimRouted("SYNC_START", "worker-a", "inst-a-process", 30, true);
        verify(mapper).findClaimed("worker-a");
        verifyNoMoreInteractions(mapper);
    }

    @Test
    void defersJobQuietlyEvenWhenLeaseWasAlreadyReclaimed() {
        when(mapper.lockClaim(9, "worker-a")).thenReturn(9L);
        when(mapper.lockClaim(10, "worker-a")).thenReturn(10L);
        when(mapper.defer(9, "worker-a", 5, "at capacity")).thenReturn(1);
        when(mapper.defer(10, "worker-a", 1, "at capacity")).thenReturn(0);

        repository.defer(9, "worker-a", Duration.ofSeconds(5), "at capacity");
        repository.defer(10, "worker-a", Duration.ZERO, "at capacity");

        verify(mapper).defer(9, "worker-a", 5, "at capacity");
        verify(mapper).defer(10, "worker-a", 1, "at capacity");
    }

    @Test
    void controlJobSqlRechecksDispatchAndRuntimeAfterLockingAndRetainsRetryPolicy() {
        org.apache.ibatis.session.Configuration configuration = new org.apache.ibatis.session.Configuration();
        configuration.addMapper(WorkerControlJobMapper.class);

        for (String statement : java.util.List.of("lockCandidate", "claimLocked")) {
            String sql = configuration.getMappedStatement(WorkerControlJobMapper.class.getName() + "." + statement)
                    .getBoundSql(java.util.Map.of()).getSql();
            assertThat(sql).contains("capability_task.dispatch_owner=CAST(? AS BINARY)",
                    "capability_task.dispatch_job_id=j.id",
                    "capability_task.dispatch_kind=CAST('CONTROL' AS BINARY)",
                    "capability_task.dispatch_until>CURRENT_TIMESTAMP(3)",
                    "r.lease_owner=CAST(? AS BINARY)", "r.lease_until<CURRENT_TIMESTAMP(3)",
                    "j.status IN ('PENDING','RETRY','RUNNING')", "j.next_run_at<=CURRENT_TIMESTAMP(3)",
                    "j.lease_until IS NULL OR j.lease_until<CURRENT_TIMESTAMP(3)", WorkerPolicySql.SUPPORTED)
                    .doesNotContain("assigned_worker", "sync_worker_registry", "region_code", "idc_code");
            if (statement.equals("lockCandidate"))
                assertThat(sql).contains("ORDER BY j.id LIMIT 1", "FOR UPDATE");
            else
                assertThat(sql).contains("WHERE j.id=?", "capability_task.dispatch_until=GREATEST");
        }

        String claimedSql = configuration.getMappedStatement(WorkerControlJobMapper.class.getName() + ".findClaimed")
                .getBoundSql(java.util.Map.of("owner", "w")).getSql();
        assertThat(claimedSql).contains("attempts AS attempt",
                "TIMESTAMPDIFF(MICROSECOND,created_at,CURRENT_TIMESTAMP(3)) DIV 1000",
                "TIMESTAMPDIFF(MICROSECOND,next_run_at,CURRENT_TIMESTAMP(3)) DIV 1000");

        String renewSql = configuration.getMappedStatement(WorkerControlJobMapper.class.getName() + ".renew")
                .getBoundSql(java.util.Map.of("id", 9L, "owner", "w", "leaseSeconds", 30L))
                .getSql();
        assertThat(renewSql).contains("WHERE id=?", "lease_owner=CAST(? AS BINARY)", "status='RUNNING'",
                "lease_until>CURRENT_TIMESTAMP(3)").doesNotContain("sync_runtime", "attempts");

        String deferSql = configuration.getMappedStatement(WorkerControlJobMapper.class.getName() + ".defer")
                .getBoundSql(java.util.Map.of("id", 9L, "owner", "w", "delaySeconds", 5L, "error", "full"))
                .getSql();
        assertThat(deferSql).contains("status='PENDING'", "lease_owner=NULL", "lease_until=NULL",
                "attempts=GREATEST(attempts-1,0)", "next_run_at=DATE_ADD(CURRENT_TIMESTAMP(3),INTERVAL ? SECOND)");
    }

    @Test
    void reportsWhetherRetryReachedTerminalFailure() {
        when(mapper.lockClaim(9, "worker-a")).thenReturn(9L);
        when(mapper.retryOrFail(9, "worker-a", "failure")).thenReturn(1);
        when(mapper.status(9)).thenReturn("RETRY", "FAILED");

        assertThat(repository.retryOrFail(9, "worker-a", "failure")).isFalse();
        assertThat(repository.retryOrFail(9, "worker-a", "failure")).isTrue();
    }
}
