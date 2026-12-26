package io.github.susongyan.redisops.platform.infrastructure.persistence;

import io.github.susongyan.redisops.platform.common.BusinessException;
import io.github.susongyan.redisops.platform.domain.governance.GovernanceWriter;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

@Repository
public class JdbcGovernanceWriter implements GovernanceWriter {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate dispatch;
    private static final String OWNER = " WHERE kind=? AND task_id=? AND task_version=?";

    public JdbcGovernanceWriter(JdbcTemplate jdbc, PlatformTransactionManager manager) {
        this.jdbc = jdbc;
        dispatch = new TransactionTemplate(manager);
        dispatch.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        dispatch.setTimeout(10);
    }

    @Override
    public Impact impact(long cleanupTask) {
        return jdbc.queryForObject(
                "SELECT confirmed_count,unaffected_count,unknown_count,unsent_count FROM cleanup_governance_task WHERE id=?",
                (rs, n) -> new Impact(rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4)), cleanupTask);
    }

    @Override
    public void acquire(Owner owner, long cluster, int database) {
        if (!TransactionSynchronizationManager.isActualTransactionActive())
            throw new IllegalStateException("GOVERNANCE_TRANSACTION_REQUIRED");
        try {
            check(jdbc.update("INSERT INTO governance_writer(cluster_id,database_no,kind,task_id,task_version,phase)"
                    + " VALUES(?,?,?,?,?,'QUEUED')", cluster, database, owner.kind().name(), owner.task(),
                    owner.version()));
        } catch (DuplicateKeyException busy) {
            throw new BusinessException(owner.kind() == Kind.TTL ? "GOVERNANCE_CLUSTER_BUSY" : "CLEANUP_CLUSTER_BUSY",
                    "another writer or unresolved dispatch owns this database");
        }
        if (owner.kind() == Kind.CLEANUP && !Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT cleanup_mode='KEY_NAME' AND accepted_risk='DELETE_CHANGED_OR_RECREATED_V1' AND approval_status='APPROVED' AND unknown_count=0 AND confirmed_count<impact_limit FROM cleanup_governance_task WHERE id=? FOR UPDATE",
                Boolean.class, owner.task())))
            throw new BusinessException("CLEANUP_REVIEW_REQUIRED", "cleanup impact requires review");
    }

    @Override
    public boolean begin(Owner owner) {
        return jdbc.update("UPDATE governance_writer SET phase='ACTIVE'" + OWNER + " AND phase='QUEUED'",
                owner.kind().name(), owner.task(), owner.version()) == 1;
    }

    @Override
    public void reserve(Owner owner, long run, int count) {
        if (count <= 0)
            throw new IllegalArgumentException();
        dispatch.executeWithoutResult(tx -> {
            String table = owner.kind() == Kind.TTL ? "ttl_governance" : "cleanup_governance";
            check(jdbc.update("UPDATE governance_writer w JOIN " + table
                    + "_task t ON t.id=w.task_id AND t.cluster_id=w.cluster_id"
                    + " AND t.database_no=w.database_no AND t.version=w.task_version"
                    + " JOIN " + table
                    + "_run r ON r.id=? AND r.task_id=t.id AND r.status='RUNNING' SET w.phase='IN_FLIGHT', w.reserved_count=?"
                    + " WHERE w.kind=? AND w.task_id=? AND w.task_version=? AND w.phase='ACTIVE'"
                    + " AND t.status='RUNNING' AND t.approval_status='APPROVED'", run, count, owner.kind().name(),
                    owner.task(), owner.version()));
            if (owner.kind() == Kind.CLEANUP && jdbc.update(
                    "UPDATE cleanup_governance_task SET unknown_count=unknown_count+?,updated_at=updated_at"
                            + " WHERE id=? AND cleanup_mode='KEY_NAME' AND accepted_risk='DELETE_CHANGED_OR_RECREATED_V1' AND unknown_count=0 AND confirmed_count+?<=impact_limit",
                    count, owner.task(), count) != 1)
                throw new IllegalStateException("CLEANUP_IMPACT_LIMIT");
        });
    }

    @Override
    public void settle(Owner owner, int confirmed, int unaffected, int unknown, int unsent) {
        if (confirmed < 0 || unaffected < 0 || unknown < 0 || unsent < 0 || unsent > unaffected)
            throw new IllegalArgumentException();
        long count = (long) confirmed + unaffected + unknown;
        dispatch.executeWithoutResult(tx -> {
            check(jdbc.update("UPDATE governance_writer SET phase=?,reserved_count=?" + OWNER
                    + " AND phase='IN_FLIGHT' AND reserved_count=?", unknown > 0 ? "UNCERTAIN" : "ACTIVE", unknown,
                    owner.kind().name(), owner.task(), owner.version(), count));
            if (owner.kind() == Kind.CLEANUP && confirmed + unaffected > 0)
                check(jdbc.update("UPDATE cleanup_governance_task SET confirmed_count=confirmed_count+?,"
                        + " unaffected_count=unaffected_count+?,unknown_count=?,unsent_count=unsent_count+?,updated_at=updated_at WHERE id=? AND unknown_count=?",
                        confirmed, unaffected, unknown, unsent, owner.task(), count));
        });
    }

    @Override
    public void release(Owner owner) {
        jdbc.update("DELETE FROM governance_writer" + OWNER + " AND phase='ACTIVE'",
                owner.kind().name(), owner.task(), owner.version());
    }

    private static void check(int changed) {
        if (changed != 1)
            throw new IllegalStateException("GOVERNANCE_DISPATCH_REJECTED");
    }
}
