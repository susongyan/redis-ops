package io.github.susongyan.redisops.platform.domain.relation;

import java.util.List;
import java.util.Optional;

public interface RelationFailoverRepository {
    RelationFailover save(RelationFailover ticket);

    Optional<RelationFailover> find(long id);

    List<RelationFailover> findByRelation(long relationId);

    /** 未结工单数(PRECHECKING/AWAITING_TRAFFIC)——切换入口的两条硬防呆之一。 */
    long countOpen(long relationId);

    boolean update(RelationFailover ticket, long version);
}
