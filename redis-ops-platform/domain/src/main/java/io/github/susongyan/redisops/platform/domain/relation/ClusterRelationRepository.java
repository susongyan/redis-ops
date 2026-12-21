package io.github.susongyan.redisops.platform.domain.relation;
import java.util.*;
public interface ClusterRelationRepository {
    ClusterRelation save(ClusterRelation relation);
    Optional<ClusterRelation> find(long id);
    /** SELECT ... FOR UPDATE:切换流程与单向守卫的串行化点(必须在事务内调用)。 */
    Optional<ClusterRelation> lock(long id);
    List<ClusterRelation> findAll();
    boolean update(ClusterRelation relation, long version);
    boolean delete(long id, long version);
}
