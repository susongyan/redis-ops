package io.github.susongyan.redisops.platform.infrastructure.persistence;

import io.github.susongyan.redisops.platform.domain.relation.*;
import org.springframework.stereotype.Repository;
import java.util.*;

@Repository
public class MyBatisRelationFailoverRepository implements RelationFailoverRepository {
    private final FailoverMapper mapper;
    public MyBatisRelationFailoverRepository(FailoverMapper mapper) {
        this.mapper = mapper;
    }
    public RelationFailover save(RelationFailover x) {
        var r = FailoverMapper.Row.from(x);
        mapper.insert(r);
        return mapper.find(r.id);
    }
    public Optional<RelationFailover> find(long id) {
        return Optional.ofNullable(mapper.find(id));
    }
    public List<RelationFailover> findByRelation(long relationId) {
        return mapper.findByRelation(relationId);
    }
    public long countOpen(long relationId) {
        return mapper.countOpen(relationId);
    }
    public boolean update(RelationFailover x, long v) {
        return mapper.update(FailoverMapper.Row.from(x), v) == 1;
    }
}
