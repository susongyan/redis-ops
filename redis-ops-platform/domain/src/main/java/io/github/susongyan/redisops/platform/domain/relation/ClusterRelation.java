package io.github.susongyan.redisops.platform.domain.relation;
import java.time.Instant;
public record ClusterRelation(Long id, String name, RelationType relationType, long primaryClusterId,
        long standbyClusterId,
        RelationStatus status, long desiredRpoSeconds, String description, long version,
        Instant createdAt, Instant updatedAt, ActiveSide activeSide, String serviceDomain) {
}
