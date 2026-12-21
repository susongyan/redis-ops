package io.github.susongyan.redisops.platform.api.relation;

import io.github.susongyan.redisops.platform.api.*;
import io.github.susongyan.redisops.platform.application.IdempotencyService;
import io.github.susongyan.redisops.platform.application.relation.ClusterRelationService;
import io.github.susongyan.redisops.platform.application.relation.DomainTopologyService;
import io.github.susongyan.redisops.platform.application.relation.RelationFailoverService;
import io.github.susongyan.redisops.platform.application.sync.SyncService;
import io.github.susongyan.redisops.platform.domain.relation.*;
import io.github.susongyan.redisops.platform.domain.sync.*;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import java.util.List;

@RestController
@RequestMapping("/api/v1/cluster-relations")
public class ClusterRelationController {
    private final ClusterRelationService relations;
    private final RelationFailoverService failoverService;
    private final SyncService sync;
    private final DomainTopologyService domainTopology;
    private final IdempotencyService idempotency;
    public ClusterRelationController(ClusterRelationService relations, RelationFailoverService failoverService,
            SyncService sync, DomainTopologyService domainTopology, IdempotencyService idempotency) {
        this.relations = relations;
        this.failoverService = failoverService;
        this.sync = sync;
        this.domainTopology = domainTopology;
        this.idempotency = idempotency;
    }
    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    ApiResponse<ClusterRelation> create(@RequestHeader("Idempotency-Key") String key,
            @Valid @RequestBody RelationRequest b, HttpServletRequest r) {
        String op = op(r);
        return wrap(idempotency.execute(op, key, "CLUSTER_RELATION_CREATE", b,
                () -> relations.create(b.name, b.relationType, b.primaryClusterId, b.standbyClusterId,
                        b.desiredRpoSeconds, b.description, b.serviceDomain, op),
                x -> x.id().toString(), id -> relations.get(Long.parseLong(id))), r);
    }
    @GetMapping
    ApiResponse<List<ClusterRelation>> list(HttpServletRequest r) {
        return wrap(relations.list(), r);
    }
    @GetMapping("/{id}")
    ApiResponse<RelationDetail> get(@PathVariable long id, HttpServletRequest r) {
        return wrap(new RelationDetail(relations.get(id), sync.list(id), sync.switchovers(id),
                failoverService.listByRelation(id)), r);
    }
    /** 域名指向检查(眼睛,提示级):按需同步解析 service_domain,判定当前流量落点与指针一致性。不入账。 */
    @GetMapping("/{id}/domain-check")
    ApiResponse<DomainCheckResult> domainCheck(@PathVariable long id, HttpServletRequest r) {
        return wrap(domainTopology.check(id), r);
    }
    @PutMapping("/{id}")
    ApiResponse<ClusterRelation> update(@PathVariable long id, @RequestHeader("If-Match") long version,
            @Valid @RequestBody RelationRequest b, HttpServletRequest r) {
        return wrap(relations.update(id, version, b.name, b.relationType, b.primaryClusterId, b.standbyClusterId,
                b.status, b.desiredRpoSeconds, b.description, b.serviceDomain, op(r)), r);
    }
    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void delete(@PathVariable long id, @RequestHeader("If-Match") long version, HttpServletRequest r) {
        relations.delete(id, version, op(r));
    }
    /**
     * @deprecated V3 主备互换流程已被灾备切换工单取代(POST /{id}/failovers,见 RelationFailoverController);
     *             保留至前端迁移后移除。
     */
    @Deprecated
    @PostMapping("/{id}/switchovers")
    @ResponseStatus(HttpStatus.ACCEPTED)
    ApiResponse<Switchover> switchover(@PathVariable long id, @RequestHeader("Idempotency-Key") String key,
            HttpServletRequest r) {
        String op = op(r);
        return wrap(idempotency.execute(op, key, "SWITCHOVER_START", id, () -> sync.startSwitchover(id, op),
                x -> x.id().toString(), sid -> sync.getSwitchover(Long.parseLong(sid))), r);
    }
    public record RelationRequest(@NotBlank @Size(max = 128) String name, RelationType relationType,
            @NotNull Long primaryClusterId, @NotNull Long standbyClusterId, RelationStatus status,
            @Positive long desiredRpoSeconds, @Size(max = 512) String description,
            @Size(max = 512, message = "serviceDomain must be at most 512 characters") String serviceDomain) {
    }
    public record RelationDetail(ClusterRelation relation, List<SyncTask> tasks, List<Switchover> switchovers,
            List<RelationFailover> failovers) {
    }
    private static String op(HttpServletRequest r) {
        String x = r.getUserPrincipal().getName();
        return x == null ? "anonymous" : x;
    }
    private static <T> ApiResponse<T> wrap(T x, HttpServletRequest r) {
        return ApiResponse.of(x, String.valueOf(r.getAttribute(RequestIdFilter.ATTRIBUTE)));
    }
}
