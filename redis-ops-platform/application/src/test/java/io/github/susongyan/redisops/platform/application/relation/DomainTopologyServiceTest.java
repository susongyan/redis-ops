package io.github.susongyan.redisops.platform.application.relation;

import io.github.susongyan.redisops.platform.common.BusinessException;
import io.github.susongyan.redisops.platform.domain.asset.AssetRepository;
import io.github.susongyan.redisops.platform.domain.asset.RedisNode;
import io.github.susongyan.redisops.platform.domain.relation.*;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

/** 域名指向检查:判定矩阵与降级路径(不入账,纯读)。 */
class DomainTopologyServiceTest {

    /** 解析表:host → IP 列表;fail 里的 host 抛异常模拟解析失败。 */
    private static final class FakeResolver implements DomainResolver {
        final Map<String, List<String>> answers = new HashMap<>();
        final List<String> fail = new java.util.ArrayList<>();

        @Override
        public List<String> resolve(String host) {
            if (fail.contains(host))
                throw new IllegalStateException("boom: " + host);
            // 与真实实现同语义:IP 字面量不走 DNS、原样返回
            if (host.matches("\\d+(\\.\\d+){3}") || host.contains(":"))
                return List.of(host);
            return answers.getOrDefault(host, List.of());
        }
    }

    private final ClusterRelationRepository relations = mock(ClusterRelationRepository.class);
    private final AssetRepository assets = mock(AssetRepository.class);
    private final FakeResolver resolver = new FakeResolver();
    private final DomainTopologyService service = new DomainTopologyService(relations, assets, resolver);

    private ClusterRelation relation(ActiveSide side, String domain) {
        return new ClusterRelation(3L, "dr", RelationType.DISASTER_RECOVERY, 11, 22,
                RelationStatus.ACTIVE, 30, null, 4, Instant.now(), Instant.now(), side, domain);
    }

    private void nodes(long clusterId, String... hosts) {
        when(assets.findNodes(clusterId)).thenReturn(java.util.Arrays.stream(hosts)
                .map(h -> new RedisNode(null, clusterId, h, 6379, null, "master", null, null, null, "UP"))
                .toList());
    }

    @Test
    void noDomainConfiguredReportsNoDomainWithoutTouchingDns() {
        when(relations.find(3L)).thenReturn(Optional.of(relation(ActiveSide.PRIMARY, null)));
        var r = service.check(3);
        assertEquals(DomainCheckVerdict.NO_DOMAIN, r.verdict());
        assertNull(r.domain());
        assertNull(r.consistent());
        verifyNoInteractions(assets);
    }

    @Test
    void resolveFailureDegradesToResolveFailed() {
        when(relations.find(3L)).thenReturn(Optional.of(relation(ActiveSide.PRIMARY, "svc.example")));
        resolver.fail.add("svc.example");
        var r = service.check(3);
        assertEquals(DomainCheckVerdict.RESOLVE_FAILED, r.verdict());
        assertTrue(r.resolvedIps().isEmpty());
        assertNull(r.consistent());
    }

    @Test
    void domainPointingAtPrimaryNodesIsPrimaryAndConsistencyFollowsPointer() {
        when(relations.find(3L)).thenReturn(Optional.of(relation(ActiveSide.PRIMARY, "svc.example")));
        resolver.answers.put("svc.example", List.of("10.1.1.9"));
        nodes(11, "10.1.1.9", "10.1.1.10");
        nodes(22, "10.2.2.9");
        var consistent = service.check(3);
        assertEquals(DomainCheckVerdict.PRIMARY, consistent.verdict());
        assertEquals(Boolean.TRUE, consistent.consistent());
        // 指针在备而域名指向主 → 不一致(外部已切流量未补登记的信号)
        when(relations.find(3L)).thenReturn(Optional.of(relation(ActiveSide.STANDBY, "svc.example")));
        assertEquals(Boolean.FALSE, service.check(3).consistent());
    }

    @Test
    void domainPointingAtStandbyNodesIsStandby() {
        when(relations.find(3L)).thenReturn(Optional.of(relation(ActiveSide.PRIMARY, "svc.example")));
        resolver.answers.put("svc.example", List.of("10.2.2.9", "10.2.2.10"));
        nodes(11, "10.1.1.9");
        nodes(22, "10.2.2.9");
        var r = service.check(3);
        assertEquals(DomainCheckVerdict.STANDBY, r.verdict());
        assertEquals(Boolean.FALSE, r.consistent());
    }

    @Test
    void hittingBothSidesIsMixedAndDrawsNoConclusion() {
        when(relations.find(3L)).thenReturn(Optional.of(relation(ActiveSide.PRIMARY, "svc.example")));
        resolver.answers.put("svc.example", List.of("10.1.1.9", "10.2.2.9"));
        nodes(11, "10.1.1.9");
        nodes(22, "10.2.2.9");
        var r = service.check(3);
        assertEquals(DomainCheckVerdict.MIXED, r.verdict());
        assertNull(r.consistent());
    }

    @Test
    void unknownIpIsUnrecognizedNotGuesswork() {
        when(relations.find(3L)).thenReturn(Optional.of(relation(ActiveSide.PRIMARY, "svc.example")));
        resolver.answers.put("svc.example", List.of("10.9.9.9")); // VIP/代理
        nodes(11, "10.1.1.9");
        nodes(22, "10.2.2.9");
        var r = service.check(3);
        assertEquals(DomainCheckVerdict.UNRECOGNIZED, r.verdict());
        assertNull(r.consistent());
    }

    @Test
    void nodeHostnamesAreResolvedBeforeMatchingAndUnresolvableNodesAreSkipped() {
        when(relations.find(3L)).thenReturn(Optional.of(relation(ActiveSide.PRIMARY, "svc.example")));
        resolver.answers.put("svc.example", List.of("10.1.1.9"));
        resolver.answers.put("node-a.local", List.of("10.1.1.9"));
        resolver.fail.add("node-b.local"); // 主集群另一节点解析失败,不应拖垮判定
        nodes(11, "node-a.local", "node-b.local");
        nodes(22, "10.2.2.9");
        assertEquals(DomainCheckVerdict.PRIMARY, service.check(3).verdict());
    }

    @Test
    void multipleEntriesAreResolvedTogetherPortSuffixesIgnoredUnionDrivesVerdict() {
        when(relations.find(3L)).thenReturn(Optional.of(
                relation(ActiveSide.PRIMARY, "a.example:6380, b.example:6380")));
        resolver.answers.put("a.example", List.of("10.1.1.9")); // 命中主集群
        resolver.answers.put("b.example", List.of("10.9.9.9")); // 未识别(VIP)
        nodes(11, "10.1.1.9");
        nodes(22, "10.2.2.9");
        var r = service.check(3);
        assertEquals(DomainCheckVerdict.PRIMARY, r.verdict());
        assertEquals(Boolean.TRUE, r.consistent());
    }

    @Test
    void missingRelationStill404s() {
        when(relations.find(anyLong())).thenReturn(Optional.empty());
        assertThrows(BusinessException.class, () -> service.check(404));
    }
}
