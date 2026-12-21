package io.github.susongyan.redisops.platform.application.relation;

import io.github.susongyan.redisops.platform.common.BusinessException;
import io.github.susongyan.redisops.platform.domain.asset.AssetRepository;
import io.github.susongyan.redisops.platform.domain.relation.ClusterRelation;
import io.github.susongyan.redisops.platform.domain.relation.ClusterRelationRepository;
import io.github.susongyan.redisops.platform.domain.relation.DomainCheckResult;
import io.github.susongyan.redisops.platform.domain.relation.DomainCheckVerdict;
import io.github.susongyan.redisops.platform.domain.relation.DomainResolver;
import org.springframework.stereotype.Service;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 域名指向检查(灾备切换的"眼睛"):解析 relation.service_domain,与主备两侧集群的
 * 节点地址(redis_node.host)求交,判定域名当前指向谁、与 active_side 指针是否一致。
 * 按需同步执行、纯读、不入账不落库——只帮操作者核对,结论不驱动任何状态翻转。
 */
@Service
public class DomainTopologyService {

    private final ClusterRelationRepository relations;
    private final AssetRepository assets;
    private final DomainResolver resolver;

    public DomainTopologyService(ClusterRelationRepository relations, AssetRepository assets,
            DomainResolver resolver) {
        this.relations = relations;
        this.assets = assets;
        this.resolver = resolver;
    }

    public DomainCheckResult check(long relationId) {
        ClusterRelation relation = relations.find(relationId)
                .orElseThrow(() -> BusinessException.notFound("cluster relation", relationId));
        String domain = relation.serviceDomain();
        if (domain == null || domain.isBlank())
            return new DomainCheckResult(null, List.of(), DomainCheckVerdict.NO_DOMAIN,
                    relation.activeSide(), null);
        // 支持填多个入口(逗号/分号/空白分隔,可带端口如 host:6379——比对只看主机名),判定按解析 IP 的并集算
        List<String> ips = java.util.Arrays.stream(domain.split("[,;\\s]+")).map(String::trim)
                .filter(s -> !s.isEmpty()).map(s -> s.replaceFirst(":\\d+$", ""))
                .flatMap(s -> resolveQuietly(s).stream()).distinct().toList();
        if (ips.isEmpty())
            return new DomainCheckResult(domain, List.of(), DomainCheckVerdict.RESOLVE_FAILED,
                    relation.activeSide(), null);
        boolean hitPrimary = intersects(ips, nodeIps(relation.primaryClusterId()));
        boolean hitStandby = intersects(ips, nodeIps(relation.standbyClusterId()));
        DomainCheckVerdict verdict = hitPrimary && hitStandby
                ? DomainCheckVerdict.MIXED
                : hitPrimary
                        ? DomainCheckVerdict.PRIMARY
                        : hitStandby ? DomainCheckVerdict.STANDBY : DomainCheckVerdict.UNRECOGNIZED;
        Boolean consistent = verdict == DomainCheckVerdict.PRIMARY || verdict == DomainCheckVerdict.STANDBY
                ? verdict.name().equals(relation.activeSide().name())
                : null;
        return new DomainCheckResult(domain, ips, verdict, relation.activeSide(), consistent);
    }

    /** 解析失败(域名不存在/超时)按"解析失败"降级,不抛给调用方——检查是提示级。 */
    private List<String> resolveQuietly(String host) {
        try {
            List<String> ips = resolver.resolve(host);
            return ips == null ? List.of() : ips;
        } catch (Exception e) {
            return List.of();
        }
    }

    /** 集群节点地址集合;节点以主机名登记时也解析(解析失败的节点跳过,不拖垮整体检查)。 */
    private Set<String> nodeIps(long clusterId) {
        Set<String> ips = new HashSet<>();
        for (var node : assets.findNodes(clusterId))
            ips.addAll(resolveQuietly(node.host()));
        return ips;
    }

    private static boolean intersects(List<String> resolved, Set<String> nodeIps) {
        for (String ip : resolved)
            if (nodeIps.contains(ip))
                return true;
        return false;
    }
}
