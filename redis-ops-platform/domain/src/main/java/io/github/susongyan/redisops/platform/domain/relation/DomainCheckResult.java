package io.github.susongyan.redisops.platform.domain.relation;

import java.util.List;

/**
 * 域名指向检查结果(灾备切换的"眼睛"):按需同步执行、不入账不落库。
 * consistent=指向是否与 active_side 指针一致;MIXED/UNRECOGNIZED/RESOLVE_FAILED/NO_DOMAIN
 * 不下结论,为 null。
 */
public record DomainCheckResult(String domain, List<String> resolvedIps, DomainCheckVerdict verdict,
        ActiveSide activeSide, Boolean consistent) {
}
