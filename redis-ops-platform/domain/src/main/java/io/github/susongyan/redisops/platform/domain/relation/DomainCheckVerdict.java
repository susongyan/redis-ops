package io.github.susongyan.redisops.platform.domain.relation;

/**
 * 域名指向判定的结论:解析 service_domain 后与主备两侧集群节点地址求交所得到。
 * 提示级事实陈述,不驱动任何状态翻转。
 */
public enum DomainCheckVerdict {
    /** 命中主集群节点。 */
    PRIMARY,
    /** 命中备集群节点。 */
    STANDBY,
    /** 两侧同时命中——切换窗口中或 DNS 轮询混布,不下二选一结论。 */
    MIXED,
    /** 未命中任何已知节点——多半指向 SLB/VIP/代理,DNS 层看穿不了。 */
    UNRECOGNIZED,
    /** 域名解析失败/超时。 */
    RESOLVE_FAILED,
    /** 关系未配置 service_domain。 */
    NO_DOMAIN
}
