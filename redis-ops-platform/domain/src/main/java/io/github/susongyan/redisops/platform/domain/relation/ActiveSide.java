package io.github.susongyan.redisops.platform.domain.relation;

/** 运行态承载方指针:角色(primary/standby 集群)永不互换,切换只翻转此指针。 */
public enum ActiveSide {
    PRIMARY, STANDBY
}
