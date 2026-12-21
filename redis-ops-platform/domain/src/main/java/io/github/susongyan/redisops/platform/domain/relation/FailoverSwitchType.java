package io.github.susongyan.redisops.platform.domain.relation;

/** SWITCHOVER=承载方从 primary 侧切到 standby 侧;FAILBACK=切回 primary 侧。 */
public enum FailoverSwitchType {
    SWITCHOVER, FAILBACK
}
