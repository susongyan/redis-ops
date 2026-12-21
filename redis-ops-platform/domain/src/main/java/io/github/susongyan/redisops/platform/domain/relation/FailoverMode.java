package io.github.susongyan.redisops.platform.domain.relation;

/**
 * PLANNED:计划切换,保险丝为 PAUSE(可逆);EMERGENCY:灾备切换,init 即 CANCEL 保险丝,
 * 接受 rpo_unknown(源侧不可达,实际丢失>=最后已知值)。
 */
public enum FailoverMode {
    PLANNED, EMERGENCY
}
