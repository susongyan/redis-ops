package io.github.susongyan.redisops.platform.domain.relation;

/**
 * PRECHECKING:已建单,操作人执行停写/追平(EMERGENCY 跳过,init 即 AWAITING_TRAFFIC);
 * AWAITING_TRAFFIC:保险丝已下(正向任务停置),等外部切流量;
 * DONE:已落账(active_side 已翻);ABORTED:已放弃。
 */
public enum FailoverState {
    PRECHECKING, AWAITING_TRAFFIC, DONE, ABORTED
}
