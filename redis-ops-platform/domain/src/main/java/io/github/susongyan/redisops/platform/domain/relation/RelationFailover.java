package io.github.susongyan.redisops.platform.domain.relation;

import java.time.Instant;

/**
 * 灾备切换工单。平台职责只有两件硬动作:保险丝(停置正向任务)与落账(翻 active_side + 审计);
 * 预检数据全部提示级,是否切、停写、切流量由操作人在外部完成。
 */
public record RelationFailover(Long id, long relationId, FailoverSwitchType switchType, FailoverMode mode,
        boolean postHoc, boolean forced, FailoverState state, long fromClusterId, long toClusterId,
        Long rpoSecondsAtSwitch, boolean rpoUnknown, String precheckJson, String operator, String note,
        Instant switchedAt, long version, Instant createdAt, Instant updatedAt, Instant finishedAt) {
}
