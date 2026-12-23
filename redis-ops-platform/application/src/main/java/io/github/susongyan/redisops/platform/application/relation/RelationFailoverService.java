package io.github.susongyan.redisops.platform.application.relation;

import io.github.susongyan.redisops.platform.common.BusinessException;
import io.github.susongyan.redisops.platform.domain.audit.AuditRepository;
import io.github.susongyan.redisops.platform.application.sync.SyncService;
import io.github.susongyan.redisops.platform.domain.relation.*;
import io.github.susongyan.redisops.platform.domain.sync.SyncRepository;
import io.github.susongyan.redisops.platform.domain.sync.SyncTask;
import io.github.susongyan.redisops.platform.domain.sync.SyncTaskStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 灾备切换工单(灾备切换设计_精简定稿 §4)。平台职责=保险丝+账本+眼睛:
 * 保险丝=停正向同步任务;账本=active_side 指针+工单审计;眼睛=提示级预检。
 * 停写与切流量(③⑥)永远在外部,平台不碰业务入口。
 *
 * 角色静态:primary/standby 集群 id 永不互换;承载方由 relation.active_side 指针表达,
 * 仅 confirm(或事后补登记)翻转一次。回切(FAILBACK)方向由指针当前值决定,同一套代码。
 */
@Service
public class RelationFailoverService {
    private final ClusterRelationRepository relations;
    private final RelationFailoverRepository failovers;
    private final SyncRepository sync;
    private final SyncService syncService;
    private final AuditRepository audits;
    private final ObjectMapper json;

    public RelationFailoverService(ClusterRelationRepository relations, RelationFailoverRepository failovers,
            SyncRepository sync, SyncService syncService, AuditRepository audits, ObjectMapper json) {
        this.relations = relations;
        this.failovers = failovers;
        this.sync = sync;
        this.syncService = syncService;
        this.audits = audits;
        this.json = json;
    }

    // ------------------------------------------------------------------ 工单入口

    /**
     * 发起切换(§4.1/§4.3)。计划切换=两步:先出票(本方法),外部停写追平后再拉保险丝;
     * 紧急切换=一步:出票即熔断全部正向任务并直接进入待切流量,最后已知 RPO 不可信。
     */
    @Transactional
    public RelationFailover init(long relationId, FailoverMode mode, FailoverSwitchType switchType, String note,
            String operator) {
        if (mode == null)
            throw invalid("mode is required (PLANNED or EMERGENCY)");
        FailoverSwitchType type = switchType == null ? FailoverSwitchType.SWITCHOVER : switchType;
        var relation = lockRelation(relationId);
        if (relation.status() != RelationStatus.ACTIVE)
            throw invalid("relation must be ACTIVE to start a failover");
        if (failovers.countOpen(relationId) > 0)
            throw inUse("relation already has an open failover ticket");
        long from = type == FailoverSwitchType.SWITCHOVER
                ? relation.primaryClusterId()
                : relation.standbyClusterId();
        long to = type == FailoverSwitchType.SWITCHOVER
                ? relation.standbyClusterId()
                : relation.primaryClusterId();
        requireDirection(type, relation.activeSide());

        List<SyncTask> forward = forwardTasks(relationId, from, to);
        boolean emergency = mode == FailoverMode.EMERGENCY;
        String fuseNote = null;
        if (emergency) {
            // 紧急:立刻熔断。瞬态任务(PAUSING/RESUMING/STOPPING)此刻取消不掉——
            // 不阻塞出票,记进 note,confirm 的终态清扫会兜底。
            List<Long> stragglers = transientIds(forward);
            for (SyncTask t : forward)
                if (!t.status().terminal() && !isTransient(t.status()))
                    syncService.requestCancel(t.id(), t.version(), operator, queueKey("cancel", relationId));
            if (!stragglers.isEmpty())
                fuseNote = "transient task(s) " + stragglers
                        + " not cancelled at init; confirm sweep will cancel them once settled";
        }
        String precheck = precheckSnapshot(relation, from, to);
        RelationFailover ticket = failovers.save(new RelationFailover(null, relationId, type, mode, false, false,
                emergency ? FailoverState.AWAITING_TRAFFIC : FailoverState.PRECHECKING,
                from, to, emergency ? lastKnownRpo(forward) : null, emergency,
                precheck, operator, joinNote(note, fuseNote), null, 0, Instant.now(), Instant.now(), null));
        markRelationSwitching(relation, operator);
        audit(operator, "FAILOVER_INIT", ticket.id());
        return ticket;
    }

    /**
     * 拉保险丝(§4.1 第⑤步前):停写追平完成后,停掉正向任务。
     * 存量型(cancel=false)→ PAUSE(可逆,abort 可恢复);缓存型或明确选择(cancel=true)→ CANCEL。
     * 瞬态任务取消不掉,预扫描直接拒绝,等 worker 落稳后重试。
     */
    @Transactional
    public RelationFailover pauseForward(long ticketId, long version, boolean cancel, String operator) {
        var ticket = get(ticketId);
        lockRelation(ticket.relationId());
        if (ticket.mode() != FailoverMode.PLANNED)
            throw invalid("pause-forward applies to PLANNED failover only; EMERGENCY is fused at init");
        if (ticket.state() != FailoverState.PRECHECKING)
            throw invalid("ticket is " + ticket.state() + "; pause-forward is only valid from PRECHECKING");
        List<SyncTask> forward = forwardTasks(ticket.relationId(), ticket.fromClusterId(), ticket.toClusterId());
        requireNoTransient(forward);
        for (SyncTask t : forward) {
            if (t.status().terminal())
                continue;
            if (!cancel && t.status() == SyncTaskStatus.PAUSED)
                continue; // 本就暂停,无需再拉
            if (!cancel && (t.status() == SyncTaskStatus.FULL_SYNCING || t.status() == SyncTaskStatus.INCR_SYNCING
                    || t.status() == SyncTaskStatus.CAUGHT_UP))
                syncService.requestPause(t.id(), t.version(), operator, queueKey("pause", ticket.relationId()));
            else // 未起跑/卡死/失败的任务没有"暂停"意义,一律取消:回切靠反向任务重建
                syncService.requestCancel(t.id(), t.version(), operator, queueKey("cancel", ticket.relationId()));
        }
        var fused = new RelationFailover(ticket.id(), ticket.relationId(), ticket.switchType(), ticket.mode(),
                ticket.postHoc(), ticket.forced(), FailoverState.AWAITING_TRAFFIC,
                ticket.fromClusterId(), ticket.toClusterId(), lastKnownRpo(forward),
                forward.isEmpty() || forward.stream().anyMatch(t -> t.lastRpoSeconds() == null),
                ticket.precheckJson(), ticket.operator(), ticket.note(), ticket.switchedAt(),
                ticket.version(), ticket.createdAt(), Instant.now(), ticket.finishedAt());
        if (!failovers.update(fused, version))
            concurrent();
        audit(operator, "FAILOVER_PAUSE_FORWARD", ticketId);
        return get(ticketId);
    }

    /**
     * 切流量完成后落账(§4.1 第⑦步):终态清扫(残余正向任务全部取消,含存量型留下的 PAUSED
     * ——回切要建反向任务,单向守卫不允许它活着)→ 翻转 active_side → 关系回 ACTIVE → 工单 DONE。
     */
    @Transactional
    public RelationFailover confirm(long ticketId, long version, String operator) {
        var ticket = get(ticketId);
        lockRelation(ticket.relationId());
        if (ticket.state() != FailoverState.AWAITING_TRAFFIC)
            throw invalid("ticket is " + ticket.state() + "; confirm is only valid from AWAITING_TRAFFIC");
        List<SyncTask> forward = forwardTasks(ticket.relationId(), ticket.fromClusterId(), ticket.toClusterId());
        requireNoTransient(forward);
        for (SyncTask t : forward)
            if (!t.status().terminal())
                syncService.requestCancel(t.id(), t.version(), operator, queueKey("cancel", ticket.relationId()));
        flipActiveSide(ticket, true, operator);
        var done = new RelationFailover(ticket.id(), ticket.relationId(), ticket.switchType(), ticket.mode(),
                ticket.postHoc(), ticket.forced(), FailoverState.DONE,
                ticket.fromClusterId(), ticket.toClusterId(), ticket.rpoSecondsAtSwitch(), ticket.rpoUnknown(),
                ticket.precheckJson(), ticket.operator(), ticket.note(), ticket.switchedAt(),
                ticket.version(), ticket.createdAt(), Instant.now(), Instant.now());
        if (!failovers.update(done, version))
            concurrent();
        audit(operator, "FAILOVER_CONFIRM", ticketId);
        return get(ticketId);
    }

    /** 中止(仅计划切换且未确认):恢复本工单拉停的 PAUSED 任务,关系回 ACTIVE,工单 ABORTED。 */
    @Transactional
    public RelationFailover abort(long ticketId, long version, String note, String operator) {
        var ticket = get(ticketId);
        lockRelation(ticket.relationId());
        if (ticket.mode() != FailoverMode.PLANNED || ticket.postHoc())
            throw invalid(
                    "abort applies to a live PLANNED failover; EMERGENCY traffic is switched externally and can only be confirmed");
        if (ticket.state() == FailoverState.DONE || ticket.state() == FailoverState.ABORTED)
            throw invalid("ticket already closed");
        List<SyncTask> forward = forwardTasks(ticket.relationId(), ticket.fromClusterId(), ticket.toClusterId());
        requireNoTransient(forward);
        for (SyncTask t : forward)
            if (t.status() == SyncTaskStatus.PAUSED)
                syncService.requestResume(t.id(), t.version(), operator, queueKey("resume", ticket.relationId()));
        restoreRelationActive(ticket.relationId(), operator);
        var aborted = new RelationFailover(ticket.id(), ticket.relationId(), ticket.switchType(), ticket.mode(),
                ticket.postHoc(), ticket.forced(), FailoverState.ABORTED,
                ticket.fromClusterId(), ticket.toClusterId(), ticket.rpoSecondsAtSwitch(), ticket.rpoUnknown(),
                ticket.precheckJson(), ticket.operator(), joinNote(ticket.note(), note), ticket.switchedAt(),
                ticket.version(), ticket.createdAt(), Instant.now(), Instant.now());
        if (!failovers.update(aborted, version))
            concurrent();
        audit(operator, "FAILOVER_ABORT", ticketId);
        return get(ticketId);
    }

    /**
     * 事后补登记(§4.4):平台缺席期间外部已完成切换。出票即终态,指针直接翻转,
     * 实际切换时刻由操作者手填,RPO 一律不可知。
     */
    @Transactional
    public RelationFailover register(long relationId, FailoverSwitchType switchType, Instant switchedAt,
            String note, String operator) {
        if (switchType == null)
            throw invalid("switchType is required (SWITCHOVER or FAILBACK)");
        if (switchedAt == null)
            throw invalid("switchedAt is required: when the external switch actually completed");
        var relation = lockRelation(relationId);
        if (relation.status() != RelationStatus.ACTIVE)
            throw invalid("relation must be ACTIVE to register a failover");
        if (failovers.countOpen(relationId) > 0)
            throw inUse("relation already has an open failover ticket");
        requireDirection(switchType, relation.activeSide());
        long from = switchType == FailoverSwitchType.SWITCHOVER
                ? relation.primaryClusterId()
                : relation.standbyClusterId();
        long to = switchType == FailoverSwitchType.SWITCHOVER
                ? relation.standbyClusterId()
                : relation.primaryClusterId();
        var ticket = failovers.save(new RelationFailover(null, relationId, switchType, FailoverMode.EMERGENCY,
                true, false, FailoverState.DONE, from, to, null, true, null, operator, note, switchedAt,
                0, Instant.now(), Instant.now(), Instant.now()));
        flipActiveSide(ticket, true, operator);
        audit(operator, "FAILOVER_REGISTER", ticket.id());
        return ticket;
    }

    // ------------------------------------------------------------------ 读

    public RelationFailover get(long id) {
        return failovers.find(id).orElseThrow(() -> BusinessException.notFound("failover ticket", id));
    }

    public List<RelationFailover> listByRelation(long relationId) {
        return failovers.findByRelation(relationId);
    }

    // ------------------------------------------------------------------ 内部

    /** 指针与切换类型必须自洽:SWITCHOVER 只能从 PRIMARY 承载发起,FAILBACK 只能从 STANDBY 承载发起。 */
    private static void requireDirection(FailoverSwitchType type, ActiveSide current) {
        ActiveSide expect = type == FailoverSwitchType.SWITCHOVER ? ActiveSide.PRIMARY : ActiveSide.STANDBY;
        if (current != expect)
            throw invalid("active_side is " + current + "; " + type + " requires " + expect);
    }

    /** 锁关系行:与同关系上的工单发起/任务创建串行化,天然防住并发双开票。 */
    private ClusterRelation lockRelation(long relationId) {
        return relations.lock(relationId)
                .orElseThrow(() -> BusinessException.notFound("cluster relation", relationId));
    }

    /** 本工单方向上的全部非终态正向任务(relation 维度取,再按方向过滤)。 */
    private List<SyncTask> forwardTasks(long relationId, long from, long to) {
        return sync.findTasks(relationId).stream()
                .filter(t -> t.sourceClusterId() == from && t.targetClusterId() == to && !t.status().terminal())
                .collect(Collectors.toList());
    }

    private static boolean isTransient(SyncTaskStatus s) {
        return s == SyncTaskStatus.PAUSING || s == SyncTaskStatus.RESUMING || s == SyncTaskStatus.STOPPING;
    }

    /** 瞬态任务谁也动不了(状态机不允许从瞬态 CANCEL/PAUSE),调用方要么拒绝要么记账兜底。 */
    private static void requireNoTransient(List<SyncTask> tasks) {
        List<Long> ids = transientIds(tasks);
        if (!ids.isEmpty())
            throw inUse("task(s) " + ids + " are in a transient state (PAUSING/RESUMING/STOPPING); retry once settled");
    }

    private static List<Long> transientIds(List<SyncTask> tasks) {
        return tasks.stream().filter(t -> isTransient(t.status())).map(SyncTask::id).collect(Collectors.toList());
    }

    /** 记录最慢正向任务的已知延迟。部分缺报时仍保留观测值，整体标为未知。 */
    private static Long lastKnownRpo(List<SyncTask> forward) {
        return forward.stream().map(SyncTask::lastRpoSeconds).filter(x -> x != null)
                .max(Long::compareTo).orElse(null);
    }

    /** 提示级预检快照(§4.1 ②):平台是眼睛,只陈述任务侧事实,不下结论、不拦截。 */
    private String precheckSnapshot(ClusterRelation relation, long from, long to) {
        var latest = sync.findTasks(relation.id()).stream()
                .filter(t -> t.sourceClusterId() == from && t.targetClusterId() == to)
                .findFirst(); // 列表按 id 降序,首个即最新
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("source", "task-derived; platform does not probe redis");
        root.put("relationId", relation.id());
        root.put("fromClusterId", from);
        root.put("toClusterId", to);
        root.put("activeSide", relation.activeSide().name());
        root.put("desiredRpoSeconds", relation.desiredRpoSeconds());
        if (latest.isPresent()) {
            Map<String, Object> task = new LinkedHashMap<>();
            task.put("id", latest.get().id());
            task.put("taskNo", latest.get().taskNo());
            task.put("status", latest.get().status().name());
            task.put("lastRpoSeconds", latest.get().lastRpoSeconds());
            task.put("lastError", latest.get().lastError());
            root.put("latestTask", task);
        } else {
            root.put("latestTask", null);
        }
        try {
            return json.writeValueAsString(root);
        } catch (Exception e) {
            return null; // 预检是提示级,序列化失败不拦切换
        }
    }

    private void markRelationSwitching(ClusterRelation relation, String operator) {
        var x = new ClusterRelation(relation.id(), relation.name(), relation.relationType(),
                relation.primaryClusterId(), relation.standbyClusterId(), RelationStatus.SWITCHING,
                relation.desiredRpoSeconds(), relation.description(), relation.version(), relation.createdAt(),
                Instant.now(), relation.activeSide(), relation.serviceDomain());
        if (!relations.update(x, relation.version()))
            concurrent();
    }

    private void restoreRelationActive(long relationId, String operator) {
        var relation = lockRelation(relationId);
        var x = new ClusterRelation(relation.id(), relation.name(), relation.relationType(),
                relation.primaryClusterId(), relation.standbyClusterId(), RelationStatus.ACTIVE,
                relation.desiredRpoSeconds(), relation.description(), relation.version(), relation.createdAt(),
                Instant.now(), relation.activeSide(), relation.serviceDomain());
        if (!relations.update(x, relation.version()))
            concurrent();
    }

    /** 翻转 active_side 并把关系放回 ACTIVE——账本唯一的指针写点。 */
    private void flipActiveSide(RelationFailover ticket, boolean toActive, String operator) {
        var relation = lockRelation(ticket.relationId());
        ActiveSide flipped = ticket.switchType() == FailoverSwitchType.SWITCHOVER
                ? ActiveSide.STANDBY
                : ActiveSide.PRIMARY;
        var x = new ClusterRelation(relation.id(), relation.name(), relation.relationType(),
                relation.primaryClusterId(), relation.standbyClusterId(),
                toActive ? RelationStatus.ACTIVE : relation.status(),
                relation.desiredRpoSeconds(), relation.description(), relation.version(), relation.createdAt(),
                Instant.now(), flipped, relation.serviceDomain());
        if (!relations.update(x, relation.version()))
            concurrent();
    }

    private static String queueKey(String action, long relationId) {
        return "relation-" + relationId + "-" + action;
    }

    private static String joinNote(String base, String extra) {
        if (extra == null || extra.isBlank())
            return base;
        return base == null || base.isBlank() ? extra : base + "; " + extra;
    }

    private void audit(String operator, String action, long id) {
        audits.append(operator, action, "RELATION_FAILOVER", Long.toString(id), "SUCCESS");
    }

    private static BusinessException invalid(String m) {
        return new BusinessException("INVALID_ARGUMENT", m);
    }

    private static BusinessException inUse(String m) {
        return new BusinessException("RESOURCE_IN_USE", m);
    }

    private static void concurrent() {
        throw new BusinessException("CONCURRENT_MODIFICATION", "resource was modified, reload and retry");
    }
}
