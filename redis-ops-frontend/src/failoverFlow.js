// 灾备切换工单前端纯逻辑(灾备切换设计_精简定稿 §4/§6)。
// 平台只做保险丝+账本+眼睛:停写/切流量在外部,对话框只引导勾选与下发工单动作。

export const FAILOVER_STATE_META = {
  PRECHECKING: {color:'blue', label:'待停写追平'},
  AWAITING_TRAFFIC: {color:'orange', label:'待切流量'},
  DONE: {color:'green', label:'已完成'},
  ABORTED: {color:'default', label:'已中止'}
}

export const ACTIVE_SIDE_META = {
  PRIMARY: {color:'green', label:'主集群承载'},
  STANDBY: {color:'orange', label:'备集群承载'}
}

export function failoverStateMeta(state) {
  return FAILOVER_STATE_META[state] || {color:'default', label: state || '—'}
}

export function activeSideMeta(side) {
  return ACTIVE_SIDE_META[side] || {color:'default', label: side || '—'}
}

export const OPEN_FAILOVER_STATES = ['PRECHECKING', 'AWAITING_TRAFFIC']

export function isOpenFailover(ticket) {
  return !!ticket && OPEN_FAILOVER_STATES.includes(ticket.state)
}

// 同一关系同时至多一张未结工单(后端 countOpen 硬防呆,这里取最新一张)
export function openFailover(tickets) {
  const list = (tickets || []).filter(isOpenFailover)
  return list[0] || null
}

// 切换类型由指针推断:主承载只能发起 SWITCHOVER,备承载只能发起 FAILBACK(回切)
export function switchTypeFor(side) {
  return side === 'STANDBY' ? 'FAILBACK' : 'SWITCHOVER'
}

export function switchTypeLabel(type) {
  return type === 'FAILBACK' ? '回切（备 → 主）' : '主备切换（主 → 备）'
}

// 工单方向上的正向任务(与后端 forwardTasks 同口径:非终态)
export function forwardTasks(tasks, from, to) {
  return (tasks || []).filter(t => t.sourceClusterId === from && t.targetClusterId === to
    && t.status !== 'FINISHED' && t.status !== 'CANCELLED')
}

// 保险丝时刻口径的最保守 RPO:正向任务里最小的 lastRpoSeconds(与后端 lastKnownRpo 一致)
export function worstRpo(tasks) {
  const values = (tasks || []).map(t => t.lastRpoSeconds).filter(v => typeof v === 'number')
  return values.length ? Math.min(...values) : null
}

// 预检快照是提示级:后端只陈述任务侧事实(不探测 Redis),这里解析成展示;坏输入静默降级
export function parsePrecheck(json) {
  if (!json) return null
  try {
    const o = typeof json === 'string' ? JSON.parse(json) : json
    if (!o || typeof o !== 'object') return null
    return {
      source: o.source || null,
      latestTask: o.latestTask && typeof o.latestTask === 'object' ? o.latestTask : null,
      desiredRpoSeconds: typeof o.desiredRpoSeconds === 'number' ? o.desiredRpoSeconds : null,
      activeSide: o.activeSide || null
    }
  } catch {
    return null
  }
}

// 域名指向检查(提示级,不入账):后端按需同步解析 service_domain 与两侧节点求交的判定,这里只做展示映射
export const DOMAIN_VERDICT_META = {
  PRIMARY: {color:'green', label:'域名指向主集群'},
  STANDBY: {color:'orange', label:'域名指向备集群'},
  MIXED: {color:'red', label:'域名混指主备两侧'},
  UNRECOGNIZED: {color:'default', label:'未识别（疑似 VIP/代理）'},
  RESOLVE_FAILED: {color:'red', label:'域名解析失败'},
  NO_DOMAIN: {color:'default', label:'未配置服务域名'}
}

export function domainVerdictMeta(verdict) {
  return DOMAIN_VERDICT_META[verdict] || {color:'default', label: verdict || '—'}
}

// 指向判到哪一侧的承载集群(PRIMARY/STANDBY → 对应 clusterId),其余判定不下结论返回 null
export function verdictClusterId(check, primaryId, standbyId) {
  if (check?.verdict === 'PRIMARY') return primaryId
  if (check?.verdict === 'STANDBY') return standbyId
  return null
}

// 对话框当前步骤:0 发起 / 1 停写追平+拉保险丝 / 2 切流量+落账(紧急切换发起后直落 2)。
// 只认未结工单——闭环(DONE/ABORTED)工单不驱动面板,回到发起态。
export function dialogStep(ticket) {
  if (!isOpenFailover(ticket)) return 0
  return ticket.state === 'AWAITING_TRAFFIC' ? 2 : 1
}
