// ADR-084/085/086. Read every mode even during a staged rollout.
export const BUFFER_MODE_SPOOL = 'SPOOL'
export const BUFFER_MODE_MEMORY = 'MEMORY'
export const BUFFER_MODE_HYBRID = 'HYBRID'
export const DEFAULT_BUFFER_MODE = BUFFER_MODE_SPOOL

export const BUFFER_MODE_OPTIONS = [
  { value: BUFFER_MODE_SPOOL, label: '落盘 Spool（默认）' },
  { value: BUFFER_MODE_MEMORY, label: '内存直通' },
  { value: BUFFER_MODE_HYBRID, label: '全量直通，增量落盘' },
]

export function bufferModeOptions(enabled, current) {
  // If the endpoint is unavailable or the server predates M1, offer only the original choices.
  return BUFFER_MODE_OPTIONS.filter(({ value }) =>
    value !== BUFFER_MODE_HYBRID || value === current || (Array.isArray(enabled) && enabled.includes(value)))
}

export const BUFFER_MODE_HELP = {
  SPOOL: '先将完整 RDB 写入本地磁盘。导入目标期间可同时接收增量，磁盘需容纳快照和积压。',
  MEMORY: '全量边读边写，增量直接转发，不写本地 Spool。目标变慢会拖慢源端接收。',
  HYBRID: '全量边读边写，不在本地保存 RDB。目标确认全量后才开始接收增量，使用 Spool 缓冲短时积压。',
}

export const STREAM_FULL_WARNING = '导入期间源端会积压增量。目标写入较慢时，复制连接可能断开。需要在导入时接收增量可选择落盘 Spool。'
export const RESUME_NOTE = '重启、接管或源连接断开后，只从目标确认位点续传。源端复制历史不足时，需要重新预检并手动启动新一轮全量同步。'
export const RESTART_NOTE = '请先核对上一轮可能写入的目标数据。保留模式不会清除残留数据，启动后还需校验多余对象和同名对象的内容。'

// A new start can only confirm the policy checked for this READY version.
export function startConfirmation(task, values) {
  const resetMode = task.resetMode ?? 'PRESERVE'
  return {
    resetMode,
    writeFenced: values.writeFenced,
    ...(task.fullSyncEpoch ? { confirmTaskNo: values.confirmTaskNo } : {}),
    allowTargetFlush: resetMode === 'FLUSH' && values.allowTargetFlush === true,
  }
}

export function canResumeSync(task) {
  return ['PAUSED', 'BLOCKED'].includes(task?.status) && !!task.fullSyncEpoch?.trim()
    && !['BLOCKED_REQUIRES_FULL_RESYNC', 'BLOCKED_CLUSTER_TOPOLOGY_CHANGED'].includes(task.blockedReason)
}

export function pauseNote(task) {
  return task?.status === 'FULL_SYNCING'
    ? '全量期间仅能在原执行者和复制连接仍有效时原地继续。传输中断后需要重新预检并手动启动新轮次。'
    : '暂停增量同步会断开源连接。恢复时依赖源端保留的复制历史，暂停过久可能需要重新全量。'
}

export function fullRestartReason(task) {
  if (!task?.fullSyncEpoch || !['BLOCKED', 'FAILED'].includes(task.status) || canResumeSync(task)) return null
  if (task.blockedReason === 'BLOCKED_CLUSTER_TOPOLOGY_CHANGED') return '源集群槽分布已改变，无法沿用原通道'
  if (/^FULL_SYNCING\b/.test(task.lastError)) return '全量未完成，不能从上次导入进度继续'
  if (task.blockedReason === 'BLOCKED_REQUIRES_FULL_RESYNC') {
    if (/^(INCR_SYNCING|CAUGHT_UP|RECOVERING_PSYNC)\b|^RESUMING: source replication history cannot continue/.test(task.lastError)) {
      return '增量无法续传，请核对源端复制历史和目标确认位点'
    }
    return '无法确认全量基准或连续的增量历史'
  }
  return '本轮执行失败'
}

export function bufferModeLabel(mode) {
  if (mode === BUFFER_MODE_HYBRID) return '全量直通，增量落盘'
  if (mode === BUFFER_MODE_MEMORY) return '内存直通'
  if (mode === BUFFER_MODE_SPOOL) return '落盘 Spool'
  return mode || bufferModeLabel(DEFAULT_BUFFER_MODE)
}

export function isMemoryBuffer(task) {
  return task?.bufferMode === BUFFER_MODE_MEMORY
}

export function bufferModeEditable(task) {
  return !!task && !task.fullSyncEpoch && task.status !== 'CHECKING' && task.status !== 'READY'
}

export const BUFFER_MODE_LOCKED_NOTE = '预检通过或启动后，缓冲方式固定。'

// Retain historical events from workers that used the old in-memory pool.
const MEMORY_EVENT = /^MEMORY_BUFFER_(STALLED|DISCONNECTED|RECONNECTED)\s+channel=(\S+)/

export function memoryBufferStates(events = []) {
  const states = {}
  for (const event of events || []) {
    const match = MEMORY_EVENT.exec(event?.message || '')
    if (!match) continue
    const [, kind, channel] = match
    if (states[channel] !== undefined) continue
    states[channel] = kind === 'RECONNECTED' ? null : kind
  }
  return states
}

export function memoryBufferStateLabel(kind) {
  return {
    STALLED: '内存缓冲已满，正在停读',
    DISCONNECTED: '内存缓冲已满，已断开源连接，等写线程写到一半预算时重连',
  }[kind] || kind
}
