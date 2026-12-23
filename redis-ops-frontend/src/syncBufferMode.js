// ADR-081. Buffer mode is fixed after precheck.
export const BUFFER_MODE_SPOOL = 'SPOOL'
export const BUFFER_MODE_MEMORY = 'MEMORY'
export const DEFAULT_BUFFER_MODE = BUFFER_MODE_SPOOL

export const BUFFER_MODE_OPTIONS = [
  { value: BUFFER_MODE_SPOOL, label: '落盘 Spool（默认）' },
  { value: BUFFER_MODE_MEMORY, label: '内存直通' },
]

export const BUFFER_MODE_HELP = {
  SPOOL: '增量命令先写本地 spool 再回放到目标：限速、暂停、突发都由磁盘接住；重启后从 spool 末尾续传，对源端 backlog 要求低。',
  MEMORY: '全量 RDB 边读边写，增量直接交给目标通道。Worker 不写 Spool。重启时从目标检查点续传，源端复制历史不足时需要重新全量。',
}

export const BUFFER_MODE_MEMORY_UNFIT = '如果目标可能长时间不可用，或源端复制缓冲不足以覆盖积压，建议选落盘 Spool。'

export function bufferModeLabel(mode) {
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
