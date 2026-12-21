// ADR-055 (redis-ops-sync): a task's incremental buffer is SPOOL - every incremental command on
// disk, as before - or MEMORY: once the applier has caught up, the commands pass through memory
// alone and never go back to the disk within the process. The platform lets the mode change only
// before the precheck (no full_sync_epoch yet, status neither CHECKING nor READY); a later limits
// request has to leave the field out. The memory budget is the worker's (a quarter of the JVM's max
// heap unless configured there), so a task has no budget of its own to show.
export const BUFFER_MODE_SPOOL = 'SPOOL'
export const BUFFER_MODE_MEMORY = 'MEMORY'
export const DEFAULT_BUFFER_MODE = BUFFER_MODE_SPOOL

export const BUFFER_MODE_OPTIONS = [
  { value: BUFFER_MODE_SPOOL, label: '落盘 Spool（默认）' },
  { value: BUFFER_MODE_MEMORY, label: '内存直通' },
]

export const BUFFER_MODE_HELP = {
  SPOOL: '增量命令先写本地 spool 再回放到目标：限速、暂停、突发都由磁盘接住；重启后从 spool 末尾续传，对源端 backlog 要求低。',
  MEMORY: '追的时候用盘，跟上以后用内存：积压降到阈值后增量命令只在内存里转接，稳态不写盘，进程内不回落 spool。'
    + '重启、长暂停或停读断开后的续传全靠源端 repl-backlog，装不下就阻塞（需重新全量）。预算是 worker 级的，默认 JVM 最大堆的 25%，任务里不设。',
}

// The MEMORY column of the fit table of ADR-055 §7: what it costs when the applier cannot keep up.
export const BUFFER_MODE_MEMORY_UNFIT = '不适合内存直通，请留在落盘 Spool：限速低于源端速率（迁移中要压源端）；目标侧维护以分钟计；'
  + '大 value 突发，或源端 backlog 很小又改不了。'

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

export const BUFFER_MODE_LOCKED_NOTE = '预检通过后缓冲方式不可更改（内存直通任务的预检会按内存预算核对源端 backlog）；'
  + '启动后固定，worker 在每次启动或恢复任务时读取。'

// The reader of a MEMORY channel stops reading when the pool is at its budget, drops the source link
// after the park time, and makes it again once the pool is half empty. The worker records each as
// MEMORY_BUFFER_STALLED / DISCONNECTED / RECONNECTED with the channel, at most one per kind per
// channel per minute. Events come newest first: the newest of them says where a channel stands, and
// a channel without one on the page shows nothing.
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
