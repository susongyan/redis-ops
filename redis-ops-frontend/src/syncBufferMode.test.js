import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  bufferModeEditable,
  bufferModeLabel,
  bufferModeOptions,
  canResumeSync,
  fullRestartReason,
  pauseNote,
  startConfirmation,
  RESUME_NOTE,
  BUFFER_MODE_HELP,
  isMemoryBuffer,
  memoryBufferStateLabel,
  memoryBufferStates,
} from './syncBufferMode.js'

const started = { status: 'PAUSED', fullSyncEpoch: 'epoch-7', bufferMode: 'MEMORY' }

test('starting confirms the checked policy and never carries over a stale flush choice', () => {
  const values = { resetMode: 'FLUSH', writeFenced: true, allowTargetFlush: true, confirmTaskNo: 'SYNC-1' }
  assert.deepEqual(startConfirmation({}, values), {
    resetMode: 'PRESERVE', writeFenced: true, allowTargetFlush: false,
  })
  assert.deepEqual(startConfirmation({ ...started, resetMode: 'PRESERVE' }, values), {
    resetMode: 'PRESERVE', writeFenced: true, allowTargetFlush: false, confirmTaskNo: 'SYNC-1',
  })
  const flush = { ...started, resetMode: 'FLUSH' }
  assert.equal(startConfirmation(flush, { writeFenced: true }).allowTargetFlush, false)
  assert.equal(startConfirmation(flush, values).allowTargetFlush, true)
})

test('a task without a mode, or with an unknown one, is not shown as memory', () => {
  assert.equal(isMemoryBuffer(null), false)
  assert.equal(isMemoryBuffer({ bufferMode: 'SPOOL' }), false)
  assert.equal(isMemoryBuffer({ bufferMode: 'MEMORY' }), true)
  assert.equal(isMemoryBuffer({ bufferMode: 'memory' }), false)
})

test('the label falls back to SPOOL for an old row and shows an unknown value as it is', () => {
  assert.equal(bufferModeLabel(undefined), '落盘 Spool')
  assert.equal(bufferModeLabel(null), '落盘 Spool')
  assert.equal(bufferModeLabel('SPOOL'), '落盘 Spool')
  assert.equal(bufferModeLabel('MEMORY'), '内存直通')
  assert.equal(bufferModeLabel('RAM'), 'RAM')
})

test('the mode is editable only before the precheck', () => {
  assert.equal(bufferModeEditable(null), false)
  assert.equal(bufferModeEditable({ status: 'CREATED' }), true)
  assert.equal(bufferModeEditable({ status: 'FAILED', fullSyncEpoch: null }), true)
  assert.equal(bufferModeEditable({ status: 'CHECKING', fullSyncEpoch: null }), false)
  assert.equal(bufferModeEditable({ status: 'READY', fullSyncEpoch: null }), false)
  assert.equal(bufferModeEditable({ status: 'CREATED', fullSyncEpoch: 'epoch-1' }), false)
  assert.equal(bufferModeEditable(started), false)
  assert.equal(bufferModeEditable({ ...started, status: 'CAUGHT_UP' }), false)
})

test('the newest memory event of a channel is its state, reconnected meaning none', () => {
  const states = memoryBufferStates([
    { message: 'MEMORY_BUFFER_RECONNECTED channel=shard-2 the source link is made again from offset 9' },
    { message: 'MEMORY_BUFFER_STALLED channel=shard-1 the memory buffer is at its budget (1536), the reader stops reading' },
    { message: 'INCREMENTAL_BUFFER_SWITCHED channel=shard-1 at=4096 lagBytes=1024 budgetBytes=1610612736' },
    { message: 'MEMORY_BUFFER_DISCONNECTED channel=shard-1 the memory buffer stayed at its budget for 30000 ms' },
    { message: 'MEMORY_BUFFER_DISCONNECTED channel=shard-2 the memory buffer stayed at its budget for 30000 ms' },
    { message: 'SYNC_TASK_STUCK shard-1' },
    null,
    { message: undefined },
  ])
  assert.deepEqual(states, { 'shard-2': null, 'shard-1': 'STALLED' })
  assert.deepEqual(memoryBufferStates([]), {})
  assert.deepEqual(memoryBufferStates(undefined), {})
})

test('the state labels name what the reader is doing', () => {
  assert.equal(memoryBufferStateLabel('STALLED'), '内存缓冲已满，正在停读')
  assert.equal(memoryBufferStateLabel('DISCONNECTED'), '内存缓冲已满，已断开源连接，等写线程写到一半预算时重连')
  assert.equal(memoryBufferStateLabel('OTHER'), 'OTHER')
})

test('HYBRID is selectable only on enabled servers and remains visible for existing tasks', () => {
  const values = (modes, current) => bufferModeOptions(modes, current).map(option => option.value)
  for (const modes of [null, undefined, [], ['SPOOL', 'MEMORY'], 'HYBRID']) {
    assert.deepEqual(values(modes), ['SPOOL', 'MEMORY'])
    assert.deepEqual(values(modes, 'HYBRID'), ['SPOOL', 'MEMORY', 'HYBRID'])
  }
  assert.deepEqual(values(['SPOOL', 'MEMORY', 'HYBRID', 'FUTURE']), ['SPOOL', 'MEMORY', 'HYBRID'])
  assert.equal(bufferModeLabel('HYBRID'), '全量直通，增量落盘')
  assert.equal(isMemoryBuffer({ bufferMode: 'HYBRID' }), false)
  assert.match(BUFFER_MODE_HELP.HYBRID, /目标确认全量后才开始接收增量/)
  assert.match(RESUME_NOTE, /只从目标确认位点/)
})

test('RESUME never substitutes for the manual precheck and new round', () => {
  for (const bufferMode of ['SPOOL', 'MEMORY', 'HYBRID']) {
    const task = { ...started, bufferMode }
    assert.equal(canResumeSync(task), true)
    assert.equal(canResumeSync({ ...task, fullSyncEpoch: null }), false)
    assert.equal(canResumeSync({ ...task, status: 'READY' }), false)
    assert.equal(canResumeSync({ ...task, status: 'FAILED' }), false)
    assert.equal(canResumeSync({ ...task, status: 'BLOCKED', blockedReason: 'BLOCKED_TARGET_UNREACHABLE' }), true)
    for (const blockedReason of ['BLOCKED_REQUIRES_FULL_RESYNC', 'BLOCKED_CLUSTER_TOPOLOGY_CHANGED']) {
      const blocked = { ...task, status: 'BLOCKED', blockedReason }
      assert.equal(canResumeSync(blocked), false)
      assert.ok(fullRestartReason(blocked))
    }
  }
})

test('new-round guidance preserves the difference between a failed snapshot and an incremental gap', () => {
  const task = { ...started, status: 'BLOCKED', blockedReason: 'BLOCKED_REQUIRES_FULL_RESYNC' }
  assert.match(fullRestartReason({ ...task, lastError: 'FULL_SYNCING: incomplete RDB' }), /全量未完成/)
  assert.match(fullRestartReason({ ...task, lastError: 'INCR_SYNCING: no history' }), /增量无法续传/)
  assert.match(fullRestartReason({ ...task, lastError: 'RESUMING: source replication history cannot continue from the confirmed target checkpoint' }), /增量无法续传/)
  assert.equal(fullRestartReason({ ...task, status: 'READY' }), null)
  assert.match(pauseNote({ status: 'FULL_SYNCING' }), /原地继续/)
  assert.match(pauseNote({ status: 'INCR_SYNCING' }), /断开源连接/)
  assert.match(pauseNote({ status: 'CAUGHT_UP' }), /暂停过久/)
})
