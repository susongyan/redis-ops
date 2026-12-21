import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  bufferModeEditable,
  bufferModeLabel,
  isMemoryBuffer,
  memoryBufferStateLabel,
  memoryBufferStates,
} from './syncBufferMode.js'

const started = { status: 'PAUSED', fullSyncEpoch: 'epoch-7', bufferMode: 'MEMORY' }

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
