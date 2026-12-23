import { test } from 'node:test'
import assert from 'node:assert/strict'
import { bandwidthLimitState, formatRate } from './syncLimitStatus.js'

const MIB = 1024 * 1024
const task = { status: 'INCR_SYNCING', bandwidthLimitBytesPerSecond: 100 * MIB }
const metric = (sourceMiB, targetMiB) => ({
  sourceBytesPerSecond: sourceMiB * MIB,
  targetApplyBytesPerSecond: targetMiB * MIB,
})

test('no verdict without an incremental task, a limit or metrics', () => {
  assert.equal(bandwidthLimitState(null, [metric(200, 100)]), null)
  assert.equal(bandwidthLimitState({ ...task, status: 'FULL_SYNCING' }, [metric(200, 100)]), null)
  assert.equal(bandwidthLimitState({ ...task, status: 'PAUSED' }, [metric(200, 100)]), null)
  assert.equal(bandwidthLimitState({ ...task, bandwidthLimitBytesPerSecond: 0 }, [metric(200, 100)]), null)
  assert.equal(bandwidthLimitState(task, []), null)
  assert.equal(bandwidthLimitState(task, undefined), null)
})

test('pinned at the limit while the source is faster is the limited case', () => {
  const state = bandwidthLimitState(task, [metric(180, 98)])
  assert.equal(state.limitBytesPerSecond, 100 * MIB)
  assert.equal(state.appliedBytesPerSecond, 98 * MIB)
  assert.equal(state.sourceBytesPerSecond, 180 * MIB)
  assert.equal(state.limitText, '100.0 MiB/s')
  assert.equal(state.appliedText, '98.0 MiB/s')
})

test('a target rate well below the limit is a slow source, not a limit', () => {
  assert.equal(bandwidthLimitState(task, [metric(40, 39)]), null)
  assert.equal(bandwidthLimitState(task, [metric(0, 0)]), null)
})

test('at the limit but not outpaced: the backlog is not growing', () => {
  assert.equal(bandwidthLimitState(task, [metric(100, 99)]), null)
  // Source barely above the applied rate (within noise) stays quiet.
  assert.equal(bandwidthLimitState(task, [metric(103, 99)]), null)
})

test('cluster channels are summed because the pacer budget is per task', () => {
  // Each channel alone is far below the limit; together they pin at it.
  assert.equal(bandwidthLimitState(task, [metric(70, 48)]), null)
  const state = bandwidthLimitState(task, [metric(70, 48), metric(70, 48), metric(0, 0)])
  assert.equal(state.appliedBytesPerSecond, 96 * MIB)
  assert.equal(state.sourceBytesPerSecond, 140 * MIB)
})

test('malformed metric rows count as zero instead of throwing', () => {
  const state = bandwidthLimitState(task, [null, { sourceBytesPerSecond: 'x' }, metric(150, 95)])
  assert.equal(state.appliedBytesPerSecond, 95 * MIB)
  assert.equal(state.sourceBytesPerSecond, 150 * MIB)
})

test('formatRate renders MiB/s with one decimal', () => {
  assert.equal(formatRate(104857600), '100.0 MiB/s')
  assert.equal(formatRate(0), '0.0 MiB/s')
})

test('a source total cannot show whether a target master is rate limited', () => {
  assert.equal(bandwidthLimitState(task, [metric(150, 100)], 'CLUSTER'), null)
  assert.ok(bandwidthLimitState(task, [metric(150, 100)], 'SENTINEL'))
})
