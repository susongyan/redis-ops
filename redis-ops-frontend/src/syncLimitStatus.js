// Per-source totals cannot identify a saturated target master (ADR-082).
export const BANDWIDTH_PINNED_RATIO = 0.9
export const SOURCE_FASTER_RATIO = 1.05

const MIB = 1024 * 1024

export function formatRate(bytesPerSecond) {
  return `${(bytesPerSecond / MIB).toFixed(1)} MiB/s`
}

export function bandwidthLimitState(task, metrics = [], targetMode) {
  if (targetMode === 'CLUSTER') return null
  if (!task || task.status !== 'INCR_SYNCING') return null
  const limit = Number(task.bandwidthLimitBytesPerSecond) || 0
  if (limit <= 0 || !metrics?.length) return null
  const applied = metrics.reduce((sum, metric) => sum + (Number(metric?.targetApplyBytesPerSecond) || 0), 0)
  const source = metrics.reduce((sum, metric) => sum + (Number(metric?.sourceBytesPerSecond) || 0), 0)
  if (applied < limit * BANDWIDTH_PINNED_RATIO) return null
  if (source <= applied * SOURCE_FASTER_RATIO) return null
  return {
    appliedBytesPerSecond: applied,
    sourceBytesPerSecond: source,
    limitBytesPerSecond: limit,
    appliedText: formatRate(applied),
    sourceText: formatRate(source),
    limitText: formatRate(limit),
  }
}
