// The worker's ApplyPacer paces the incremental applier per task: every channel of a cluster task
// shares one ops/s and one bytes/s budget, and the stricter of the two binds (ADR-049). Only byte
// rates are reported per channel (sourceBytesPerSecond / targetApplyBytesPerSecond), so the bandwidth
// limit is the one this can see: the summed target rate sits at the limit while the source streams
// faster, which means the offset gap can only grow until the limit is raised.
export const BANDWIDTH_PINNED_RATIO = 0.9
export const SOURCE_FASTER_RATIO = 1.05

const MIB = 1024 * 1024

export function formatRate(bytesPerSecond) {
  return `${(bytesPerSecond / MIB).toFixed(1)} MiB/s`
}

export function bandwidthLimitState(task, metrics = []) {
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
