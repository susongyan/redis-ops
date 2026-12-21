// Trust the backend's DB-clock leaseStatus rather than comparing leaseUntil against browser
// Date.now(): client/DB clock skew larger than lease-seconds would otherwise mark healthy
// tasks as expired while heartbeats keep advancing.
export function syncWorkerStatus(worker, unavailable = false) {
  if (unavailable) return { label: '状态获取失败', color: 'default' }
  if (!worker) return { label: '状态未获取', color: 'default' }
  if (!worker.leaseOwner) return { label: '未分配 / 已释放', color: 'default' }
  if (worker.leaseStatus !== 'VALID')
    return { label: '租约已过期', color: 'warning' }
  return { label: '租约有效', color: 'success' }
}

// Registry-level liveness of a worker instance row from GET /api/v1/sync-workers.
export function workerRegistryStatus(worker, unavailable = false) {
  if (unavailable) return { label: '状态获取失败', color: 'default' }
  if (!worker) return { label: '未知实例', color: 'default' }
  if (!worker.online) return { label: '离线', color: 'error' }
  return { label: '在线', color: 'success' }
}

// Display text for the registry address: ip:port when both reported, ip alone, or a placeholder.
export function workerAddress(worker) {
  if (!worker) return ''
  if (!worker.workerIp) return worker.workerPort ? `端口 ${worker.workerPort}` : ''
  return worker.workerPort ? `${worker.workerIp}:${worker.workerPort}` : worker.workerIp
}

// Health link target for a registry row; only meaningful when the IP is reported too
// (linkable is display-only — the platform does not proxy actuator traffic).
export function workerHealthUrl(worker) {
  if (!worker?.workerIp || !worker.workerPort) return null
  return `http://${worker.workerIp}:${worker.workerPort}/actuator/health`
}

// Options for the worker assignment Select; offline instances stay visible but disabled.
export function syncWorkerOptions(registry, unavailable = false) {
  if (unavailable) return []
  return (registry || []).map(worker => ({
    value: worker.instanceName,
    label: `${worker.instanceName}${workerAddress(worker) ? ` · ${workerAddress(worker)}` : ''}${worker.online ? '' : '（离线）'}`,
    disabled: !worker.online,
  }))
}

// True when a task has a precheck-assigned worker that is missing from the registry or offline.
export function isAssignedWorkerOffline(assignedWorker, registry, unavailable = false) {
  if (!assignedWorker || unavailable) return false
  const entry = (registry || []).find(worker => worker.instanceName === assignedWorker)
  return !entry || !entry.online
}

// Preserves CONTRACT.md 契约 3 on POST /sync-tasks/{id}/start:
// workerInstance=null keeps the precheck assignment unless clearWorkerAssignment=true is sent.
export function buildStartWorkerPayload(selectedWorker, assignedWorker) {
  const selected = typeof selectedWorker === 'string' && selectedWorker.trim() ? selectedWorker.trim() : null
  const previous = typeof assignedWorker === 'string' && assignedWorker.trim() ? assignedWorker.trim() : null
  if (selected == null) {
    return { workerInstance: null, clearWorkerAssignment: Boolean(previous) }
  }
  if (selected === previous) {
    return { workerInstance: null, clearWorkerAssignment: false }
  }
  return { workerInstance: selected, clearWorkerAssignment: false }
}
