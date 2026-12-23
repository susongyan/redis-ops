import { actorLabel } from '../actor.js'
import { parseSplitSkip, skipReasonTag, rdbTypeName, skipBytes, skipKeyLabel, skipElementsLabel } from '../syncSkipList.js'
import { useEffect, useRef, useState } from 'react'
import {
  Alert,
  Button,
  Checkbox,
  Col,
  Descriptions,
  Drawer,
  Form,
  Input,
  InputNumber,
  message,
  Modal,
  Popconfirm,
  Progress,
  Radio,
  Row,
  Select,
  Space,
  Table,
  Tag,
  Tooltip,
} from 'antd'
import {
  InfoCircleOutlined,
  PlusOutlined,
  SafetyCertificateOutlined,
  SettingOutlined,
} from '@ant-design/icons'
import { api } from '../api.js'
import {
  syncWorkerStatus,
  workerRegistryStatus,
  syncWorkerOptions,
  workerAddress,
  workerHealthUrl,
  isAssignedWorkerOffline,
  buildStartWorkerPayload,
} from '../syncWorkerStatus.js'
import { bandwidthLimitState } from '../syncLimitStatus.js'
import {
  BUFFER_MODE_HELP,
  BUFFER_MODE_LOCKED_NOTE,
  BUFFER_MODE_MEMORY,
  BUFFER_MODE_MEMORY_UNFIT,
  BUFFER_MODE_OPTIONS,
  BUFFER_MODE_SPOOL,
  bufferModeEditable,
  bufferModeLabel,
  isMemoryBuffer,
  memoryBufferStateLabel,
  memoryBufferStates,
} from '../syncBufferMode.js'
import { previewSyncKeys } from '../syncKeyRules.js'

const PRECHECK_NOTE_PREVIEW_COUNT = 4

const PrecheckCheckNote = ({ row }) => {
  const [expanded, setExpanded] = useState(false)
  const notes = [
    ...(row.risks || []).map((risk) => (
      <Tag color="warning" key={risk.command} style={{ marginTop: 6 }}>
        {risk.command} · 历史 {risk.calls} 次 · {risk.reason}
      </Tag>
    )),
    ...(row.findings || []).map((finding) => (
      <Tag color="error" key={`${finding.kind}-${finding.type}`} style={{ marginTop: 6 }}>
        {finding.kind === 'UNSUPPORTED_TYPE' ? '不支持类型' : '超硬上限'} · {finding.type}
        {` · ${finding.count} 个`}
        {finding.maxBytes > 0 ? ` · 最大 ${skipBytes(finding.maxBytes)}` : ''}
      </Tag>
    )),
  ]
  const collapsible = notes.length > PRECHECK_NOTE_PREVIEW_COUNT
  return (
    <div>
      <div>{row.message}</div>
      {collapsible && !expanded ? notes.slice(0, PRECHECK_NOTE_PREVIEW_COUNT) : notes}
      {collapsible && (
        <Button type="link" size="small" style={{ paddingLeft: 0, height: 'auto' }}
          onClick={() => setExpanded(!expanded)}>
          {expanded ? '收起' : `展开全部 ${notes.length} 项详情`}
        </Button>
      )}
    </div>
  )
}

const timeText = value => (value ? new Date(value).toLocaleString() : '—')
const editableFullApplyStatuses = new Set(['CREATED', 'CHECKING', 'READY', 'FAILED', 'BLOCKED'])
const terminalStatuses = new Set(['FINISHED', 'CANCELLED'])
// 默认值与平台 SyncTask.DEFAULT_*_APPLY_PIPELINE_SIZE、列默认值（V49）一致
const DEFAULT_APPLY_PIPELINE_SIZE = 1000
const statusMeta = {
  CREATED: ['已创建', 'default'],
  CHECKING: ['预检查中', 'processing'],
  READY: ['可启动', 'cyan'],
  STARTING: ['启动中', 'processing'],
  FULL_SYNCING: ['全量同步', 'blue'],
  INCR_SYNCING: ['增量同步', 'geekblue'],
  CAUGHT_UP: ['已追平', 'success'],
  PAUSING: ['暂停中', 'processing'],
  PAUSED: ['已暂停', 'warning'],
  RESUMING: ['恢复中', 'processing'],
  STOPPING: ['收尾中', 'processing'],
  BLOCKED: ['已阻塞', 'error'],
  FAILED: ['失败', 'error'],
  FINISHED: ['已完成', 'success'],
  CANCELLED: ['已取消', 'default'],
}
const mib = 1024 * 1024
const gib = 1024 * 1024 * 1024
const LIMIT_SECTION_NOTE = '仅限制增量写入。Cluster 每个目标 Master 独立使用以下额度，同一 Master 的多个源共享额度。单机和 Sentinel 按一个目标计。'
const LIMIT_FIELD_HELP = {
  ops: '每秒命令数，填 0 不限',
  bandwidth: '每秒 MiB，填 0 不限。Cluster 按发往目标的命令字节计',
  spool: '仅落盘模式使用，达到上限的 90% 时暂停接收',
}
const PIPELINE_HELP = 'Cluster 每个目标 Master 的排队和已发未回命令共用此额度。收到一条回复就释放一个位置，无需攒满再发。'
const capabilityMeta = {
  SUPPORTED: ['直接同步', 'success'],
  TRANSFORMABLE: ['转换后同步', 'warning'],
  CONDITIONAL: ['有条件支持', 'processing'],
  HARD_BLOCKED: ['硬阻塞', 'error'],
  POLICY_BLOCKED: ['策略阻塞', 'error'],
  UNKNOWN_BLOCKED: ['未知即阻塞', 'error'],
  IGNORED: ['协议忽略', 'default'],
}
const fullStageMeta = {
  RECEIVING_RDB: '接收 RDB',
  PARSING_RDB: '解析 RDB',
  SPLITTING_KEY: '拆分大 Key',
  RESTORING: '并发写入',
  COMPLETED: '全量完成',
}

const fullPercent = (row) => {
  if (row.status === 'COMPLETED') return 100
  if (row.stage === 'RECEIVING_RDB') {
    return row.totalBytes > 0 ? Math.min(30, Math.round(row.receivedBytes * 30 / row.totalBytes)) : 0
  }
  if (row.totalKeys != null) {
    return row.totalKeys === 0 ? 100 : Math.min(99, 50 + Math.round(row.appliedKeys * 50 / row.totalKeys))
  }
  if (row.totalBytes > 0) {
    return Math.min(49, 30 + Math.round(row.parsedBytes * 20 / row.totalBytes))
  }
  return 30
}

const bytesLabel = (value) => {
  if (value == null) return '-'
  if (value >= gib) return `${(value / gib).toFixed(1)} GiB`
  return `${(value / mib).toFixed(1)} MiB`
}

function TipLabel({ label, tip }) {
  return (
    <span className="metric-tip-label">
      {label}
      <Tooltip title={tip}>
        <InfoCircleOutlined className="metric-tip-icon" />
      </Tooltip>
    </span>
  )
}

export default function SyncTasksPage() {
  const [rows, setRows] = useState([])
  // 列表筛选；支持 #/syncTasks?taskNo=…&worker=… 直达（从 Worker 页跳转过来）
  const [filters, setFilters] = useState(() => {
    const params = new URLSearchParams(window.location.hash.split('?')[1] || '')
    return { keyword: params.get('taskNo') || '', worker: params.get('worker') || '', statuses: [] }
  })
  // ?taskNo= 跳转时列表就绪后自动打开该任务详情
  const focusTaskNoRef = useRef(new URLSearchParams(window.location.hash.split('?')[1] || '').get('taskNo'))
  const [relations, setRelations] = useState([])
  const [clusters, setClusters] = useState([])
  const [idcs, setIdcs] = useState([])
  const [open, setOpen] = useState(false)
  const [keyExamples, setKeyExamples] = useState('')
  const [fullKeyspaceConfirmed, setFullKeyspaceConfirmed] = useState(false)
  const [tuning, setTuning] = useState(null)
  const [detail, setDetail] = useState(null)
  const [eventRows, setEventRows] = useState([])
  const [eventTotal, setEventTotal] = useState(0)
  const [eventPage, setEventPage] = useState(1)
  const [eventPageSize, setEventPageSize] = useState(20)
  const [channelFlash, setChannelFlash] = useState(0)
  const [metricFlash, setMetricFlash] = useState(0)
  const [fullProgressFlash, setFullProgressFlash] = useState(0)
  const channelSignatureRef = useRef('')
  const metricSignatureRef = useRef('')
  const fullProgressSignatureRef = useRef('')
  const [startTask, setStartTask] = useState(null)
  const [precheckTask, setPrecheckTask] = useState(null)
  const [registry, setRegistry] = useState([])
  const [registryUnavailable, setRegistryUnavailable] = useState(false)
  const [finishTask, setFinishTask] = useState(null)
  const [restartTask, setRestartTask] = useState(null)
  const [capabilities, setCapabilities] = useState(null)
  const [capabilitiesOpen, setCapabilitiesOpen] = useState(false)
  const [capabilityLoading, setCapabilityLoading] = useState(false)
  const [capabilityContext, setCapabilityContext] = useState('')
  const [capabilityCategory, setCapabilityCategory] = useState()
  const [form] = Form.useForm()
  const [tuningForm] = Form.useForm()
  const [startForm] = Form.useForm()
  const [precheckForm] = Form.useForm()
  const [finishForm] = Form.useForm()
  const [restartForm] = Form.useForm()
  const startResetMode = Form.useWatch('resetMode', startForm) || 'PRESERVE'
  const startWorkerInstance = Form.useWatch('workerInstance', startForm)
  const restartResetMode = Form.useWatch('resetMode', restartForm) || 'PRESERVE'
  const relationId = Form.useWatch('relationId', form)
  const selectedSourceClusterId = Form.useWatch('sourceClusterId', form)
  const selectedTargetClusterId = Form.useWatch('targetClusterId', form)
  const includePatterns = Form.useWatch('includePatterns', form) || []
  const excludePatterns = Form.useWatch('excludePatterns', form) || []
  const fullKeyspace = !includePatterns.length || includePatterns.some(pattern => /^\*+$/.test(pattern))
  const bufferMode = Form.useWatch('bufferMode', form) || BUFFER_MODE_SPOOL
  const keyPreview = previewSyncKeys(keyExamples, includePatterns, excludePatterns)
  useEffect(() => { if (!open) setKeyExamples('') }, [open])
  useEffect(() => {
    if (!keyExamples) return
    const timer = window.setTimeout(() => setKeyExamples(''), 5 * 60 * 1000)
    return () => window.clearTimeout(timer)
  }, [keyExamples])
  useEffect(() => { setFullKeyspaceConfirmed(false) }, [JSON.stringify(includePatterns)])
  const selectedRelation = relations.find((relation) => relation.id === relationId)
  const sourceCluster = clusters.find((cluster) => (
    cluster.id === (selectedRelation?.primaryClusterId || selectedSourceClusterId)
  ))
  const targetCluster = clusters.find((cluster) => (
    cluster.id === (selectedRelation?.standbyClusterId || selectedTargetClusterId)
  ))
  const sourceDbRequired = ['STANDALONE', 'SENTINEL'].includes(sourceCluster?.mode)
  const targetDbRequired = ['STANDALONE', 'SENTINEL'].includes(targetCluster?.mode)

  const commandPolicy = (task) => {
    if (!task?.commandPolicyJson) return {}
    try {
      return JSON.parse(task.commandPolicyJson)
    } catch {
      return {}
    }
  }
  const patternLabel = (value, fallback) => {
    try { return JSON.parse(value || '[]').join('；') || fallback }
    catch { return '历史规则无法解析，请核查任务配置' }
  }

  const blockedReasonLabel = (reason) => ({
    BLOCKED_UNSUPPORTED_COMMAND: '检测到不兼容或被策略屏蔽的 Redis 命令',
    BLOCKED_FILTER_BOUNDARY: '命令跨越 Key 过滤边界，无法保证等价同步',
    BLOCKED_REQUIRES_FULL_RESYNC: '复制积压不足，需要人工确认重新全量同步',
    BLOCKED_RESERVED_NAMESPACE: '目标端保留命名空间存在冲突',
    BLOCKED_OUTSIDE_INPUT_DEPENDENCY: '范围内结果依赖范围外 Key，无法完整复制',
    BLOCKED_CROSS_SCOPE_WRITE: '同一命令同时修改范围内外 Key',
    BLOCKED_CROSS_SLOT: '多 Key 命令涉及不同 Slot，不能保持原子性',
    BLOCKED_CROSS_DATABASE: '不支持跨源 DB 的 COPY',
    BLOCKED_COMMAND_ARGUMENTS: '命令参数不满足已适配的语法',
    BLOCKED_COMMAND_POLICY: '任务策略明确屏蔽了该命令',
    BLOCKED_UNSUPPORTED_REDIS_VERSION: 'Redis 版本不在当前策略兼容范围：v2 为 6.2 / 7.x，v3 为 5.0 / 6.2 / 7.x',
    BLOCKED_VERSION_CHECK_UNAVAILABLE: '无法确认实际 Redis 版本',
    BLOCKED_TRANSACTION_MIXED_SCOPE: '事务涉及范围内外 Key，不能只同步其中一部分',
    BLOCKED_TRANSACTION_CROSS_SLOT: '事务涉及不同 Slot，不能拆成多次提交',
    BLOCKED_TRANSACTION_LIMIT: '源事务超过 10,000 条命令或 16 MiB 容量限制',
    BLOCKED_TRANSACTION_INCOMPLETE: '源输入结束时事务尚未闭合，未提交半事务',
    BLOCKED_TRANSACTION_STRUCTURE: '复制流事务结构异常',
    BLOCKED_TARGET_BATCH_UNCONFIRMED: '目标批次执行结果待核实，禁止自动重放',
    BLOCKED_SPOOL_LIMIT_EXCEEDED: '单条记录或未闭合事务的余下部分放不进 Spool 上限的剩余空间，请调大 Spool 上限后再恢复',
  }[reason] || reason || '同步任务执行失败')

  const precheckChecks = (report) => {
    try {
      return JSON.parse(report?.reportJson || '{}').checks || []
    } catch {
      return []
    }
  }

  const precheckWarningCount = (report) => precheckChecks(report)
    .filter((check) => check.status === 'WARNING').length

  const channelSignature = (channels = []) => channels.map((channel) => [
    channel.channelId,
    channel.status,
    channel.receivedOffset,
    channel.appliedOffset,
    channel.lastHeartbeatAt,
  ].join(':')).join('|')

  const metricSignature = (metrics = []) => {
    const metric = metrics[0]
    return metric ? [
      metric.channelId,
      metric.estimatedLagSeconds,
      metric.offsetGapBytes,
      metric.sourceBytesPerSecond,
      metric.targetApplyBytesPerSecond,
      metric.catchUpEtaSeconds,
      metric.collectedAt,
    ].join(':') : ''
  }

  const fullProgressSignature = (progress = []) => progress.map((item) => [
    item.channelId,
    item.lane,
    item.stage,
    item.receivedBytes,
    item.parsedBytes,
    item.totalKeys,
    item.appliedKeys,
    item.appliedBytes,
    item.splitKeys,
    item.splitBytes,
    item.splitSkippedKeys,
    item.splitSkippedBytes,
    item.status,
    item.updatedAt,
  ].join(':')).join('|')

  const applyDetailSnapshot = (result, animate = true) => {
    const nextChannelSignature = channelSignature(result.channels)
    const nextMetricSignature = metricSignature(result.metrics)
    const nextFullProgressSignature = fullProgressSignature(result.fullProgress)
    if (animate && channelSignatureRef.current && channelSignatureRef.current !== nextChannelSignature) {
      setChannelFlash((value) => value + 1)
    }
    if (animate && metricSignatureRef.current && metricSignatureRef.current !== nextMetricSignature) {
      setMetricFlash((value) => value + 1)
    }
    if (animate && fullProgressSignatureRef.current && fullProgressSignatureRef.current !== nextFullProgressSignature) {
      setFullProgressFlash((value) => value + 1)
    }
    channelSignatureRef.current = nextChannelSignature
    metricSignatureRef.current = nextMetricSignature
    fullProgressSignatureRef.current = nextFullProgressSignature
    setDetail(result)
  }

  const load = async () => {
    try {
      const [tasks, relationRows, clusterPage, idcRows] = await Promise.all([
        api.syncTasks(),
        api.relations(),
        api.clusters({ page: 1, size: 200 }),
        api.idcs(),
      ])
      setRows(tasks)
      await refreshWorkers(tasks)
      setRelations(relationRows)
      setClusters(clusterPage.items)
      setIdcs(idcRows)
      try {
        setRegistry(await api.syncWorkers())
        setRegistryUnavailable(false)
      } catch {
        setRegistry([])
        setRegistryUnavailable(true)
      }
    } catch (error) {
      message.error(error.message)
    }
  }

  useEffect(() => {
    load()
  }, [])

  useEffect(() => {
    const taskNo = focusTaskNoRef.current
    if (!taskNo || !rows.length) return
    const task = rows.find(row => row.taskNo === taskNo)
    if (task) {
      focusTaskNoRef.current = null
      show(task)
    }
  }, [rows, filters])

  // 同页 hash 查询串变化（如 Worker 页再次跳转过来）也要重放筛选
  useEffect(() => {
    const apply = () => {
      const page = window.location.hash.replace(/^#\/?/, '').split('?')[0]
      if (page !== 'syncTasks') return
      const params = new URLSearchParams(window.location.hash.split('?')[1] || '')
      focusTaskNoRef.current = params.get('taskNo')
      setFilters({ keyword: params.get('taskNo') || '', worker: params.get('worker') || '', statuses: [] })
    }
    window.addEventListener('hashchange', apply)
    return () => window.removeEventListener('hashchange', apply)
  }, [])

  const [workers, setWorkers] = useState({})
  const [workersUnavailable, setWorkersUnavailable] = useState(false)
  const workerRequest = useRef(0)
  const refreshWorkers = async (tasks) => {
    const request = ++workerRequest.current
    try {
      const entries = []
      for (let start = 0; start < tasks.length; start += 100) {
        entries.push(...await api.syncTaskWorkers(tasks.slice(start, start + 100).map(task => task.id)))
      }
      if (request !== workerRequest.current) return
      setWorkers(Object.fromEntries(entries.map(worker => [worker.taskId, worker])))
      setWorkersUnavailable(false)
    } catch {
      if (request === workerRequest.current) setWorkersUnavailable(true)
    }
  }

  const renderWorker = (taskId, compact = false) => {
    const worker = workers[taskId]
    const state = syncWorkerStatus(worker, workersUnavailable)
    // Port lives in the registry (keyed by instance name), the lease row only carries the IP.
    const registered = worker?.leaseOwner && registry.find(entry => entry.instanceName === worker.leaseOwner)
    const address = workerAddress({ workerIp: worker?.workerIp, workerPort: registered?.workerPort })
    const healthUrl = workerHealthUrl({ workerIp: worker?.workerIp, workerPort: registered?.workerPort })
    if (compact) return <div className="sync-list-stack">
      <div className="sync-list-primary">{worker?.leaseOwner ? address || 'IP 未上报' : '暂无执行 Worker'}</div>
      {worker?.leaseOwner && <Tooltip title={worker.leaseOwner}><span className="sync-list-ellipsis muted">{worker.leaseOwner}</span></Tooltip>}
      <Tooltip title={`最近心跳：${worker?.heartbeatAt ? new Date(worker.heartbeatAt).toLocaleString() : '未上报'}；租约状态不代表机器健康，过期显示的是上次执行者。`}>
        <span><Tag color={state.color}>{state.label}</Tag></span>
      </Tooltip>
    </div>
    return <Space direction="vertical" size={2} style={{ maxWidth: 280 }}>
      <Tooltip title="任务租约状态，不代表机器健康；过期时展示的是上次执行者。"><Tag color={state.color}>{state.label}</Tag></Tooltip>
      <span style={{ overflowWrap: 'anywhere' }}>{worker?.leaseOwner || '—'}</span>
      <span className="muted">机器：{worker?.leaseOwner
        ? (healthUrl ? <a href={healthUrl} target="_blank" rel="noreferrer">{address}</a> : address || '未上报')
        : '—'}</span>
      <span className="muted">心跳：{worker?.heartbeatAt ? new Date(worker.heartbeatAt).toLocaleString() : '—'}</span>
    </Space>
  }

  useEffect(() => {
    let refreshing = false
    const timer = window.setInterval(async () => {
      if (refreshing) return
      refreshing = true
      try {
        const tasks = await api.syncTasks()
        setRows(tasks)
        await refreshWorkers(tasks)
        api.syncWorkers().then(setRegistry).catch(() => setRegistry([]))
        if (detail?.task?.id) applyDetailSnapshot(await api.syncTask(detail.task.id))
      } catch {
        setWorkersUnavailable(true)
        // Keep the last usable snapshot; explicit actions still surface errors.
      } finally {
        refreshing = false
      }
    }, 5000)
    return () => window.clearInterval(timer)
  }, [detail?.task?.id])

  const name = (id) => clusters.find((cluster) => cluster.id === id)?.name || id
  const mode = (id) => clusters.find((cluster) => cluster.id === id)?.mode
  const clusterLabel = (id) => {
    const cluster = clusters.find((item) => item.id === id)
    const idc = idcs.find((item) => item.id === cluster?.idcId)
    return cluster
      ? `${cluster.name}（${idc ? `${idc.regionName} / ${idc.name}` : '未配置机房'}）`
      : id
  }

  const create = async () => {
    try {
      const values = await form.validateFields()
      if (fullKeyspace && !fullKeyspaceConfirmed) {
        message.warning('请确认包含规则为空或通配全部时的同步范围')
        return
      }
      const payload = {
        ...values,
        confirmFullKeyspace: fullKeyspaceConfirmed,
        commandPolicy: { ...values.commandPolicy, allowDestructiveCommands: false },
        sourceDb: sourceDbRequired ? values.sourceDb : 0,
        targetDb: targetDbRequired ? values.targetDb : 0,
        bandwidthLimitBytesPerSecond: values.bandwidthLimitMiB * mib,
        spoolLimitBytes: values.spoolLimitGiB * gib,
      }
      delete payload.bandwidthLimitMiB
      delete payload.spoolLimitGiB
      if (payload.relationId) {
        delete payload.sourceClusterId
        delete payload.targetClusterId
        payload.purpose = 'DISASTER_RECOVERY'
      }
      await api.createSyncTask(payload)
      message.success('同步任务已创建')
      setOpen(false)
      load()
    } catch (error) {
      if (!error.errorFields) message.error(error.message)
    }
  }

  const openCreate = () => {
    form.resetFields()
    setKeyExamples('')
    setFullKeyspaceConfirmed(false)
    form.setFieldsValue({
      purpose: 'ADHOC',
      syncMode: 'FULL_AND_INCREMENTAL',
      sourceDb: 0,
      targetDb: 0,
      rateLimitOps: 50000,
      bandwidthLimitMiB: 1024,
      spoolLimitGiB: 50,
      fullApplyConcurrency: 4,
      fullApplyPipelineSize: DEFAULT_APPLY_PIPELINE_SIZE,
      incrementalApplyPipelineSize: DEFAULT_APPLY_PIPELINE_SIZE,
      bufferMode: BUFFER_MODE_SPOOL,
      includePatterns: [],
      excludePatterns: [],
      commandPolicy: {
        policyVersion: 'v3',
        allowDestructiveCommands: false,
        allowSafeSplit: true,
        additionalBlockedCommands: [],
      },
    })
    setOpen(true)
  }

  const showCapabilities = async (targetMode = targetCluster?.mode, policy, context = '新建任务') => {
    try {
      if (!targetMode) {
        message.warning('请先选择目标集群')
        return
      }
      setCapabilityLoading(true)
      const values = policy || form.getFieldValue('commandPolicy') || {}
      setCapabilities(await api.syncCommandCapabilities(targetMode, values))
      setCapabilityContext(`${context} · ${targetMode}`)
      setCapabilityCategory(undefined)
      setCapabilitiesOpen(true)
    } catch (error) {
      message.error(error.message)
    } finally {
      setCapabilityLoading(false)
    }
  }

  const openTuning = (task) => {
    setTuning(task)
    tuningForm.setFieldsValue({
      rateLimitOps: task.rateLimitOps,
      bandwidthLimitMiB: task.bandwidthLimitBytesPerSecond / mib,
      spoolLimitGiB: task.spoolLimitBytes / gib,
      fullApplyConcurrency: task.fullApplyConcurrency,
      fullApplyPipelineSize: task.fullApplyPipelineSize,
      incrementalApplyPipelineSize: task.incrementalApplyPipelineSize ?? DEFAULT_APPLY_PIPELINE_SIZE,
      bufferMode: task.bufferMode || BUFFER_MODE_SPOOL,
    })
  }

  const saveTuning = async () => {
    try {
      const values = await tuningForm.validateFields()
      await api.updateSyncLimits(tuning.id, tuning.version, {
        rateLimitOps: values.rateLimitOps,
        bandwidthLimitBytesPerSecond: values.bandwidthLimitMiB * mib,
        spoolLimitBytes: values.spoolLimitGiB * gib,
        fullApplyConcurrency: values.fullApplyConcurrency,
        fullApplyPipelineSize: values.fullApplyPipelineSize,
        incrementalApplyPipelineSize: values.incrementalApplyPipelineSize,
        // Omitted once it can no longer change: the platform keeps the task's buffer then.
        ...(bufferModeEditable(tuning) ? { bufferMode: values.bufferMode } : {}),
      })
      message.success('同步参数已更新')
      setTuning(null)
      load()
    } catch (error) {
      if (!error.errorFields) message.error(error.message)
    }
  }

  const show = async (task) => {
    try {
      const result = await api.syncTask(task.id)
      applyDetailSnapshot(result, false)
      setChannelFlash(0)
      setMetricFlash(0)
      setEventRows(result.events || [])
      setEventTotal(result.eventTotal || 0)
      setEventPage(1)
      setEventPageSize(20)
    } catch (error) {
      message.error(error.message)
    }
  }

  const loadEventPage = async (page, size) => {
    if (!detail?.task?.id) return
    try {
      const result = await api.syncTaskEvents(detail.task.id, page, size)
      setEventRows(result.items)
      setEventTotal(result.total)
      setEventPage(result.page)
      setEventPageSize(result.size)
    } catch (error) {
      message.error(error.message)
    }
  }

  const refreshAfterAction = async (taskId, successMessage) => {
    message.success(successMessage)
    await load()
    if (detail?.task?.id === taskId) applyDetailSnapshot(await api.syncTask(taskId))
  }

  const runAction = async (task, action, successMessage) => {
    try {
      await action(task.id, task.version)
      await refreshAfterAction(task.id, successMessage)
    } catch (error) {
      message.error(error.message)
    }
  }

  const openStart = (task) => {
    startForm.resetFields()
    startForm.setFieldsValue({ resetMode: 'PRESERVE', workerInstance: task.assignedWorker || undefined })
    setStartTask(task)
    api.syncWorkers().then((list) => {
      setRegistry(list)
      setRegistryUnavailable(false)
    }).catch(() => {
      setRegistryUnavailable(true)
    })
  }

  const submitStart = async () => {
    try {
      const values = await startForm.validateFields()
      const workerPayload = buildStartWorkerPayload(values.workerInstance, startTask.assignedWorker)
      await api.startSyncTask(startTask.id, startTask.version, {
        resetMode: values.resetMode,
        writeFenced: values.writeFenced,
        allowTargetFlush: values.resetMode === 'FLUSH' ? values.allowTargetFlush : false,
        ...workerPayload,
      })
      setStartTask(null)
      await refreshAfterAction(startTask.id, '启动命令已提交')
    } catch (error) {
      if (!error.errorFields) message.error(error.message)
    }
  }

  const openPrecheck = (task) => {
    precheckForm.resetFields()
    precheckForm.setFieldsValue({ workerInstance: task.assignedWorker || undefined })
    setPrecheckTask(task)
  }

  const submitPrecheck = async () => {
    try {
      const values = await precheckForm.validateFields()
      await api.precheckSyncTask(precheckTask.id, precheckTask.version, {
        workerInstance: values.workerInstance || null,
      })
      setPrecheckTask(null)
      await refreshAfterAction(precheckTask.id, '预检查命令已提交')
    } catch (error) {
      if (!error.errorFields) message.error(error.message)
    }
  }

  const openRestart = (task) => {
    restartForm.resetFields()
    restartForm.setFieldsValue({ resetMode: task.resetMode || 'PRESERVE' })
    setRestartTask(task)
  }

  const submitRestart = async () => {
    try {
      const values = await restartForm.validateFields()
      await api.restartFullSyncTask(restartTask.id, restartTask.version, {
        resetMode: values.resetMode,
        writeFenced: values.writeFenced,
        allowTargetFlush: values.resetMode === 'FLUSH' ? values.allowTargetFlush : false,
      })
      setRestartTask(null)
      await refreshAfterAction(restartTask.id, '重开全量命令已提交')
    } catch (error) {
      if (!error.errorFields) message.error(error.message)
    }
  }

  const openFinish = (task) => {
    finishForm.resetFields()
    setFinishTask(task)
  }

  const submitFinish = async () => {
    try {
      const values = await finishForm.validateFields()
      await api.finishSyncTask(finishTask.id, finishTask.version, {
        sourceWriteFenced: values.sourceWriteFenced,
      })
      setFinishTask(null)
      await refreshAfterAction(finishTask.id, '结束命令已提交，将等待最终 offset 追平')
    } catch (error) {
      if (!error.errorFields) message.error(error.message)
    }
  }

  const analyzeTask = async task => {
    try {
      const snapshot = detail?.task?.id === task.id ? detail : await api.syncTask(task.id)
      const metrics = snapshot.metrics?.[0] || {}
      await api.analyze({ type: 'SYNC', resourceType: 'SYNC_TASK', resourceId: String(task.id), facts: { status: task.status, sourceDb: String(task.sourceDb ?? ''), targetDb: String(task.targetDb ?? ''), rpoSeconds: String(metrics.timestampLagSeconds ?? ''), offsetGapBytes: String(metrics.offsetGapBytes ?? ''), catchUpEtaSeconds: String(metrics.catchUpEtaSeconds ?? '') }, evidence: [{ reference: `sync-task:${task.id}`, kind: 'SYNC_TASK', summary: `同步状态 ${task.status}` }, { reference: `sync-metric:${task.id}`, kind: 'SYNC_METRIC', summary: `RPO ${metrics.timestampLagSeconds ?? '-'} 秒` }] })
      message.success('分析已完成')
      window.location.hash = '/analysisRuns'
    } catch (error) { message.error(error.message) }
  }

  const lifecycleActions = (task) => (
    <Space wrap>
      <Button onClick={() => { window.location.hash = `/validations?syncTaskId=${task.id}` }}>数据校验</Button>
      <Button onClick={() => analyzeTask(task)}>辅助分析</Button>
      {['CREATED', 'READY', 'FAILED', 'BLOCKED'].includes(task.status) && (
        <Button onClick={() => openPrecheck(task)}>
          {task.status === 'READY' ? '重新预检' : '预检查'}
        </Button>
      )}
      {task.status === 'READY' && <Button type="primary" onClick={() => openStart(task)}>启动</Button>}
      {['FULL_SYNCING', 'INCR_SYNCING', 'CAUGHT_UP'].includes(task.status) && (
        <Button onClick={() => runAction(task, api.pauseSyncTask, '暂停命令已提交')}>暂停</Button>
      )}
      {(task.status === 'PAUSED' || (task.status === 'BLOCKED' && task.blockedReason !== 'BLOCKED_REQUIRES_FULL_RESYNC')) && (
        <Button type="primary" onClick={() => runAction(task, api.resumeSyncTask, '恢复命令已提交')}>
          恢复
        </Button>
      )}
      {task.status === 'BLOCKED' && task.blockedReason === 'BLOCKED_REQUIRES_FULL_RESYNC' && (
        <Button type="primary" onClick={() => openRestart(task)}>重开全量</Button>
      )}
      {['INCR_SYNCING', 'CAUGHT_UP'].includes(task.status) && (
        <Button onClick={() => openFinish(task)}>结束同步</Button>
      )}
      {!terminalStatuses.has(task.status) && (
        <Popconfirm
          title="确认取消同步任务？"
          description="取消会立即停止任务，诊断与事件记录仍会保留。"
          onConfirm={() => runAction(task, api.cancelSyncTask, '任务已取消')}
        >
          <Button danger>取消</Button>
        </Popconfirm>
      )}
    </Space>
  )

  const renderStatus = (value) => {
    const [label, color] = statusMeta[value] || [value, 'default']
    return <Tag color={color}>{label}</Tag>
  }

  const normalizeBlockedCommands = (commands = []) => [...new Set(commands
    .map((command) => command.trim().toUpperCase())
    .filter(Boolean))]

  const visibleCapabilities = (capabilities?.commands || [])
    .filter((item) => !capabilityCategory || item.category === capabilityCategory)

  const capabilityCounts = (capabilities?.commands || []).reduce((counts, item) => ({
    ...counts,
    [item.category]: (counts[item.category] || 0) + 1,
  }), {})

  const leaseInstance = taskId => (workers[taskId]?.leaseOwner || '')
    .replace(/-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i, '')
  const keyword = filters.keyword.trim().toLowerCase()
  const filteredRows = rows.filter(task => {
    if (filters.statuses.length && !filters.statuses.includes(task.status)) return false
    if (filters.worker === '__none__') {
      if (workers[task.id]?.leaseOwner) return false
    } else if (filters.worker && leaseInstance(task.id) !== filters.worker) return false
    if (keyword) {
      const relationName = relations.find(relation => relation.id === task.relationId)?.name || ''
      const haystack = [task.taskNo, String(task.id), name(task.sourceClusterId), name(task.targetClusterId), relationName]
        .join(' ').toLowerCase()
      if (!haystack.includes(keyword)) return false
    }
    return true
  })

  const columns = [
    {
      title: '任务',
      width: 190,
      dataIndex: 'taskNo',
      render: (value, task) => <div className="sync-list-stack">
        <Button className="sync-list-task-link" type="link" onClick={() => show(task)}>任务 #{task.id}</Button>
        <Tooltip title={value}><span className="sync-list-ellipsis muted">{value}</span></Tooltip>
        <span className="muted">{task.purpose === 'ADHOC' ? '临时同步' : task.purpose}</span>
      </div>,
    },
    {
      title: '同步方向', width: 250,
      render: (_, task) => <div className="sync-list-stack">
        <Tooltip title={name(task.sourceClusterId)}><div className="sync-list-route"><span className="muted">源</span><span className="sync-list-ellipsis">{name(task.sourceClusterId)}</span></div></Tooltip>
        <Tooltip title={name(task.targetClusterId)}><div className="sync-list-route"><span className="muted">目标</span><span className="sync-list-ellipsis">{name(task.targetClusterId)}</span></div></Tooltip>
        {task.relationId && <Tooltip title={relations.find(relation => relation.id === task.relationId)?.name || String(task.relationId)}><span className="sync-list-ellipsis muted">关系：{relations.find(relation => relation.id === task.relationId)?.name || task.relationId}</span></Tooltip>}
      </div>,
    },
    { title: 'Worker / 机器 IP', width: 220, render: (_, task) => renderWorker(task.id, true) },
    {
      title: '状态 / 指标', width: 140,
      render: (_, task) => <div className="sync-list-stack">
        <span>{renderStatus(task.status)}</span>
        <Tooltip title="最近一次观测的数据时间延迟，不代表实时状态"><span className="muted">RPO：{task.lastRpoSeconds == null ? '—' : `${task.lastRpoSeconds}s`}</span></Tooltip>
        <Tooltip title="全量恢复并发数 × Pipeline 大小"><span className="muted">并发：{task.fullApplyConcurrency} × {task.fullApplyPipelineSize}</span></Tooltip>
        <Tooltip title="增量同步每批写入目标的命令数"><span className="muted">增量批：{task.incrementalApplyPipelineSize ?? DEFAULT_APPLY_PIPELINE_SIZE}</span></Tooltip>
      </div>,
    },
    {
      title: '操作', fixed: 'right', width: 100, align: 'center',
      render: (_, task) => (
        <Space direction="vertical" size={4}>
          <Button size="small" type="text" icon={<SettingOutlined />} onClick={() => openTuning(task)}>参数</Button>
        </Space>
      ),
    },
  ]

  const fullApplyEditable = !tuning || editableFullApplyStatuses.has(tuning.status)
  // ADR-055: the buffer is changeable before the precheck only, whatever the apply tuning allows.
  const modeEditable = bufferModeEditable(tuning)
  const tuningBufferMode = Form.useWatch('bufferMode', tuningForm) || BUFFER_MODE_SPOOL
  // Where each MEMORY channel's buffer stands, read off the newest page of events only.
  const memoryStates = eventPage === 1 ? memoryBufferStates(eventRows) : {}

  return (
    <>
      <div className="toolbar">
        <div className="muted">全量阶段支持任务级并发 RESTORE；增量阶段保持 offset 有序提交</div>
        <div className="toolbar-row"><Space wrap size={8}>
          <Input allowClear style={{ width: 230 }} placeholder="任务号 / ID / 集群 / 关系名"
            value={filters.keyword} onChange={e => setFilters(f => ({ ...f, keyword: e.target.value }))} />
          <Select allowClear mode="multiple" maxTagCount="responsive" style={{ minWidth: 170 }} placeholder="状态"
            value={filters.statuses} onChange={v => setFilters(f => ({ ...f, statuses: v || [] }))}
            options={Object.entries(statusMeta).map(([value, [label]]) => ({ value, label }))} />
          <Select allowClear style={{ minWidth: 160 }} placeholder="执行 Worker"
            value={filters.worker || undefined} onChange={v => setFilters(f => ({ ...f, worker: v || '' }))}
            options={[
              ...registry.map(worker => ({ value: worker.instanceName, label: worker.instanceName })),
              { value: '__none__', label: '（暂无执行 Worker）' },
            ]} />
          <Button onClick={() => setFilters({ keyword: '', worker: '', statuses: [] })}>重置</Button>
        </Space>
        <Button type="primary" icon={<PlusOutlined />} onClick={openCreate}>新建同步任务</Button></div>
      </div>
      <Table className="sync-task-list" rowKey="id" dataSource={filteredRows} columns={columns} tableLayout="fixed" scroll={{ x: 900 }}
        pagination={{ pageSize: 20, showSizeChanger: true, showTotal: total => `共 ${total} 条` }} />

      <Modal
        title="新增同步任务"
        width={760}
        open={open}
        okText="创建任务"
        cancelText="取消"
        styles={{ body: { maxHeight: '72vh', overflowY: 'auto', paddingRight: 8 } }}
        onCancel={() => setOpen(false)}
        onOk={create}
      >
        <Form form={form} layout="vertical">
          <Form.Item name="relationId" label="长期主备关系（可选）">
            <Select
              allowClear
              onChange={(value) => value && form.setFieldsValue({
                sourceClusterId: undefined,
                targetClusterId: undefined,
                purpose: 'DISASTER_RECOVERY',
              })}
              options={relations
                .filter((relation) => relation.status === 'ACTIVE')
                .map((relation) => ({ value: relation.id, label: relation.name }))}
            />
          </Form.Item>
          {selectedRelation ? (
            <Form.Item label="同步方向" extra="源和目标由主备关系确定，无需重复选择">
              <Input
                readOnly
                value={`${clusterLabel(selectedRelation.primaryClusterId)} → ${clusterLabel(selectedRelation.standbyClusterId)}`}
              />
            </Form.Item>
          ) : (
            <Row gutter={16}>
              <Col span={12}>
                <Form.Item name="sourceClusterId" label="临时任务源集群" rules={[{ required: true }]}>
                  <Select
                    showSearch
                    optionFilterProp="label"
                    options={clusters.map((cluster) => ({
                      value: cluster.id,
                      label: clusterLabel(cluster.id),
                    }))}
                  />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="targetClusterId" label="临时任务目标集群" rules={[{ required: true }]}>
                  <Select
                    showSearch
                    optionFilterProp="label"
                    options={clusters.map((cluster) => ({
                      value: cluster.id,
                      label: clusterLabel(cluster.id),
                    }))}
                  />
                </Form.Item>
              </Col>
              <Col span={12}>
                <Form.Item name="purpose" label="任务用途" rules={[{ required: true }]}>
                  <Select options={['MIGRATION', 'ADHOC'].map((value) => ({ value }))} />
                </Form.Item>
              </Col>
            </Row>
          )}

          {(sourceDbRequired || targetDbRequired) && <Row gutter={16}>
            {sourceDbRequired && <Col span={12}>
              <Form.Item name="sourceDb" label="源 DB" rules={[{ required: true }]}>
                <InputNumber min={0} style={{ width: '100%' }} />
              </Form.Item>
            </Col>}
            {targetDbRequired && <Col span={12}>
              <Form.Item name="targetDb" label="目标 DB" rules={[{ required: true }]}>
                <InputNumber min={0} style={{ width: '100%' }} />
              </Form.Item>
            </Col>}
          </Row>}

          <section className="sync-command-policy-section">
            <h3>业务 Key 范围</h3>
            <div className="muted">全量与增量使用同一规则；排除优先，规则随任务固定。扩大范围需要新建全量基线。</div>
            <Row gutter={16}>
              {['includePatterns', 'excludePatterns'].map((field, index) => <Col xs={24} md={12} key={field}>
                <Form.Item name={field} label={index === 0 ? '包含规则' : '排除规则'}
                  rules={[{ validator: (_, patterns = []) => patterns.length <= 100 && patterns.every(p => p.trim().length > 0 && new TextEncoder().encode(p).length <= 1024)
                    ? Promise.resolve() : Promise.reject(new Error('最多 100 条，每条非空且不超过 1024 UTF-8 字节')) }]}>
                  <Select mode="tags" placeholder={index === 0 ? '例如 order:*，回车添加；留空表示全部' : '例如 order:temp:*，回车添加'} />
                </Form.Item>
              </Col>)}
            </Row>
            <div className="muted">支持 *（任意字节序列）、?（一个字节）和反斜杠转义；不是正则，[] 按字面匹配。</div>
            {fullKeyspace && <Alert type="warning" showIcon style={{ marginTop: 12 }}
              message="当前包含规则覆盖全部 Key（仍应用排除规则）"
              description={<Checkbox checked={fullKeyspaceConfirmed} onChange={event => setFullKeyspaceConfirmed(event.target.checked)}>
                我确认这个同步范围，不仅仅是某个业务前缀
              </Checkbox>} />}
            <Form.Item label="示例 Key 预览（仅当前浏览器）" extra="每行一个，最多预览 20 个；不发送后端，不保存，关闭窗口或五分钟后清除。">
              <Input.TextArea rows={3} maxLength={16384} value={keyExamples} onChange={event => setKeyExamples(event.target.value)}
                placeholder="手动输入示例，例如 order:1001" />
            </Form.Item>
            {keyPreview.length > 0 && <Table size="small" pagination={false} rowKey="id" dataSource={keyPreview}
              columns={[
                { title: '示例 Key', dataIndex: 'key', render: value => <span style={{ overflowWrap: 'anywhere' }}>{value}</span> },
                { title: '匹配结果', dataIndex: 'decision', width: 150, render: value => <Tag style={{ whiteSpace: 'normal' }} color={value === '包含' ? 'green' : 'default'}>{value}</Tag> },
              ]} tableLayout="fixed" />}
          </section>
          <h3>全量应用</h3>
          <Row gutter={16}>
            <Col span={12}>
              <Form.Item
                name="fullApplyConcurrency"
                label="RESTORE 并发连接数"
                extra="建议从 4 开始，根据目标 Redis CPU 和网络调整"
                rules={[{ required: true }]}
              >
                <InputNumber min={1} max={64} style={{ width: '100%' }} />
              </Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item
                name="fullApplyPipelineSize"
                label="单连接 Pipeline"
                extra="单批最多发送的 RESTORE 数量"
                rules={[{ required: true }]}
              >
                <InputNumber min={1} max={10000} style={{ width: '100%' }} />
              </Form.Item>
            </Col>
          </Row>
          <h3>增量应用</h3>
          <Row gutter={16}>
            <Col span={12}>
              <Form.Item
                name="incrementalApplyPipelineSize"
                label="增量 Pipeline"
                extra={PIPELINE_HELP}
                rules={[{ required: true }]}
              >
                <InputNumber min={1} max={10000} style={{ width: '100%' }} />
              </Form.Item>
            </Col>
          </Row>
          <Form.Item name="bufferMode" label="同步缓冲" extra={BUFFER_MODE_HELP[bufferMode]} rules={[{ required: true }]}>
            <Radio.Group options={BUFFER_MODE_OPTIONS} />
          </Form.Item>
          {bufferMode === BUFFER_MODE_MEMORY && (
            <Alert type="warning" showIcon style={{ marginBottom: 16 }}
              message="这些场景不适合内存直通，请留在落盘 Spool"
              description={BUFFER_MODE_MEMORY_UNFIT} />
          )}

          <h3>限速与存储</h3>
          <div className="muted" style={{ marginBottom: 16 }}>{LIMIT_SECTION_NOTE}</div>
          <Row gutter={16}>
            <Col xs={24} md={8}>
              <Form.Item name="rateLimitOps" label="最大 ops/s" extra={LIMIT_FIELD_HELP.ops} rules={[{ required: true }]}>
                <InputNumber min={0} precision={0} style={{ width: '100%' }} />
              </Form.Item>
            </Col>
            <Col xs={24} md={8}>
              <Form.Item name="bandwidthLimitMiB" label="带宽 MiB/s" extra={LIMIT_FIELD_HELP.bandwidth} rules={[{ required: true }]}>
                <InputNumber min={0} precision={0} style={{ width: '100%' }} />
              </Form.Item>
            </Col>
            <Col xs={24} md={8}>
              <Form.Item name="spoolLimitGiB" label="Spool 上限 GiB" extra={LIMIT_FIELD_HELP.spool} rules={[{ required: true }]}>
                <InputNumber min={1} style={{ width: '100%' }} />
              </Form.Item>
            </Col>
          </Row>
          <section className="sync-command-policy-section">
            <div className="sync-command-policy-header">
              <div>
                <h3>命令兼容策略</h3>
                <div className="muted">策略会随任务固化，任务创建后不再跟随平台默认值变化</div>
              </div>
              <Button
                icon={<SafetyCertificateOutlined />}
                loading={capabilityLoading}
                onClick={() => showCapabilities()}
              >
                查看完整命令清单
              </Button>
            </div>
            <Alert
              type="info"
              showIcon
              message="未知命令和无法安全转换的命令始终阻塞任务"
              description="v2 支持范围完整的多 Key 命令；v3 进一步支持完整源事务与 Lua effects。未知命令、脚本原文和增量清空仍阻塞。"
              style={{ marginBottom: 16 }}
            />
            <Form.Item name={['commandPolicy', 'policyVersion']} label="策略版本" rules={[{ required: true }]}
              extra="v3：Redis 5.0 / 6.2 / 7.x；v2：Redis 6.2 / 7.x。需先升级全部 Worker，旧任务不会自动改变策略。">
              <Select options={[
                { value: 'v3', label: 'v3 · 多 Key + 源事务 / Lua effects（Redis 5.0 / 6.2 / 7.x）' },
                { value: 'v2', label: 'v2 · 多 Key 命令（不支持源事务）' },
                { value: 'v1', label: 'v1 · 旧版保守范围' },
              ]} />
            </Form.Item>
            <Row gutter={16}>
              <Col xs={24} md={12}>
                <div className="sync-policy-option">
                  <Form.Item
                    name={['commandPolicy', 'allowSafeSplit']}
                    valuePropName="checked"
                    noStyle
                  >
                    <Checkbox>允许安全拆分（多 Key 命令 / 大 Key 重建）</Checkbox>
                  </Form.Item>
                  <div className="sync-policy-option-help">
                    增量：MSET/DEL/UNLINK 按 Key/Slot 拆分下发，跨 Key 不原子；关闭则这些命令被拦截（任务
                    BLOCKED）。全量：超 64MB 集合类大 Key 走元素级重建＋原子 RENAME，超 480MB 跳过并告警。
                  </div>
                </div>
              </Col>
              <Col xs={24} md={12}>
                <div className="sync-policy-option sync-policy-option-disabled">
                  <Checkbox checked={false} disabled>增量清空：不支持</Checkbox>
                  <div className="sync-policy-option-help">
                    FLUSHDB / FLUSHALL 会删除同步恢复状态，所有目标模式均阻塞。
                  </div>
                </div>
              </Col>
            </Row>
            <Form.Item
              name={['commandPolicy', 'additionalBlockedCommands']}
              label="额外屏蔽命令"
              extra="输入命令名后回车，最多 100 个；只会进一步收紧，不会覆盖硬阻塞规则"
              rules={[
                {
                  validator: (_, commands = []) => commands.length <= 100
                    ? Promise.resolve()
                    : Promise.reject(new Error('最多配置 100 个额外屏蔽命令')),
                },
                {
                  validator: (_, commands = []) => commands.every(
                    (command) => /^[A-Za-z][A-Za-z0-9_-]{0,63}$/.test(command),
                  )
                    ? Promise.resolve()
                    : Promise.reject(new Error('命令名只能包含字母、数字、下划线和连字符')),
                },
              ]}
            >
              <Select
                mode="tags"
                tokenSeparators={[',', ' ']}
                placeholder="例如 DEL、EXPIRE"
                onChange={(commands) => form.setFieldValue(
                  ['commandPolicy', 'additionalBlockedCommands'],
                  normalizeBlockedCommands(commands),
                )}
              />
            </Form.Item>
          </section>
          <Form.Item name="syncMode" hidden><Input /></Form.Item>
        </Form>
      </Modal>

      <Modal
        title={`同步参数 · ${tuning?.taskNo || ''}`}
        width={640}
        open={!!tuning}
        onCancel={() => setTuning(null)}
        onOk={saveTuning}
      >
        <Form form={tuningForm} layout="vertical">
          {!fullApplyEditable && (
            <div className="muted" style={{ marginBottom: 16 }}>
              任务已经启动，全量并发参数不可修改；运行限速与增量 Pipeline 仍可调整。
            </div>
          )}
          <Row gutter={16}>
            <Col span={12}>
              <Form.Item name="fullApplyConcurrency" label="RESTORE 并发连接数" rules={[{ required: true }]}>
                <InputNumber disabled={!fullApplyEditable} min={1} max={64} style={{ width: '100%' }} />
              </Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item name="fullApplyPipelineSize" label="单连接 Pipeline" rules={[{ required: true }]}>
                <InputNumber disabled={!fullApplyEditable} min={1} max={10000} style={{ width: '100%' }} />
              </Form.Item>
            </Col>
          </Row>
          <Row gutter={16}>
            <Col span={12}>
              <Form.Item name="incrementalApplyPipelineSize" label="增量 Pipeline" extra={PIPELINE_HELP}
                rules={[{ required: true }]}>
                <InputNumber min={1} max={10000} style={{ width: '100%' }} />
              </Form.Item>
            </Col>
          </Row>
          <Form.Item
            name="bufferMode"
            label="同步缓冲"
            extra={!modeEditable ? BUFFER_MODE_LOCKED_NOTE : BUFFER_MODE_HELP[tuningBufferMode]}
            rules={[{ required: true }]}
          >
            <Radio.Group options={BUFFER_MODE_OPTIONS} disabled={!modeEditable} />
          </Form.Item>
          {modeEditable && tuningBufferMode === BUFFER_MODE_MEMORY && (
            <Alert type="warning" showIcon style={{ marginBottom: 16 }}
              message="这些场景不适合内存直通，请留在落盘 Spool"
              description={BUFFER_MODE_MEMORY_UNFIT} />
          )}
          <div className="muted" style={{ marginBottom: 16 }}>{LIMIT_SECTION_NOTE}</div>
          <Row gutter={16}>
            <Col xs={24} md={8}>
              <Form.Item name="rateLimitOps" label="最大 ops/s" extra={LIMIT_FIELD_HELP.ops} rules={[{ required: true }]}>
                <InputNumber min={0} precision={0} style={{ width: '100%' }} />
              </Form.Item>
            </Col>
            <Col xs={24} md={8}>
              <Form.Item name="bandwidthLimitMiB" label="带宽 MiB/s" extra={LIMIT_FIELD_HELP.bandwidth} rules={[{ required: true }]}>
                <InputNumber min={0} precision={0} style={{ width: '100%' }} />
              </Form.Item>
            </Col>
            <Col xs={24} md={8}>
              <Form.Item name="spoolLimitGiB" label="Spool GiB" extra={LIMIT_FIELD_HELP.spool} rules={[{ required: true }]}>
                <InputNumber min={1} style={{ width: '100%' }} />
              </Form.Item>
            </Col>
          </Row>
        </Form>
      </Modal>

      <Modal
        title={`启动全量同步 · ${startTask?.taskNo || ''}`}
        open={!!startTask}
        width={620}
        okText={startResetMode === 'FLUSH' ? '确认清空目标并启动' : '确认启动'}
        okButtonProps={{ danger: startResetMode === 'FLUSH' }}
        onCancel={() => setStartTask(null)}
        onOk={submitStart}
      >
        <Alert
          type={startResetMode === 'FLUSH' ? 'warning' : 'info'}
          showIcon
          message={startResetMode === 'FLUSH'
            ? '该操作会清空目标端所选 DB'
            : '保留模式：启动时不清空目标端所选 DB，同步数据将与存量数据并存'}
          description="启动前请确认目标写入已经隔离。预检查结果需在 10 分钟有效期内。"
          style={{ marginBottom: 16 }}
        />
        <Form form={startForm} layout="vertical">
          <Form.Item
            name="workerInstance"
            label="执行 Worker"
            extra={startTask?.assignedWorker
              ? '默认沿用预检指派的 Worker（须在线）；可改选其他在线 Worker，或清空选择以清除预检指派改为自动分配'
              : '未选择时由任意在线 Worker 自动认领；也可指定某台在线 Worker 执行'}
          >
            <Select
              allowClear
              showSearch
              optionFilterProp="label"
              placeholder="自动分配（任意在线 Worker）"
              options={syncWorkerOptions(registry, registryUnavailable)}
            />
          </Form.Item>
          {startTask?.assignedWorker
            && startWorkerInstance === startTask.assignedWorker
            && isAssignedWorkerOffline(startTask.assignedWorker, registry, registryUnavailable) && (
            <Alert
              type="warning"
              showIcon
              style={{ marginBottom: 16 }}
              message={`预检指派的 Worker「${startTask.assignedWorker}」当前离线或未注册`}
              description="直接启动会被后端拒绝（WORKER_UNAVAILABLE）；请改选其他在线 Worker，或点击上方清除按钮改为自动分配。"
            />
          )}
          <Form.Item name="resetMode" label="目标数据处理" rules={[{ required: true }]}>
            <Radio.Group optionType="button" buttonStyle="solid">
              <Radio.Button value="PRESERVE">保留（不清空）</Radio.Button>
              <Radio.Button value="FLUSH">清空目标 DB</Radio.Button>
            </Radio.Group>
          </Form.Item>
          <Form.Item
            name="writeFenced"
            valuePropName="checked"
            rules={[{ validator: (_, value) => value ? Promise.resolve() : Promise.reject(new Error('请确认目标写入已隔离')) }]}
          >
            <Checkbox>目标端业务写入已经隔离</Checkbox>
          </Form.Item>
          <Form.Item noStyle shouldUpdate={(prev, cur) => prev.resetMode !== cur.resetMode}>
            {({ getFieldValue }) => getFieldValue('resetMode') === 'FLUSH' ? (
              <Form.Item
                name="allowTargetFlush"
                valuePropName="checked"
                rules={[{ validator: (_, value) => value ? Promise.resolve() : Promise.reject(new Error('请确认允许清空目标')) }]}
              >
                <Checkbox>我确认允许清空目标 DB</Checkbox>
              </Form.Item>
            ) : null}
          </Form.Item>
        </Form>
      </Modal>

      <Modal
        title={`重开全量同步 · ${restartTask?.taskNo || ''}`}
        open={!!restartTask}
        width={620}
        okText={restartResetMode === 'FLUSH' ? '确认清空目标并重开' : '确认重开'}
        okButtonProps={{ danger: restartResetMode === 'FLUSH' }}
        onCancel={() => setRestartTask(null)}
        onOk={submitRestart}
      >
        <Alert
          type={restartResetMode === 'FLUSH' ? 'warning' : 'info'}
          showIcon
          message={restartResetMode === 'FLUSH'
            ? '该操作会清空目标端所选 DB，并从头重做全量同步'
            : '保留模式：不清空目标端，重开的全量将与目标存量数据（含上次尝试已写入的数据）并存'}
          description="重开会更换同步 epoch、清理本任务的围栏与断点键，并从头执行全量同步；执行 Worker 沿用当前任务运行时。"
          style={{ marginBottom: 16 }}
        />
        <Form form={restartForm} layout="vertical">
          <Form.Item name="resetMode" label="目标数据处理" rules={[{ required: true }]}>
            <Radio.Group optionType="button" buttonStyle="solid">
              <Radio.Button value="PRESERVE">保留（不清空）</Radio.Button>
              <Radio.Button value="FLUSH">清空目标 DB</Radio.Button>
            </Radio.Group>
          </Form.Item>
          <Form.Item
            name="writeFenced"
            valuePropName="checked"
            rules={[{ validator: (_, value) => value ? Promise.resolve() : Promise.reject(new Error('请确认目标写入已隔离')) }]}
          >
            <Checkbox>目标端业务写入已经隔离</Checkbox>
          </Form.Item>
          <Form.Item noStyle shouldUpdate={(prev, cur) => prev.resetMode !== cur.resetMode}>
            {({ getFieldValue }) => getFieldValue('resetMode') === 'FLUSH' ? (
              <Form.Item
                name="allowTargetFlush"
                valuePropName="checked"
                rules={[{ validator: (_, value) => value ? Promise.resolve() : Promise.reject(new Error('请确认允许清空目标')) }]}
              >
                <Checkbox>我确认允许清空目标 DB</Checkbox>
              </Form.Item>
            ) : null}
          </Form.Item>
        </Form>
      </Modal>

      <Modal
        title={`预检查 · ${precheckTask?.taskNo || ''}`}
        open={!!precheckTask}
        width={520}
        okText="提交预检查"
        onCancel={() => setPrecheckTask(null)}
        onOk={submitPrecheck}
      >
        <Alert
          type="info"
          showIcon
          message="预检查会扫描源端键空间与风险命令，可指定执行 Worker"
          style={{ marginBottom: 16 }}
        />
        <Form form={precheckForm} layout="vertical">
          <Form.Item
            name="workerInstance"
            label="执行 Worker"
            extra="重新预检可在此更换执行机器；清除选择即为自动分配"
          >
            <Select
              allowClear
              showSearch
              optionFilterProp="label"
              placeholder="自动分配（任意在线 Worker）"
              options={syncWorkerOptions(registry, workersUnavailable)}
            />
          </Form.Item>
          {precheckTask?.assignedWorker && (() => {
            const assigned = registry.find(worker => worker.instanceName === precheckTask.assignedWorker)
            const state = workerRegistryStatus(assigned, workersUnavailable)
            const healthUrl = workerHealthUrl(assigned)
            return (
              <Space>
                <span className="muted">当前指派：{precheckTask.assignedWorker}</span>
                <Tag color={state.color}>{state.label}</Tag>
                {assigned && (healthUrl
                  ? <a href={healthUrl} target="_blank" rel="noreferrer">{workerAddress(assigned)}</a>
                  : workerAddress(assigned) && <span className="muted">{workerAddress(assigned)}</span>)}
              </Space>
            )
          })()}
        </Form>
      </Modal>

      <Modal
        title={`结束同步 · ${finishTask?.taskNo || ''}`}
        open={!!finishTask}
        width={560}
        okText="等待追平并结束"
        onCancel={() => setFinishTask(null)}
        onOk={submitFinish}
      >
        <Alert
          type="info"
          showIcon
          message="Worker 将获取最终源 offset，等待目标应用完成后结束"
          style={{ marginBottom: 16 }}
        />
        {detail?.task?.id === finishTask?.id && detail?.skippedKeys?.length > 0 && (
          <Alert
            type="warning"
            showIcon
            message={`该任务全量阶段已跳过 ${detail.skippedKeys.length} 个大 key`}
            description="跳过的 key 未同步到目标端（超硬上限或类型不支持），请在任务详情的「跳过清单」核对并确认可接受缺失后再结束。"
            style={{ marginBottom: 16 }}
          />
        )}
        <Form form={finishForm} layout="vertical">
          <Form.Item
            name="sourceWriteFenced"
            valuePropName="checked"
            rules={[{ validator: (_, value) => value ? Promise.resolve() : Promise.reject(new Error('请确认源端写入已隔离')) }]}
          >
            <Checkbox>源端业务写入已经停止并隔离</Checkbox>
          </Form.Item>
        </Form>
      </Modal>

      <Drawer
        title={detail?.task?.taskNo}
        extra={detail?.task && lifecycleActions(detail.task)}
        open={!!detail}
        width={980}
        onClose={() => setDetail(null)}
      >
        {detail?.task && (
          <>
            {(detail.task.blockedReason || detail.task.lastError) && (
              <Alert
                type="error"
                showIcon
                message={blockedReasonLabel(detail.task.blockedReason)}
                description={<>
                  {detail.task.lastError}
                  {isMemoryBuffer(detail.task) && detail.task.blockedReason === 'BLOCKED_REQUIRES_FULL_RESYNC' && (
                    <div>
                      内存直通任务从“已收到”处续传，内存里未应用的命令随进程消失：缺口 = 停机时长 × 源端写入速率 + 丢失的积压，
                      全部要由源端 repl-backlog 覆盖。请按“预期最长停机 × 写入速率”调大源端 repl-backlog-size 后重新全量，
                      或把任务留在落盘 Spool 重建。
                    </div>
                  )}
                </>}
                style={{ marginBottom: 16 }}
              />
            )}
            <Descriptions
              bordered
              column={2}
              items={[
                { key: 'direction', label: '同步方向', children: `${name(detail.task.sourceClusterId)} → ${name(detail.task.targetClusterId)}` },
                { key: 'status', label: '状态', children: renderStatus(detail.task.status) },
                {
                  key: 'assignedWorker',
                  label: <TipLabel label="指派 Worker" tip="预检查时选定的执行实例；未指派时任意在线 Worker 可认领，指派实例心跳停止后其他 Worker 会接管。" />,
                  children: detail.task.assignedWorker || '自动分配',
                },
                { key: 'db', label: 'DB 映射', children: `${detail.task.sourceDb} → ${detail.task.targetDb}` },
                { key: 'desired', label: '期望动作', children: detail.task.desiredAction || '-' },
                { key: 'includes', label: '包含规则', span: 2, children: <span style={{ overflowWrap: 'anywhere' }}>{patternLabel(detail.task.includePatternsJson, '全部 Key')}</span> },
                { key: 'excludes', label: '排除规则', span: 2, children: <span style={{ overflowWrap: 'anywhere' }}>{patternLabel(detail.task.excludePatternsJson, '无')}</span> },
                { key: 'concurrency', label: 'RESTORE 并发', children: detail.task.fullApplyConcurrency },
                { key: 'pipeline', label: 'Pipeline', children: detail.task.fullApplyPipelineSize },
                { key: 'incrementalPipeline', label: '增量 Pipeline', children: detail.task.incrementalApplyPipelineSize ?? DEFAULT_APPLY_PIPELINE_SIZE },
                {
                  key: 'bufferMode',
                  label: <TipLabel label="同步缓冲" tip={isMemoryBuffer(detail.task)
                    ? BUFFER_MODE_HELP[BUFFER_MODE_MEMORY]
                    : '增量命令先写本地 Spool 再回放到目标，重启后从 Spool 末尾续传。'} />,
                  children: (
                    <Space wrap>
                      <Tag color={isMemoryBuffer(detail.task) ? 'geekblue' : 'default'}>{bufferModeLabel(detail.task.bufferMode)}</Tag>
                      {Object.entries(memoryStates).filter(([, state]) => state).map(([channel, state]) => (
                        <Tag key={channel} color="warning">{channel}：{memoryBufferStateLabel(state)}</Tag>
                      ))}
                    </Space>
                  ),
                },
                { key: 'rate', label: mode(detail.task.targetClusterId) === 'CLUSTER' ? '每个 Master 最大 ops/s' : '最大 ops/s', children: detail.task.rateLimitOps === 0 ? '不限' : detail.task.rateLimitOps },
                { key: 'bandwidth', label: mode(detail.task.targetClusterId) === 'CLUSTER' ? '每个 Master 带宽' : '带宽', children: detail.task.bandwidthLimitBytesPerSecond === 0 ? '不限' : `${detail.task.bandwidthLimitBytesPerSecond / mib} MiB/s` },
                {
                  key: 'commandPolicy',
                  label: '命令策略',
                  children: (() => {
                    const policy = commandPolicy(detail.task)
                    return (
                      <Space wrap>
                        <Tag color="purple">策略：{policy.policyVersion || 'v1'}</Tag>
                        <Tag color={policy.allowSafeSplit === false ? 'default' : 'blue'}>
                          安全拆分（多 Key / 大 Key）：{policy.allowSafeSplit === false ? '关闭' : '开启'}
                        </Tag>
                        <Tag>增量清空：不支持</Tag>
                        {policy.allowDestructiveCommands && (
                          <Tag color="warning">历史允许标记已失效，仍会阻塞</Tag>
                        )}
                        <Tag>额外屏蔽：{(policy.additionalBlockedCommands || []).length}</Tag>
                        <Button
                          type="link"
                          size="small"
                          onClick={() => showCapabilities(
                            mode(detail.task.targetClusterId),
                            policy,
                            detail.task.taskNo,
                          )}
                        >
                          查看清单
                        </Button>
                      </Space>
                    )
                  })(),
                },
              ]}
            />
          </>
        )}
        <h3>预检查</h3>
        {detail?.precheck ? (
          <>
            <Descriptions
              bordered
              size="small"
              column={3}
              items={[
                {
                  key: 'status',
                  label: '结果',
                  children: (
                    <Space>
                      <Tag color={detail.precheck.status === 'PASSED' ? 'success' : 'error'}>
                        {detail.precheck.status}
                      </Tag>
                      {precheckWarningCount(detail.precheck) > 0 && (
                        <Tag color="warning">{precheckWarningCount(detail.precheck)} 项风险提示</Tag>
                      )}
                    </Space>
                  ),
                },
                { key: 'checkedAt', label: '检查时间', children: timeText(detail.precheck.checkedAt) },
                { key: 'validUntil', label: '有效期至', children: timeText(detail.precheck.validUntil) },
              ]}
            />
            <Table
              rowKey="name"
              size="small"
              pagination={false}
              style={{ marginTop: 12 }}
              dataSource={precheckChecks(detail.precheck)}
              columns={[
                { title: '检查项', dataIndex: 'name', width: 210 },
                {
                  title: '结果',
                  dataIndex: 'status',
                  width: 100,
                  render: (value) => <Tag color={value === 'PASSED' ? 'success' : value === 'WARNING' ? 'warning' : 'error'}>{value}</Tag>,
                },
                { title: '说明', render: (_, row) => <PrecheckCheckNote row={row} /> },
              ]}
            />
          </>
        ) : <div className="muted">尚未执行预检查</div>}

        <h3 className="sync-live-heading">
          全量同步进度
          {fullProgressFlash > 0 && detail?.fullProgress?.length > 0 && (
            <span key={`full-${fullProgressFlash}`} className="sync-update-pulse" aria-label="全量同步进度已更新" />
          )}
        </h3>
        {detail?.fullProgress?.length > 0 ? (() => {
          const channels = detail.fullProgress.filter((item) => item.lane === -1)
          const lanes = detail.fullProgress.filter((item) => item.lane >= 0)
          const overall = channels.length === 0
            ? 0
            : Math.round(channels.reduce((sum, item) => sum + fullPercent(item), 0) / channels.length)
          const failed = channels.some((item) => item.status === 'FAILED')
          const completed = channels.length > 0 && channels.every((item) => item.status === 'COMPLETED')
          const splitKeys = channels.reduce((sum, item) => sum + (item.splitKeys || 0), 0)
          const splitBytes = channels.reduce((sum, item) => sum + (item.splitBytes || 0), 0)
          const splitSkippedKeys = channels.reduce((sum, item) => sum + (item.splitSkippedKeys || 0), 0)
          const splitSkippedBytes = channels.reduce((sum, item) => sum + (item.splitSkippedBytes || 0), 0)
          return (
            <div
              key={`full-progress-${fullProgressFlash}`}
              className={`sync-live-panel ${fullProgressFlash > 0 ? 'sync-live-panel-updated' : ''}`}
            >
              <Descriptions
                bordered
                size="small"
                column={3}
                items={[
                  {
                    key: 'overall',
                    label: <TipLabel label="总体进度" tip="接收 RDB 占前 30%，解析占 20%，并发 RESTORE 写入占后 50%；多源通道取平均值。" />,
                    children: (
                      <Progress
                        percent={overall}
                        size="small"
                        status={failed ? 'exception' : completed ? 'success' : 'active'}
                      />
                    ),
                  },
                  { key: 'channels', label: '源通道数', children: channels.length },
                  {
                    key: 'applied',
                    label: '已写入 Key',
                    children: channels.reduce((sum, item) => sum + item.appliedKeys, 0),
                  },
                  ...(splitKeys > 0 || splitSkippedKeys > 0 ? [{
                    key: 'split',
                    label: <TipLabel label="拆分大 Key" tip="超过拆分阈值的集合类 key 按元素级重建的个数与 wire 大小汇总（独立于已解析/已写入 Key 计数）；跳过 = 超硬上限或类型不支持，目标端缺这些数据。" />,
                    span: 3,
                    children: `${splitKeys} 个 / ${bytesLabel(splitBytes)}${splitSkippedKeys > 0 ? `（跳过 ${splitSkippedKeys} 个 / ${bytesLabel(splitSkippedBytes)}）` : ''}`,
                  }] : []),
                ]}
              />
              <Table
                style={{ marginTop: 12 }}
                rowKey="channelId"
                size="small"
                pagination={false}
                dataSource={channels}
                columns={[
                  { title: '源通道', dataIndex: 'channelId' },
                  {
                    title: '阶段',
                    render: (_, row) => (
                      <Tag color={row.status === 'FAILED' ? 'error' : row.status === 'COMPLETED' ? 'success' : 'processing'}>
                        {fullStageMeta[row.stage] || row.stage}
                      </Tag>
                    ),
                  },
                  {
                    title: <TipLabel label="通道进度" tip="固定长度 RDB 显示接收字节进度；解析完成后根据 RESTORE Key 数显示写入进度。" />,
                    width: 190,
                    render: (_, row) => <Progress percent={fullPercent(row)} size="small" />,
                  },
                  {
                    title: 'RDB 接收',
                    render: (_, row) => `${bytesLabel(row.receivedBytes)} / ${bytesLabel(row.totalBytes)}`,
                  },
                  { title: '已解析 Key', dataIndex: 'parsedKeys' },
                  {
                    title: '已写入 Key',
                    render: (_, row) => `${row.appliedKeys}${row.totalKeys == null ? '' : ` / ${row.totalKeys}`}`,
                  },
                  {
                    title: <TipLabel label="拆分大 Key" tip="本通道按元素级重建的大 key 个数与 wire 大小；跳过 = 超硬上限或类型不支持。" />,
                    render: (_, row) => (row.splitKeys > 0 || row.splitSkippedKeys > 0)
                      ? `${row.splitKeys} 个 / ${bytesLabel(row.splitBytes || 0)}${row.splitSkippedKeys > 0 ? `，跳过 ${row.splitSkippedKeys} 个 / ${bytesLabel(row.splitSkippedBytes || 0)}` : ''}`
                      : '0 个',
                  },
                  { title: '更新时间', dataIndex: 'updatedAt', render: timeText },
                ]}
              />
              {lanes.length > 0 && (
                <>
                  <h4>RESTORE 并发 Lane</h4>
                  <Table
                    rowKey={(row) => `${row.channelId}-${row.lane}`}
                    size="small"
                    pagination={false}
                    dataSource={lanes}
                    columns={[
                      { title: '源通道', dataIndex: 'channelId' },
                      { title: 'Lane', dataIndex: 'lane', render: (lane) => `Lane ${lane + 1}` },
                      { title: '已写入 Key', dataIndex: 'appliedKeys' },
                      { title: '写入数据量', dataIndex: 'appliedBytes', render: bytesLabel },
                      {
                        title: '状态',
                        dataIndex: 'status',
                        render: (status) => <Tag color={status === 'FAILED' ? 'error' : status === 'COMPLETED' ? 'success' : 'processing'}>{status}</Tag>,
                      },
                      { title: '更新时间', dataIndex: 'updatedAt', render: timeText },
                    ]}
                  />
                </>
              )}
            </div>
          )
        })() : <div className="muted">全量同步启动后显示 RDB 接收、解析和并发 RESTORE 进度</div>}

        {detail?.skippedKeys?.length > 0 && (() => {
          const skipRows = detail.skippedKeys
            .map((event) => ({ ...parseSplitSkip(event.message), id: event.id, createdAt: event.createdAt }))
            .filter((row) => row.key || row.fingerprint)
          return (
            <>
              <h3>跳过清单</h3>
              <Alert
                type="warning"
                showIcon
                message={`全量同步已跳过 ${skipRows.length} 个 key，目标端缺少这些数据`}
                description="超过拆分硬上限或类型不支持的大 key 会被跳过而不是拖垮任务；跳过即目标缺数据，请核对源端这些 key（必要时清理或改造后重建任务）再执行 FINISH。"
                style={{ marginBottom: 12 }}
              />
              <Table
                rowKey="id"
                size="small"
                pagination={{ pageSize: 20, showTotal: (total) => `共 ${total} 条` }}
                dataSource={skipRows}
                columns={[
                  { title: '时间', dataIndex: 'createdAt', render: timeText },
                  { title: '类型', dataIndex: 'rdbType', render: rdbTypeName },
                  {
                    title: 'Key',
                    dataIndex: 'key',
                    render: (_, row) => (
                      <code style={{ wordBreak: 'break-all' }}>{skipKeyLabel(row)}</code>
                    ),
                  },
                  { title: '元素', dataIndex: 'elements', render: (_, row) => skipElementsLabel(row) },
                  { title: 'Payload', dataIndex: 'payloadBytes', render: (value) => skipBytes(value) },
                  {
                    title: '原因',
                    dataIndex: 'reason',
                    render: (value) => {
                      const [label, color] = skipReasonTag(value)
                      return <Tag color={color}>{label}</Tag>
                    },
                  },
                ]}
              />
            </>
          )
        })()}

        <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginTop: 16 }}>
          <h3 style={{ margin: 0 }}>运行实例</h3>
          {detail && ['FINISHED', 'CANCELLED', 'FAILED'].includes(detail.task.status) && (
            <Popconfirm
              title="清理该任务的残留 spool？"
              description="持有该任务 spool 目录的各台 worker 将在下一轮清扫（约 30 秒内）删除本地目录并释放磁盘。"
              okText="清理"
              cancelText="取消"
              onConfirm={() => runAction(detail.task, id => api.cleanupSyncTaskSpool(id),
                '清理请求已提交，各 worker 将在约 30 秒内删除该任务的 spool 目录')}
            >
              <Button size="small" danger>清理 spool</Button>
            </Popconfirm>
          )}
        </div>
        {detail?.runtime ? (
          <Descriptions
            bordered
            size="small"
            column={3}
            items={[
              { key: 'phase', label: '阶段', children: detail.runtime.phase },
              { key: 'owner', label: 'Worker / 机器 IP', children: renderWorker(detail.task.id) },
              {
                key: 'generation',
                label: <TipLabel label="租约 Generation" tip="Worker 从 MySQL 领取运行租约时递增的代次；代次越大表示接管越新。" />,
                children: detail.runtime.fencingGeneration,
              },
              {
                key: 'targetFence',
                label: <TipLabel label="目标 Fence" tip="已发布到目标 Redis 的写入代次。只有与该代次和运行实例一致的事务才能提交。" />,
                children: detail.runtime.targetFenceGeneration ?? '-',
              },
              {
                key: 'lease',
                label: <TipLabel label="租约至" tip="当前 Worker 在 MySQL 中的执行权截止时间；到期且未续租后允许新 Worker 接管。" />,
                children: timeText(detail.runtime.leaseUntil),
              },
              {
                key: 'heartbeat',
                label: <TipLabel label="Worker 心跳" tip="由 Sync Worker 在成功续租时写入，反映控制面最后一次确认该运行实例存活的时间。" />,
                children: timeText(detail.runtime.heartbeatAt),
              },
              {
                key: 'fenceAt',
                label: 'Fence 发布时间',
                children: timeText(detail.runtime.fencePublishedAt),
              },
              {
                key: 'recovery',
                label: <TipLabel label="恢复来源" tip="接管时优先使用本地加密 Spool；不可用时从目标 Checkpoint 发起 PSYNC。" />,
                children: detail.runtime.recoveryAction || '-',
              },
              {
                key: 'takeovers',
                label: '接管次数',
                children: detail.runtime.takeoverCount ?? 0,
              },
              {
                key: 'spool',
                label: <TipLabel label="Spool" tip="Worker 本地加密保存、已从源端接收但可能尚未应用到目标端的数据量。" />,
                children: `${(detail.runtime.spoolBytes / mib).toFixed(1)} MiB`,
              },
            ]}
          />
        ) : <div className="muted">当前没有运行实例</div>}

        <h3 className="sync-live-heading">
          同步通道
          {channelFlash > 0 && (
            <span key={channelFlash} className="sync-update-pulse" aria-label="同步通道数据已更新" />
          )}
        </h3>
        <div
          key={`channels-${channelFlash}`}
          className={`sync-live-panel ${channelFlash > 0 ? 'sync-live-panel-updated' : ''}`}
        >
          <Table
            rowKey="channelId"
            size="small"
            pagination={false}
            dataSource={detail?.channels || []}
            columns={[
              { title: '通道', dataIndex: 'channelId' },
              { title: '状态', dataIndex: 'status' },
              {
                title: <TipLabel label="Replication ID" tip="Redis 主节点复制流的唯一标识；主从切换或全量重同步时可能变化。" />,
                dataIndex: 'replicationId',
                ellipsis: true,
              },
              {
                title: <TipLabel label="接收 Offset" tip="Worker 已从源 Redis 持久化接收的复制流字节位置。" />,
                dataIndex: 'receivedOffset',
              },
              {
                title: <TipLabel label="应用 Offset" tip="已成功写入目标端并提交 checkpoint 的复制流字节位置。" />,
                dataIndex: 'appliedOffset',
              },
              {
                title: <TipLabel label="积压" tip="接收 Offset 减去应用 Offset，表示已接收但尚未落到目标端的字节数。" />,
                render: (_, row) => row.receivedOffset - row.appliedOffset,
              },
              {
                title: <TipLabel label="心跳" tip="该复制通道最后一次向平台报告存活状态的时间。" />,
                dataIndex: 'lastHeartbeatAt',
                render: timeText,
              },
            ]}
          />
        </div>

        <h3 className="sync-live-heading">
          最新指标
          {metricFlash > 0 && (
            <span key={metricFlash} className="sync-update-pulse" aria-label="同步指标已更新" />
          )}
        </h3>
        <div
          key={`metrics-${metricFlash}`}
          className={`sync-live-panel ${metricFlash > 0 ? 'sync-live-panel-updated' : ''}`}
        >
          {(() => {
            const pinned = detail && bandwidthLimitState(detail.task, detail.metrics, mode(detail.task.targetClusterId))
            if (!pinned) return null
            return (
              <Alert
                type="warning"
                showIcon
                style={{ marginBottom: 12 }}
                message="正在被带宽限速"
                description={`目标应用 ${pinned.appliedText} 已顶到任务限值 ${pinned.limitText}，而源吞吐 ${pinned.sourceText} 更高，Offset Gap 只会增长。在“同步参数”里调大带宽（必要时连同最大 ops/s），下一批生效。`}
              />
            )
          })()}
          {detail?.metrics?.[0] ? (
            <Descriptions
              bordered
              size="small"
              column={3}
              items={[
                {
                  key: 'rpo',
                  label: <TipLabel label="RPO" tip="Recovery Point Objective 的实时观测值，表示目标端相对源端的数据时间延迟。" />,
                  children: (detail.metrics[0].timestampLagSeconds ?? detail.metrics[0].estimatedLagSeconds) == null
                    ? '-'
                    : `${detail.metrics[0].timestampLagSeconds ?? detail.metrics[0].estimatedLagSeconds}s`,
                },
                {
                  key: 'gap',
                  label: <TipLabel label="Offset Gap" tip="源端已接收 Offset 与目标端已应用 Offset 的差值，单位为字节。" />,
                  children: detail.metrics[0].offsetGapBytes,
                },
                {
                  key: 'source',
                  label: <TipLabel label="源吞吐" tip="Worker 当前从源 Redis 接收复制流的速度。" />,
                  children: `${(detail.metrics[0].sourceBytesPerSecond / mib).toFixed(1)} MiB/s`,
                },
                {
                  key: 'target',
                  label: <TipLabel label="目标应用" tip="Worker 向目标 Redis 成功应用数据的速度。Cluster 的总吞吐可能超过单个 Master 的限值。" />,
                  children: `${(detail.metrics[0].targetApplyBytesPerSecond / mib).toFixed(1)} MiB/s`,
                },
                {
                  key: 'eta',
                  label: <TipLabel label="追平 ETA" tip="按当前净追赶速度估算清空 Offset Gap 还需多久；无法可靠估算时显示“-”。" />,
                  children: detail.metrics[0].catchUpEtaSeconds == null ? '-' : `${detail.metrics[0].catchUpEtaSeconds}s`,
                },
                {
                  key: 'collected',
                  label: <TipLabel label="采集时间" tip="本组指标在 Worker 侧完成计算并写入平台的时间。" />,
                  children: timeText(detail.metrics[0].collectedAt),
                },
              ]}
            />
          ) : <div className="muted">暂无运行指标</div>}
        </div>
        <h3>任务事件</h3>
        <Table
          rowKey="id"
          pagination={{
            current: eventPage,
            pageSize: eventPageSize,
            total: eventTotal,
            showSizeChanger: true,
            showTotal: (total) => `共 ${total} 条`,
            onChange: loadEventPage,
          }}
          dataSource={eventRows}
          columns={[
            { title: '时间', dataIndex: 'createdAt', render: timeText },
            { title: '原状态', dataIndex: 'fromStatus' },
            { title: '新状态', dataIndex: 'toStatus' },
            { title: '操作人', dataIndex:'operator',render:(value,row)=>actorLabel(value,row.operatorSnapshot) },
            { title: '说明', dataIndex: 'message' },
          ]}
        />
      </Drawer>
      <Modal
        title="同步命令能力清单"
        open={capabilitiesOpen}
        width={960}
        footer={null}
        styles={{ body: { maxHeight: '72vh', overflowY: 'auto', paddingRight: 8 } }}
        onCancel={() => setCapabilitiesOpen(false)}
      >
        <div className="sync-capability-toolbar">
          <div>
            <div className="sync-capability-context">{capabilityContext}</div>
            <Space wrap size={[6, 6]}>
              {Object.entries(capabilityCounts).map(([category, count]) => (
                <Tag
                  key={category}
                  color={capabilityMeta[category]?.[1]}
                  className="sync-capability-summary-tag"
                  onClick={() => setCapabilityCategory(
                    capabilityCategory === category ? undefined : category,
                  )}
                >
                  {capabilityMeta[category]?.[0] || category} {count}
                </Tag>
              ))}
            </Space>
          </div>
          <Select
            allowClear
            value={capabilityCategory}
            placeholder="筛选处理方式"
            style={{ width: 180 }}
            onChange={setCapabilityCategory}
            options={Object.entries(capabilityMeta).map(([value, meta]) => ({
              value,
              label: meta[0],
            }))}
          />
        </div>
        <Alert
          type="warning"
          showIcon
          message={`未知命令处理：${capabilities?.unknownCommandPolicy === 'BLOCK' ? '阻塞任务' : capabilities?.unknownCommandPolicy}`}
          description="源端 INFO commandstats 只能提供历史风险提示，真正进入复制流时仍以本任务的策略快照判定。"
          style={{ marginBottom: 16 }}
        />
        <Table
          rowKey="command"
          size="small"
          pagination={{
            pageSize: 15,
            showSizeChanger: false,
            showTotal: (total) => `共 ${total} 条`,
          }}
          dataSource={visibleCapabilities}
          columns={[
            { title: '命令', dataIndex: 'command', width: 150 },
            {
              title: '处理方式',
              dataIndex: 'category',
              width: 170,
              render: (value) => (
                <Tag color={capabilityMeta[value]?.[1]}>
                  {capabilityMeta[value]?.[0] || value}
                </Tag>
              ),
            },
            { title: '说明', dataIndex: 'reason' },
            {
              title: '可配置',
              dataIndex: 'configurable',
              width: 90,
              render: (value) => value ? '是' : '否',
            },
          ]}
        />
      </Modal>
    </>
  )
}
