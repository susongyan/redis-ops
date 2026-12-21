# ADR-043：去掉写向源端的 RPO 心跳，改用只读的复制偏移水位

- 状态：Accepted（2026-12-08 决策者要求去掉心跳；替代做法由实现者选定；实施中，落地记录见
  文末）
- 日期：2026-12-08
- 决策者：susongyan
- 关联契约：ADR-040 第 6 节（心跳写的形式与被拒后的处理，本文取代）、ADR-041（worker 自己的
  心跳被 7.x 源端改写成 `PXAT` 的经过）、ADR-039（任务事件与日志不带值）、`CONTRACT.md`
  契约 10（不变）
- 实施位置：拆分仓 `redis-ops-sync`（两个 runner、`CommandPlanner`、`TargetCommandSession`）；
  平台与前端不改

## 背景

增量阶段 worker 每秒向**源端**写一次心跳键：`SET __redis_ops_sync_hb__:<任务>:<通道> <毫秒
时间戳>`，紧接着 `PEXPIRE <同一个键> 60000`。这条写进入源端的复制流，worker 从流里读回它，
应用到目标端，取它的时间戳：指标的 `timestamp_lag_seconds`（页面上的 RPO）等于"现在 − 最近一个
已应用的心跳的时间"。集群任务每个通道在自己的锚点 slot 上各写一个键。

决策者 2026-12-08 要求去掉它。它本身有五个问题：

1. 同步工具改了源端的数据。键对业务可见（`SCAN`、`DBSIZE`、`INFO keyspace`、备份），源端每秒
   多一次写，复制流、worker 的 spool、目标端每秒每通道多一到两条命令，追平之后的空闲任务也
   一样。
2. 心跳写必须是一种各版本源端传播出去、各版本目标端都认的形式。7.x 源端把带过期时间的 `SET`
   改写成 `PXAT` 再传播，低于 6.2 的目标端拒绝，所有降级任务在全量之后 `BLOCKED`（ADR-041），
   2026-12-07 才改成 `SET` 加 `PEXPIRE`。以后每多支持一个源端版本都要重新核对一次。
3. 写失败要有规则。源端瞬时拒绝时不能让任务失败，所以 ADR-040 第 6 节定了一套推迟、重试、
   计数的规则，`SourceHeartbeat` 由此而来；永久类拒绝仍然让任务 `FAILED`：一个只为观测而发的
   写，能把一个数据链路完好的任务判死。
4. 量到的是上界。空闲链路上它是 0～2 秒，取决于心跳落在哪一批，看上去像有延迟。
5. 单机 runner 放行的心跳键名与会话实际写的键名不一致（前者没有花括号），单机任务的心跳一直
   被 `CommandPlanner` 当作内部键跳过，`timestamp_lag_seconds` 一直是空，只有追平那一刻强制
   写 0（ADR-040 落地记录里的遗留）。

## 决策

### 1. worker 不再向源端写任何东西

删除 `SourceHeartbeat`、`TargetCommandSession.writeHeartbeat`、两个 runner 里的心跳时间戳与
`BLOCKED_INVALID_HEARTBEAT`。增量阶段 worker 对源端只有复制连接上的 `PSYNC`、`REPLCONF` 和
空闲时的 `ACK`，与本文之前相同；全量阶段不变。

### 2. RPO 改为只读的复制偏移水位

复制读线程在原来写心跳的两个位置（每读到一条命令之后、空闲读超时的时候）各做一次水位读取，
至多每秒一次，走自己的一条连接，不受指标采样间隔配置的影响：

1. 向该通道的源端主节点发 `INFO replication`（套接字超时 3 秒），取 `master_replid` 与
   `master_repl_offset`，记下回复到达的时刻。只读，不进复制流，不占键空间。
2. 采样指标时（应用线程上）判断三条：水位不超过 3 秒；`master_replid` 等于该通道复制会话的
   `replicationId`；目标端已应用的偏移（`applied`）不小于 `master_repl_offset`。三条都成立，
   记 `rpo_seconds = 0`、`calculation_method = OFFSET_WATERMARK`、`confidence = HIGH`。

依据：`applied` 只增不减。采样时刻 `applied ≥ master_repl_offset`，说明源端在读取那一刻已经
传播出去的每一个字节都已在目标端生效，延迟是 0。这个 0 的准确时刻是读取那一刻，与采样相差
不超过 3 秒；读取之后源端新传播的写入不在它的范围内，窗口就是每秒一次的读取周期。

三条有一条不成立，`rpo_seconds` 为空，`calculation_method = OFFSET_THROUGHPUT`，
`confidence = MEDIUM`，`estimated_lag_seconds` 照旧按偏移差除以目标端吞吐给出；读到水位时，
偏移差取"已收到 − 已应用"与"`master_repl_offset` − 已应用"中较大的一个（后者含路上还没收到的
字节）。`offset_gap_bytes` 的含义不变，仍是"已收到 − 已应用"。

节点回答的不是主节点（`role` 不是 `master`）、没有 `master_repl_offset`、回复读不懂，都按"没有
水位"处理，不报 0。

### 3. 读不到水位不影响任务

打开连接失败、`INFO` 超时或被拒（`CLUSTERDOWN`、`LOADING`、ACL、连接断开），一律不抛出：关掉
连接，5 秒后再试，计数 `sync_source_watermark_failed_total`（tag `channel`），每通道每分钟至多
一条告警日志与一条任务事件 `SOURCE_OFFSET_WATERMARK_UNREADABLE error=<错误词或异常名>`。任务
状态、复制链路、租约都不受影响，指标退回 `OFFSET_THROUGHPUT`。

### 4. 留下的心跳键与流里的心跳命令

- 源端和目标端上旧版本 worker 写下的心跳键带 60 秒的过期时间，自己消失。目标端会话仍然把 `hb`
  当作保留键类型、按任务号认领：本任务的新一次启动照旧清理自己名下的这类键，别的任务的照旧算
  作外来键。
- 滚动升级期间，流里可能还有旧 worker 写下的心跳命令。`CommandPlanner` 不再区分"本任务的心
  跳"，所有 `__redis_ops_sync_` 前缀的键一律跳过，与原来跳过别的内部键相同。

### 5. 平台与前端不改

`sync_metric_snapshot` 的列不变，`calculation_method` 是自由文本（`VARCHAR(32)`）。追平那一刻的
状态迁移仍然带 `rpo_seconds = 0`（平台要求追平迁移必须带 RPO），此后每秒的采样按上面的规则
给出 0 或空。平台只在已废弃的 V3 切换入口 `startSwitchover` 里用 `verifyStableRpo` 检查最近三个
采样（5 秒内、间隔不超过 2.5 秒、`timestamp_lag_seconds` 非空且不超过目标 RPO）：空闲任务上
水位每秒读一次，满足这个检查。

## 后果

- 源端上不再有 worker 的写：键空间、复制流、spool、目标端都少了每秒每通道一到两条命令。worker
  的源端账号不再需要写的权限，需要 `INFO` 的权限。
- RPO 的含义变了。原来是一个随时间增长的上界（空闲时 0～2 秒）；现在是"3 秒内证明过是 0"才
  报 0，证明不了就报空并给出估算。暂停期间、有积压时、水位读不到的时候，页面上的 RPO 都是空。
- 与版本有关的心跳写规则（ADR-040 第 6 节的两段、ADR-041 里的心跳改写）随之作废。
- worker 多一条到源端的只读连接（每通道一条），每秒一次 `INFO replication`。
- 指标表里 `TIMESTAMP_WATERMARK` 不再出现，新旧值并存，按 `collected_at` 区分。

## 替代方案与取舍

- **保留心跳，只改单机 runner 的键名**：五个问题只解决第五个。
- **只按吞吐估算，不证明 0**：实现最简单，但空闲任务的 RPO 永远是估算值，已废弃的切换入口里
  `verifyStableRpo` 永远过不了，页面上的 RPO 从"0 秒"变成一个估算数字。
- **水位不新鲜时改报水位的年龄**（与原心跳相同的上界含义）：积压和暂停时估算已经给出数字；
  读失败时年龄只说明读失败持续了多久，不说明延迟，报空更诚实。
- **独立的采样线程**：多一个线程、多一处与读线程的并发；读线程本来就每秒醒一次，在它上面做最
  简单。
- **在复制连接上发 `INFO`**：复制连接在 `PSYNC` 之后只收命令，再发命令回复会混进复制流，不行。
- **用 `REPLCONF ACK` 推算**：`ACK` 的回复不带源端偏移，证明不了 0。

## 落地与验证

实施中。
