# ADR-043：去掉写向源端的 RPO 心跳，改用只读的复制偏移水位

- 状态：Accepted（2026-12-08 决策者要求去掉心跳；替代做法由实现者选定；已实现，落地记录见
  文末）
- 日期：2026-12-08
- 决策者：susongyan
- 关联契约：ADR-040 第 6 节（心跳写的形式与被拒后的处理，本文取代）、ADR-041（worker 自己的
  心跳被 7.x 源端改写成 `PXAT` 的经过）、ADR-039（任务事件与日志不带值）、`CONTRACT.md`
  契约 10（不变）
- 实施位置：拆分仓 `redis-ops-sync`（两个 runner、`CommandPlanner`、`TargetCommandSession`、
  `WorkerSyncExecutionPort.updateTaskRpo`）；平台与前端不改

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

任务上的 `last_rpo_seconds`（列表与详情头部的 RPO）同样跟着采样走。状态迁移只在带 RPO 时才改它
（SQL 里是 `COALESCE`），追平那一刻写下的 0 会一直留在任务上：有积压、水位读不到、暂停期间，
采样和详情面板已经是空，列表上仍是 0 秒；平台的故障切换预检快照取正向任务里最小的
`lastRpoSeconds`，一个过期的 0 会被当成达标。现在每次采样把结论写回这一列（一条不带状态、不带
版本的 `UPDATE`，0 或空），它等于最新一条采样的结论。

暂停期间采样不停：应用线程不应用命令，读线程、水位读取和采样照常。源端没有新写入时 RPO 仍是 0
（目标端确实是最新的）；源端一有新写入，偏移差开始增长，RPO 变空，`target_apply_bytes_per_second`
为 0，估算是空。空闲源端上让偏移前进的是复制流里的周期 `PING`（`repl-ping-replica-period`，默认
10 秒），所以暂停后至多 10 秒 RPO 也是空。

应用线程在暂停期间停在两处之一：循环顶部的暂停分支，或者拿着刚出队的一批在等应用许可（暂停落下
时它正在队列上等，之后 250 毫秒内到达的命令仍会被它取出）。只在循环顶部采样时，后一种情况整个
暂停期间一条采样都没有。两处走同一轮动作：先补写推迟的 cursor（取消前的排空要等它），再采样。

## 后果

- 源端上不再有 worker 的写：键空间、复制流、spool、目标端都少了每秒每通道一到两条命令。worker
  的源端账号不再需要写的权限，需要 `INFO` 的权限。
- RPO 的含义变了。原来是一个随时间增长的上界（空闲时 0～2 秒）；现在是"3 秒内证明过是 0"才
  报 0，证明不了就报空并给出估算。有积压时、水位读不到的时候，采样和页面上的 RPO 都是空；暂停
  期间从源端的下一条写入（或下一个周期 `PING`）起也是空。
- 与版本有关的心跳写规则（ADR-040 第 6 节的两段、ADR-041 里的心跳改写）随之作废。
- worker 多一条到源端的只读连接（每通道一条），每秒一次 `INFO replication`。
- 指标表里 `TIMESTAMP_WATERMARK` 不再出现，新旧值并存，按 `collected_at` 区分。
- 暂停的任务每秒每通道仍然写一行指标（与运行中的空闲任务相同）；任务行每秒多一次按主键的
  `UPDATE`，值不变时数据库不写。
- 平台编辑任务（改限速等）时整行写回 `last_rpo_seconds`，可能把刚清空的值写回旧值，下一次采样
  （1 秒内）纠正；暂停期间采样不停，所以也会纠正。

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
- **只在暂停的状态迁移上清空任务上的 RPO**（暂停时采样停着）：积压和水位读不到时过期的 0 还
  在；暂停的头几秒目标端确实是最新的，0 才是对的值。让采样在暂停期间继续，三件事一起解决。
- **只在结论变化时才写任务行**：少写，但平台整行写回任务时带错的旧值要等到下一次变化才纠正；
  每秒写一次，值不变时数据库不写，代价可以忽略。

## 落地与验证

拆分仓 `redis-ops-sync` 的 `feature/develop`（2026-12-08）：先有本文，再逐步落地，每步一个提交。

- `c48101a`：本文与目录索引，ADR-040、ADR-041 里指向本文的说明。
- `340a7c0`：`CommandPlanner` 不再区分"本任务的心跳"，`__redis_ops_sync_` 前缀的键一律跳过
  （第 4 节）。
- `7c4ddf9`：`TargetCommandSession.replicationOffset()`（只读连接上的 `INFO replication`）与
  `SourceOffsetWatermark`（第 2、3 节）；`SourceOffsetWatermarkTest` 12 个。
- `87e55fa`：两个 runner 的心跳换成水位，删除 `SourceHeartbeat`、`writeHeartbeat` 与
  `BLOCKED_INVALID_HEARTBEAT`。`live` 标志在全量数据落到目标端之后才置位（在那之前 `applied`
  等于全量的起点，会被当成已经追平）；集群通道重连之后 `watermark.reset()`，被别的线程打断的
  读取不算源端的失败。用例里断言恢复之后的空闲链路只多两条连接：`PSYNC` 一条，水位一条。
- `e39a1b4`：`ClusterRestoreNodeBatchRedisTest` 一条既有用例写错的负载长度与尾部版本。与本文
  无关，是全量 `verify` 抓出来的。
- `5404ea1`：任务上的 `last_rpo_seconds` 跟随采样，暂停期间采样不停（第 5 节的后两段）。
- `5232002`、`01aaf2a`：ADR-040 第 3 节的修订——恢复时清掉追平标志。经平台验证时抓到的缺陷，
  见下文。
- 本提交：本节。`87e55fa` 的提交说明写 `SourceOffsetWatermarkTest` 13 个，实际是 12 个。

不开 IT 环境的单测（`01aaf2a`）：`sync-protocol` 159 个、`sync-service` 400 个（其中 110 个 IT
按前置条件跳过），没有失败与错误。带一次性实例 IT 的 `mvn verify`（同一个提交；IT 环境变量
全部指向一次性实例：7.0.10 集群 → 5.0.7 集群，7.0.10 单机 → 5.0.7 单机）：`sync-protocol`
159 个，`sync-service` 400 个、26 个按前置条件跳过（要 MySQL、ACL 或旧版 Lua 的专用实例、只认
5.0 源端的几条等，与 `87e55fa` 时相同），没有失败与错误，`BUILD SUCCESS`。

经平台的验证（本机 platform、worker 与 dev 库；源端集群是 7.0.10 三主，目标端集群是 5.0.7
三主，都是一次性实例；worker 以 `SYNC_ENGINE_LEASE_SECONDS=120` 启动，原因见文末）：

- 任务 69（`87e55fa` 的 jar）：追平之后 `rpo = 0`。暂停之后任务上的 RPO 一直是 0，采样也停了。
  前者是因为任务行上的 `last_rpo_seconds` 只在状态迁移时写（SQL 里是 `COALESCE`），追平那一刻
  写下的 0 没人再改；后者是因为应用线程拿着刚出队的一批停在等应用许可的地方（`jstack`：
  `waitForApplyPermission` ← `applyBatchWhenAllowed` ← `applyLive`），只有循环顶部的那一支采样。
  `5404ea1` 之后两处走同一轮动作。
- 任务 70（`5404ea1` 的 jar）：追平约 7 秒，42,205 个 `e2e:*` 键逐键 `DUMP` 加 `PTTL` 比对 0
  差异，目标端上 `e2e:*` 之外只有 cursor 与 fence 键。暂停期间源端写入 60 条：任务行上的 RPO
  3 秒内变空，采样照常；恢复后约 1 秒回到 `CAUGHT_UP`，RPO 回到 0。空闲时暂停：头 6 秒 RPO
  仍是 0，源端的周期 `PING` 到了之后变空（偏移差 14 字节），与第 5 节"至多 10 秒"一致。同一轮
  里发现恢复之后任务不回 `CAUGHT_UP`，见下一段。
- 任务 71（`01aaf2a` 的 jar）：追平约 8 秒，42,211 个键 0 差异，200 个计数器相同；目标端上
  `e2e:*` 之外只有三个 cursor 键和三个 fence 键。空闲暂停 16 秒后恢复，期间源端没有任何写入，
  1.2 秒回到 `CAUGHT_UP`，3 秒内 RPO 回到 0；暂停期间写入 50 条再恢复，1.1 秒回到 `CAUGHT_UP`，
  计数器相同。

恢复之后不回 `CAUGHT_UP`（已修）：协调器恢复任务时总是先把任务置为 `INCR_SYNCING`，再恢复
runner；runner 的追平标志在暂停与恢复之间一直为真，只含被跳过命令的批次（空闲源端每
`repl-ping-replica-period` 一条的 `PING`）又不改变它。于是任务一直停在 `INCR_SYNCING`，直到
源端的下一条真实写入（任务 70：7 分钟，一条 `INCR` 之后才回去）；单机 runner 在恢复时队列为空
的话停在 `PAUSED`，直到下一条命令。按代码看，集群 runner 上它原先被心跳盖住了：心跳键是要落到
目标端的命令，恢复后第一批就是含目标命令的批次，自然离开追平再报回来；去掉心跳之后空闲链路上
只剩被跳过的 `PING`，就露出来了。`01aaf2a` 让两个 runner 在恢复时先清掉追平标志，两个 runner
各有一条真实 Redis 用例，修复前确定失败（集群停在 `RESUMING`；单机停在 `PAUSED`，已收到等于
已应用）。写第一条用例时
试过"恢复时队列里留着一条命令"，那一种在修复之前就能自己回到 `CAUGHT_UP`（有命令要应用，
应用循环自然会重新报告），所以改成空闲的那一种，并把 `repl-ping-replica-period` 调大，免得
周期 `PING` 混进来。ADR-040 第 3 节有 2026-12-08 的修订。

验证环境里的两件事，与本文无关，记在这里备查：

- 本机时钟比 dev 库快约 36 秒。默认 30 秒的租约到了 worker 这里已经过期，`LeaseGuard` 让任务
  一起步就 `FAILED`（任务 68）；worker 以 `SYNC_ENGINE_LEASE_SECONDS=120` 启动绕过去。按数据库
  时钟算剩余租约更稳，没有改。
- 详情里的 `runtime.phase` 随采样刷新，状态已经是 `CAUGHT_UP` 时它还会晚一个采样周期，以状态
  为准；通道的 `appliedOffset` 同样晚一个周期。

未做与遗留：

- 水位读不到的路径（ACL 不给 `INFO`、`CLUSTERDOWN`、`LOADING`、连接断开）只有单测覆盖，没有
  在真实实例上制造过。
- 已废弃的 V3 切换入口里的 `verifyStableRpo` 没有实测。
- `BLOCKED`、`FAILED`、`CANCELLED` 的任务保留最后一次采样的 `last_rpo_seconds`（任务 69 到 71
  取消之后都是 0）：这一列的含义是"最近一次观测"，没有在状态迁移时清空。
