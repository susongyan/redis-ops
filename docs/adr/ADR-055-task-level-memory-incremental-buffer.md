# ADR-055：任务级可选的增量内存直通：追平之后增量命令只在内存里转接，不再落盘

- 状态：Accepted（2026-12-19；同日实现于 sync、platform 与前端，2026-12-20 提交；未部署、未打 tag；活体见
  "落地与验证"）
- 日期：2026-12-19
- 决策者：Redis Governance Platform
- 关联契约：ADR-048（ACK 规则，不改）、ADR-049 与 ADR-054（纯 spool 的增量路径，默认模式逐字节不变）、
  ADR-052（恢复续传探测；续传点的取法由本文从"spool 末尾"推广为"游标与 spool 末尾取大"）、ADR-053
  （接收时间索引：采样环保留，边车只在 spool 相写）、ADR-051（帧与事务上限，决定内存预算的超出量）、
  `../CONTRACT.md` 契约 10（任务级配置列的先例，本文照它新增契约 11）。涉及 `IncrementalInbox`、
  `MemoryInboxPool`、`MemoryInboxSettings`/`MemoryInboxConfig`、`MemoryBackpressure`、
  `ClusterSyncTaskRunner`、`StandaloneSyncTaskRunner`、`StandaloneSyncTaskRunnerFactory`、
  `SyncPrecheckExecutor`、`TargetCommandSession.configBytes`，platform 的
  `SyncTask`/`SyncMapper`/`SyncService`/`SyncController`/`AuditDetails`，前端 `SyncTasksPage` 与
  `syncBufferMode.js`。

## 背景

ADR-054 之后，增量命令的路径是：读线程从源端 PSYNC 收命令 → 写进 spool → 写线程用游标回放 → 写目标。
spool 在这条路径上做三件事，每一件都有代码在依赖：

1. **落盘即确认**。发给源端的 ACK 不超过 `max(spool 已落盘, 目标已应用, 命令流起点)`
   （`SourceReplicationSession.acknowledgeUpTo(spool, applied)`，ADR-048）。源端的 `WAIT` 在数据落到
   worker 磁盘时就能返回，不必等目标。
2. **重启与接管的续传点**。恢复时 PSYNC 的偏移取 spool 末尾（`continuationOffset`，ADR-052），所以源端
   backlog 只需要覆盖停机那一段，不需要覆盖还没应用到目标的积压。
3. **吸收积压**。PAUSE 只停写线程，读线程照常往 spool 里收（`paused` 只在写线程的循环里被检查）；限速
   低于源端速率、大 value 突发、目标抖动或主从切换，都靠 spool 把差值接住，上限是 spool 限额。

代价也在这条路径上：读线程每 MiB 的解码、CRC 和文件写，fdatasync，写线程回放时的一次重解码（CPU 与
分配约翻倍，ADR-054 的微基准），以及只为这条路径存在的 epoch 目录、段轮转、prune、接收时间边车和限额
背压。吞吐上没有损失（同一次微基准：纯 spool 对内存队列，小命令 0%、100 KB 0%、1 MiB −3…−5%）。

"非灾备场景不需要 spool"这句话对了一半。三件事里没有一件是灾备专有的：`WAIT` 的承诺、重启后少做一次
全量、限速时不压源端，任何场景都受益。但对**写线程跟得上源端**的任务——缓存迁移、双写切换、同机房
镜像——第 3 件事在稳态下用不上，第 2 件事只在重启那一刻用得上，第 1 件事这类场景反而希望更强（确认 =
目标已写）。所以问题不是"去掉 spool"，而是"跟上之后能不能不再写盘"。

能，前提是把边界说清楚：追赶期仍然要靠盘（全量的 RDB 本来就落盘，追赶期的积压量不该受内存预算约束）；
内存里的未应用命令随进程消失，重启后的缺口由源端 backlog 承担；持续追不上时内存相不会无限积压，也不
降级回 spool，而是停读、断开、重连，直到阻塞。

## 决策

- **任务级开关**：`sync_task.buffer_mode`，`SPOOL`（默认，即今天的行为）/ `MEMORY`。worker 级开关不够——
  同一个 worker 上灾备任务和缓存迁移任务的要求相反。
- **MEMORY 不是"从头到尾不落盘"，而是"追的时候用盘，跟上以后用内存"**：runner 每次启动都从 spool 相
  开始，积压（按复制流字节计）降到阈值以下那一刻切到内存相。进程内单向，**不降级回 spool**。全量阶段
  的代码路径逐字节不变。
- **内存池按任务一个，所有通道共用**；预算默认取 JVM 最大堆的 25%（线上 Xmx 6g，约 1.5 GiB），可由
  worker 级配置显式覆盖，不设任务级预算列。按驻留字节计量。
- **内存相的背压是停读，不是写盘**：池满 → 读线程停读；停满一定时间 → 主动断开源连接；占用降到一半 →
  从"已收到"PSYNC 重连；源端拒绝续传 → `BLOCKED_REQUIRES_FULL_RESYNC`（出口同今天的在线断链）。
- **续传点**：`max(目标游标, spool 末尾)`，两种模式共用。spool 相的结果与今天相同，内存相取游标。
- **ACK 规则不改**：内存相里 spool 不再增长，上界自然收敛到"目标已应用"。
- **精确一次的那一套全部不动**：fence、游标与业务命令同事务、重投无害、`ApplyPacer` 按批限速。
- 不新增 BLOCKED 原因码、状态或控制动作，契约 jar 不动；新增一列（手工 DDL V50）与 `CONTRACT.md`
  契约 11。
- 模式在**预检之前**可改，之后固定（设计 §1 的"可改窗口"）。

```
runner 构造（全新启动 / 恢复 / 跨机接管）
  └─ spool 相：与 ADR-054 逐字节相同（RDB 落盘、命令写 spool、写线程用游标回放）
        │  写线程：received − max(applied, handedThrough) ≤ 切换阈值（每通道 32 MiB）、事务外、不在收尾
        │        → 切换点 S = 此刻的 received；≤ S 的留在 spool，> S 的进池
        ▼
     内存相（进程内单向，不降级回 spool）：读线程 → 内存池（按任务一个，各通道共用）→ 写线程
        │  池占用 ≥ 预算 且事务外 ── 读线程停读 ── 停满 park（30 s）── 断开源连接
        │  占用 ≤ 预算一半 ── PSYNC(已收到) ── CONTINUE → 继续读
        │                                     └─ 被拒 → BLOCKED_REQUIRES_FULL_RESYNC
        ▼
     进程退出：池里未应用的命令丢弃；下次启动回到 spool 相，从 max(游标, spool 末尾) 续传
```

## 设计

### 1. 任务级开关怎么流转（三仓 + 一条手工 DDL）

- **DDL（V50，DBA 手工执行，契约 1 的顺序）**：
  `ALTER TABLE sync_task ADD COLUMN buffer_mode VARCHAR(16) NOT NULL DEFAULT 'SPOOL'
  COMMENT '增量缓冲方式:SPOOL 落盘 / MEMORY 内存直通(ADR-055);默认 SPOOL;预检通过后不可改,启动后固定;
  worker 每次构建 runner 时读取' AFTER incremental_apply_pipeline_size;`
  worker 对 `sync_task` 是表级授权，新列自动在授权范围内，不用改授权（同契约 10）。**DDL 必须先于 worker 升级**：
  worker 的 `WorkerSyncMapper.TASK_COLUMNS` 会选这一列，列不存在时任务加载整体失败。platform 和前端先后
  随意。新 worker 在老 platform 下只会看到默认值 SPOOL。老 worker 读到 MEMORY 任务会忽略这一列、按 spool
  跑——任务还没进过内存相时这是安全降级；进过之后被老 worker 接管，它会拿过期的 spool 末尾去 PSYNC 而阻塞
  （"后果"的回退约束）。所以 MEMORY 任务只应在 worker 全量升级之后开。
- **platform**：
  - `SyncTask` 加 `bufferMode`（规范构造器 34 个分量；原有 30 分量的旧构造器保留，默认 SPOOL 与默认策略），
    常量 `BUFFER_MODE_SPOOL`/`BUFFER_MODE_MEMORY`，`normalizeBufferMode`（null/空白 → SPOOL，trim 后大写，
    其余 fail-closed 抛 `IllegalArgumentException`，照 `resetMode` 的先例）。规范构造器多一个分量，所以
    `withStatus`/`withResetMode`/`withAssignedWorker` 与 `SyncService` 里每一处复制都由编译器逼着补上它——
    没有哪个状态迁移能把 MEMORY 任务悄悄写回 SPOOL。
  - `SyncMapper`：列清单、insert、update、`findExpiredRecoverableTasks` 的投影都带 `buffer_mode`。
    MyBatis 对多构造器的 record 按**列数与类型**挑构造器（`findUsableConstructorByArgTypes`），34 分量的
    规范构造器对 34 列的投影，30 分量的旧构造器不会被误用。
  - `SyncController`：`POST /api/v1/sync-tasks` 与 `PUT /api/v1/sync-tasks/{id}/limits` 的请求体加可选
    `bufferMode`，`@Pattern("SPOOL|MEMORY")`——HTTP 层只认精确的 `SPOOL`/`MEMORY`（与 `resetMode` 同一
    先例），服务层的 trim/大写归一化只是兜底。
  - `SyncService.create`：不传写 SPOOL。`SyncService.updateLimits`：null 保持现值；要改时只在
    **`full_sync_epoch == null` 且状态不是 CHECKING、READY** 时允许，否则 400——
    - 启动过（epoch 已分配）不可改：改模式等于换续传点的来源，v1 不做；
    - READY 不可改：READY 只能去 STARTING/CANCELLED，不能再预检，而内存直通任务的预检是按内存预算核对
      源端 backlog 的，给 SPOOL 做的报告对 MEMORY 什么也没说；
    - CHECKING 不可改：报告正在做。
    其余（CREATED，以及从未启动过的终态）可改。这条比草案的"启动后不可改"更严，是实施时补上的。
  - `AuditDetails.sync` 记"增量缓冲"。
- **worker**：`WorkerSyncTask` 加 `bufferMode()`（同样的 fail-closed 归一化）、`TASK_COLUMNS` 加列；
  `StandaloneSyncTaskRunnerFactory` 的 `usesMemory(task)` 决定是否给 runner 配内存相（SPOOL 任务的
  runner 里 `memoryPool` 为 null，`switchToMemoryIfNeeded` 直接返回，增量路径与 ADR-054 逐字节相同）。
  配置三项（`sync.engine`，都有默认值，`MemoryInboxConfig` 一处绑定、启动时打一行日志）：
  `memory-inbox-bytes`（每任务预算，默认 0 = 自动 = `Runtime.maxMemory()/4`，设了至少 1 MiB）、
  `memory-inbox-switch-bytes`（切到内存的积压阈值，每通道，默认 32 MiB）、`memory-inbox-park-ms`
  （停读多久断开源连接，默认 30 s，至少 1 s）；环境变量 `SYNC_ENGINE_MEMORY_INBOX_BYTES` /
  `_SWITCH_BYTES` / `_PARK_MS`。
- **前端**（`SyncTasksPage`，纯函数在 `syncBufferMode.js`）：建任务表单与"同步参数"弹窗各加单选
  "增量缓冲"（落盘 Spool / 内存直通），带一段说明；选内存直通时列出不适合的场景。弹窗里预检通过后单选
  置灰并说明原因，提交时不带该字段。详情页"增量缓冲"一栏显示模式，并从最新一页事件里读出各通道的
  内存缓冲状态（"内存缓冲已满，正在停读 / 已断开源连接"）；内存直通任务的 `BLOCKED_REQUIRES_FULL_RESYNC`
  提示后面追加直连模式的原因（原因码不变，按任务的模式拼文案）。
- 列名不要叫 `sync_mode`：`WorkerSyncTask.syncMode` 已经是任务的同步模式。

### 2. 两个相：spool 相 → 内存相

- 每个通道一个相标记（`IncrementalInbox.phase`），runner 构造时一律是 spool 相。spool 相就是 ADR-054 的
  路径，不动。
- **切换由写线程发起**（它知道积压），`IncrementalInbox.switchToMemory()` 持 inbox 锁判定：
  `received − max(applied, handedThrough) ≤ switch-bytes`、不在事务内、还在 spool 相；runner 另外要求不在
  finishing。切换点 `S`（`splitOffset`）= 此刻的 `received`。`S` 之前的命令都在 spool 里，之后的进池
  （`publish` 在锁内看相：spool 相照旧 `spool.append`，内存相 `pool.add(retainedBytes)`）；`next()` 在游标
  还没过 `S` 时继续读 spool，过了之后取池里的队列。两个来源按 offset 衔接，写线程看到的是同一条流，
  MULTI 在盘上、EXEC 在池里也不会乱。区间里有命令而队列里没有 → `BLOCKED_REQUIRES_FULL_RESYNC`
  （池被清掉的唯一途径是 `close`，所以这只会发生在交付出错时）。`drained()` 仍是
  "`max(handedThrough, applied) ≥ received`"。`close()` 把队列丢回池（记账归零）。
- 切换之后：prune 把 `S` 之前的段清掉（RDB 在全量应用完时就 `discardFullRdb`，磁盘上只剩元数据）；读
  线程的等待谓词从 spool 90% 换成池预算——读循环每一圈都看 `inbox.inMemoryPhase()`，所以正停在 spool
  90% 等待里的读线程在下一圈就离开那个等待；ACK 上界收敛到已应用（§5）；ADR-053 的采样环保留、边车
  停写（§6）；记一条事件 `INCREMENTAL_BUFFER_SWITCHED channel=… at=<S> lagBytes=… budgetBytes=…`。
- **不回退**（用户 2026-12-19 定：内存模式不降级到 spool）。内存相里源端持续快于写线程时，背压是停读
  （§3），不改写 spool。MEMORY 的意义就是稳态不写盘；回落会让"此刻是否在写盘"取决于负载、不可预期。
  追不上的任务应该留在 SPOOL（§7 的适用表）。
- 集群任务按通道独立切换，池共用。
- 用"积压降到阈值"而不是"追平"做条件：持续有写入的源端，`applied == received` 这个等式可能很久才成立
  一次，而此时积压其实只有几百条；按字节的阈值在追赶完成后几秒内就会满足。积压按**复制流的 offset
  字节**计（`received − max(applied, handedThrough)`），不是命令条数——池的预算是字节，两者同一个尺。
- 没有照草案把采样环抽成独立部件、交付分两个实现再加门面：相标记、切换点和队列直接加在
  `IncrementalInbox` 里，增量路径只有一条（`publish` 里多一个相判断，`next` 里多一个来源），改动的面
  比拆类小；ADR-053 的代码逐字节未动。

### 3. 内存池：预算、计量、背压

- **按任务一个池，所有通道共用**。spool 限额按通道均分是因为盘按段占；内存池只要一个共享计数器，热分片
  通道能用满整个预算——通道倾斜是常态，均分会让热通道在别的通道空着的时候停读。
- **按驻留字节计量**（`MemoryInboxPool.retainedBytes`）：`ReplicationCommand` 是
  `(name, List<byte[]>, startOffset, endOffset)`，紧凑构造器克隆参数，不保留编码副本；驻留 = 对象 + List
  + 各参数数组（含数组头、8 字节对齐），小命令约为编码字节的 2 倍、大 value 约 1.0–1.1 倍。publish 入账、
  take 出账，预算就是堆占用，不用再乘系数。
- **默认自动 = JVM 最大堆的 25%**（`Runtime.maxMemory()`，`MemoryInboxSettings.autoBudgetBytes()`），worker
  启动时解析一次、打进日志，切换事件里带预算；显式配置 `memory-inbox-bytes` 覆盖。线上容器是 8G、
  Xmx 6g：预算约 1.5 GiB。一个 worker 跑多个 MEMORY 任务时每个任务各占一份。（初稿写的 64 MiB/通道是按
  "一个 worker 挤多个任务"给的；任务独占容器时那个数没有道理。）
- **不给更多**：同一个堆里还有读线程解码的瞬时分配（约 3× 单条命令，128 MiB 的帧就是几百 MiB）、全量阶段
  的队列与在途 RESTORE、Spring/Lettuce/MyBatis 基线和 GC 余量；大 value 满池时要等并发标记才回收。要更高
  比例就显式配，并在活体里看 GC。
- **池满且在事务外 → 读线程停读**（每 100 ms 看一次，位置同 spool 90% 等待）。事务内不停，所以预算是软
  的：最多超出一个未闭合事务（`transaction-max-bytes`，默认 128 MiB）加一条超大命令。
- **读线程的背压是一个纯决策的状态机**（`MemoryBackpressure.step`，每通道一个，只在读线程上跑）：

  | 读线程的状态 | 池 | 决定 |
  |---|---|---|
  | 已停读（连接已断）且 finishing | — | END：读线程退出，不再重连，读到的以停读那一刻为止 |
  | 已停读 | 占用 ≤ 预算一半 | MAKE_LINK：`PSYNC <replId> received`，继续读 |
  | 已停读 | 占用 > 一半 | WAIT |
  | 在读 | 未满，或在事务内 | READ（停读计时清零） |
  | 在读 | 满，finishing | WAIT：收尾期间永不断链 |
  | 在读 | 满，第一次看到 | STALLED：记一条事件，WAIT |
  | 在读 | 满，停满 `park-ms` | DROP_LINK：断开源连接，计时清零 |

  "占用高于一半时不重连"：这时连上也读不进。断开状态用独立的标记（`sourceParked`），不能借用
  `source == null`（读循环把它当作收尾退出）。
- **停读满 `park-ms` → 主动断开源连接**。不断的话是源端替我们缓存：超过 `client-output-buffer-limit`
  的软限（Redis 默认 `slave 256mb 64mb 60`，即超过 64 MB 起 60 s）或硬限（256 MB，立即）再把我们踢掉；
  源端写得快时硬限先到，变成十几秒一轮的重连循环。断开之后源端只为我们的连接积累 backlog，不额外占
  内存。默认 30 s 也小于源端的 `repl-timeout`（默认 60 s）。
- **重连被拒** → `BLOCKED_REQUIRES_FULL_RESYNC`，消息带 `bufferMode=MEMORY`、已收到 offset 与缺口字节数
  （能读到源端水位时）。无论是我们主动断开还是源端先断，规则相同。
- **FINISH**：读线程已停读时看到 finishing 就退出，不再为一次 FINISH 去碰一个可能已经够不着的 backlog；
  还在读时看到 finishing 而池满，就一直等、永不断链，写线程 `applied ≥ received` 的完整性检查不变。
  收尾期间池里的内容是"源输入的余下部分"，写线程照常取完。
- PAUSE 不做特殊处理：暂停就是写线程停，池先吸收，满了走上面的停读、断开；RESUME 之后要重连，源端
  backlog 必须覆盖"最后一次读取 → 重连"之间的写入。短暂停（池装得下）不付任何代价——预算大了之后，
  1.5 GiB 在 20 MiB/s 下就是 75 s。
- 优雅停机的 `drain` 仍受 `shutdown-drain-ms`（默认 10 s）约束，排不完的池内容丢给源端 backlog。
- 停读、断开、重连各记一条事件（每通道每 60 秒至多一条）：`MEMORY_BUFFER_STALLED channel=…`、
  `MEMORY_BUFFER_DISCONNECTED channel=…`、`MEMORY_BUFFER_RECONNECTED channel=…`，正文写预算、offset 与
  原因；前端按通道读最新一条。

### 4. 重启与接管的续传点

- 今天的规则（ADR-052）是 `durableEnd ≥ 0 ? durableEnd : 游标`。内存相里 spool 末尾停在切换点 `S`
  （早已应用）或者没有命令记录（−1），拿它去 PSYNC，只要重启后源端已经写过东西就会被拒；有游标的分支
  于是变成 `BLOCKED_REQUIRES_FULL_RESYNC`。
- 改成 `continuation = durableEnd ≥ 0 ? max(游标偏移, durableEnd) : 游标`，两个 runner 的
  `continuationOffset` 同改，两种模式共用。spool 相里 spool 末尾不小于游标，结果与今天相同；内存相里
  取游标。
- 重启后的缺口 = 停机时长 × 源端写入速率 + 池里丢掉的未应用命令，全部由源端 `repl-backlog-size`
  承担。稳态下池几乎是空的，多出来的只是重启那一刻的积压（最多一个预算）。装得下 → 续传；装不下 →
  有游标 `BLOCKED_REQUIRES_FULL_RESYNC`（重开全量），无游标按 ADR-052 的开关自动重做全量。Redis 默认的
  backlog 是 1 MB，对持续有写入的源端几乎等于"一重启就阻塞"。
- 跨机接管同上。全量中途接管仍然走 `SPOOL_METADATA_MISSING` 重做全量（RDB 在原机器上）。
- 重启后从 backlog 重发的命令先进 spool 相，积压小的话第一次判定就切到内存相。

### 5. ACK

`SourceReplicationSession` 的规则不动：`safeEnd = min(limit, max(max(durableEnd, applied), streamBaseOffset))`。
内存相里 `durableEnd` 不再增长、小于 `applied`，上界自动变成目标已应用的 offset。语义比 spool 相更强：
源端 `WAIT` 返回时数据已经在目标上。offset 不前进时 ACK 心跳照发（每条读到的命令都会触发一次
`acknowledge`），不会因为 offset 不动而被源端断链。

### 6. ADR-053（相对 TTL 改写）

- 采样环与交付方式无关，内存相照常采样、按已应用 offset 修剪；`receive-times.bin` 的定时快照只在
  spool 相写（`snapshot()` 看相），切换时停掉。
- 关闭时的那一份最终快照保留，不论哪个相（草案写的是内存相关闭时不再写）：runner 可能在 spool 相里
  停机而边车还有没钉住的样本；内存相关闭时写的也只是 spool 相留下的那一段，代价是一次写。
- 重启后从 backlog 重发的命令按重新收到的时刻改写相对 TTL：目标端的键比源端多活一段（停机时长，加上
  重启前池里的积压时长）。spool 相有边车所以没有这一段。这是内存相的固有代价；"停机期间源端写的键"
  今天已经如此。

### 7. 预检与界面

- 预检（worker 的 `SyncPrecheckExecutor`）对 MEMORY 任务加一项 `SOURCE_REPLICATION_BUFFER`：读每个源主
  节点的 `CONFIG GET repl-backlog-size`（`TargetCommandSession.configBytes`，10 秒连接超时；集群逐主
  节点、单机/哨兵取主），取最小值与内存预算比：小于预算 → WARNING，说明里写预算与建议（调大
  `repl-backlog-size` 或留在 SPOOL）；否则 PASSED，仍提醒它要覆盖重启或长暂停期间的写入。读不到的节点
  按 Redis 默认 1 MB 计（"n node(s) unreadable, assumed the Redis default 1MB"），源节点列不出来则
  `min=unknown`（`SOURCE_CONNECTION` 另报）。没有采样写入速率估算"能覆盖多少秒"：v1 只跟预算比，
  估算留给以后。
- `WORKER_SPOOL_STORAGE` 不变：全量阶段仍然要盘。
- `sync_runtime.spool_bytes` 语义不变（磁盘占用），内存相里趋近于 0；池占用就是通道表里已有的积压字节
  （已收到 − 已应用），不新增列。当前相也不出列：切换有事件，前端不猜。
- 表单说明写明适用与不适用的场景（前端选内存直通时显示右列）：

| 适合 MEMORY | 不适合，留在 SPOOL |
|---|---|
| 写入平稳，写线程跟得上源端 | 限速低于源端速率（迁移中要压源端） |
| 暂停很短，或者源端 backlog 足够大 | 目标侧长时间维护（暂停以分钟计） |
| 源端 `repl-backlog-size` 按"预期最长停机 × 写入速率"配过 | 大 value 突发、源端 backlog 很小又改不了 |

## 后果

**得到的**

- 稳态零落盘：读线程不再做 CRC、文件写和 fdatasync，写线程不再回放重解码（CPU 与分配约减半）；磁盘只在
  全量和追赶期被占用；段轮转、prune、限额背压、接收时间边车在稳态都不参与。
- ACK 语义更强（确认 = 目标已写）。
- 默认模式逐字节不变：`SPOOL` 任务的行为、事件、指标、spool 格式都与 ADR-054 相同；新 worker 与老
  worker 可以混部（MEMORY 任务除外，见"回退约束"）。

**失去的与边界**

- **吞吐不变**。瓶颈在写目标，不在盘，不要指望变快。
- **续传依赖源端 backlog**：重启、长暂停、停读断开之后的重连都要求 backlog 覆盖缺口，装不下就是
  `BLOCKED_REQUIRES_FULL_RESYNC`。源端 `repl-backlog-size` 要按"预期最长停机 × 写入速率 + 一个预算"来配，
  这是一条生产配置，得单独评估。
- **持续追不上会阻塞**：限速低于源端速率、长时间突发、目标长时间变慢，在 spool 相被盘接住，在内存相是
  停读—断开—重连的循环，缺口一轮比一轮大，直到被拒。这是"不降级到 spool"的直接代价；预算大了只是让
  它来得更晚。
- **堆**：默认预算是堆的 25%（Xmx 6g 约 1.5 GiB），再加一个事务上限和解码的瞬时分配。显式调大预算
  或一个 worker 跑多个 MEMORY 任务时要相应加堆。
- 相对 TTL 在重启后有偏移（§6）。
- 两个 runner 的启动、恢复、PAUSE、FINISH 路径各多一个分支，测试面变大。
- **回退有约束**：跑过内存相任务的 worker 不能直接回退到旧 jar，MEMORY 任务也不能在混部期间被旧 worker
  接管——旧 jar 的续传点取 spool 末尾，对内存相任务是过期偏移，重启会被源端拒绝而阻塞。要回退，先把这些
  任务 FINISH/CANCEL，或者接受重开全量。

## 没选的做法

1. **全程不落盘（全量阶段也走内存）**：RDB 应用期间源端的写入只能靠源端的输出缓冲接（软限 64 MB /
   60 s），繁忙的源端做不完全量；RDB 落盘也是全量阶段断点的基础。
2. **全量直通（RDB 不落盘、边收边 RESTORE）**：另一个项目，有自己的内存上限和源端缓冲问题，和本文无关。
3. **池满回落 spool（spool 相 ⇄ 内存相两态）**：12-19 的中间稿，机制上可行（两个不相交的 offset 区间按序
   交付，读线程不停读）。用户定"内存模式不要降级到 spool"：MEMORY 的意义就是稳态不写盘，回落会让"此刻
   是否在写盘"取决于负载、不可预期；追不上的任务留在 SPOOL。
4. **ADR-049 的两态协议**：那是队列在 spool 前面做预读、每条命令照旧落盘、满了清空重放，靠"队列是流的
   连续窗口"这个不变量维持正确，溢出/恢复要翻转上报；和本文的"按 offset 切换点分相"不是一回事。
5. **worker 级开关**：零 DDL，但不能按任务选。
6. **tmpfs 上的 data-dir**：零代码去掉磁盘 I/O，小限额也不再冻住读线程（99af2be）。但续传点仍是 spool
   末尾（重启即丢）、重解码和 CRC 照旧、RDB 占内存、内存限额要按 spool 上限留。只想要"不写盘"而不在乎
   CPU 和续传语义时，这是最快的办法。
7. **内存相收到即 ACK**：崩溃会丢已确认的数据，违背 ADR-048 的承诺。
8. **任务级预算列（像 `spool_limit_bytes` 那样加一列）**：预算只决定"多久才停读"，worker 级配置加自动
   默认够用；真要按任务调再说。
9. **把采样环抽成独立部件、交付分两个实现再加门面**：草案里的拆法；实施时发现相标记、切换点和队列加在
   `IncrementalInbox` 一处更小，ADR-053 的代码不必挪。
10. **预检里采样写入速率、估算 backlog 能覆盖多少秒停机**：v1 只拿 `repl-backlog-size` 与预算比。

## 已定（原"待定"，2026-12-19）

1. 列名 `buffer_mode`，取值 `SPOOL` / `MEMORY`，V50 手工 DDL。
2. 预算：默认自动 = JVM 最大堆的 25%/任务，线上 Xmx 6g ≈ 1.5 GiB；worker 级配置可覆盖；不加任务级列。
3. 预检之前可改（`full_sync_epoch` 为空且状态不是 CHECKING/READY），之后固定；PAUSED 时也不切换。
4. 预检的 backlog 检查是 WARNING。

## 落地与验证

- 顺序：DDL（DBA）→ worker → platform → 前端 → 文档（本篇、ADR 索引、ADR-052/054 的修订行、
  `sync-design-analysis.md`、`CONTRACT.md` 契约 11）。代码已在三仓实现（2026-12-19）并提交（2026-12-20），**未部署、
  未打 tag**。
- worker 单测（`mvn -o test -DREDIS_SYNC_IT=false -DREDIS_SYNC_CLUSTER_IT=false`：sync-protocol 198、
  sync-service 616 跑 131 跳过，全绿；spotless 无过滤 check 绿）：
  `IncrementalInboxTest` 的 ADR-055 组 11 条（切换点两侧按流序交付、跨切换点的事务批是 spool 的、
  队列里的命令沿用 spool 的批规则、按池记账并在交付时释放、任务内各通道共用一个池、内存相的 `drained`、
  发布了而队列没有是洞不是安静、关闭把队列丢回池、边车只在 spool 相写而关闭时从任一相钉住、没有池不切、
  事务内不切）；`MemoryBackpressureTest` 6 条（停读—断开—重连、finishing 永不断链、已停读且 finishing
  即结束、一半预算才重连、每次停读从自己第一次看到起计）；`MemoryInboxPoolTest`（满/一半/驻留字节）；
  `SyncPrecheckReplicationBufferTest` 5 条（MEMORY 任务才有、最小值低于预算 WARNING、读不到的节点按
  1 MB 计、源节点列不出来 unknown、SPOOL 任务没有这一项）；`WorkerSyncTaskTest` +3（默认 SPOOL、
  大小写不敏感、未知值 fail-closed）；`WorkerMyBatisSyncRepositoryTest`（列读写）；
  `StandaloneSyncTaskRunnerFactoryTest`（MEMORY 任务拿到默认设置、SPOOL 任务没有池）。
- platform（`mvn -o test`：domain 31、application 165、infrastructure 56（跳过 3）、bootstrap 34，全绿；
  spotless 绿）：`SyncServiceTest` +3（创建默认 SPOOL、`memory` 归一化为 MEMORY、`DISK` 拒绝；
  只在预检之前可改——CHECKING/READY/已启动都 400 且不写；运行中的 MEMORY 任务改限速、走状态迁移都
  保持 MEMORY）；`SyncBufferModeHttpTest`（`DISK`/`memory`/空串在进服务之前就 400；`MEMORY`/`SPOOL`
  原样到达 `create`/`updateLimits`）。
- 前端：`syncBufferMode.test.js` 5 条（`node --test src/*.test.js` 93 条全绿）；`SyncTasksPage.jsx` 与
  `syncBufferMode.js` 过 rolldown transform。**没有起浏览器跑过**。
- **活体未做**（发版前在私有端口的临时实例上做）：① 追平后切换，稳态下 spool 目录没有命令段；② kill -9
  后从游标续传（backlog 足够），dbsize 与语义比对一致；③ backlog 不足 → `BLOCKED_REQUIRES_FULL_RESYNC`；
  ④ 超过预算的 PAUSE → RESUME 后重连续传；⑤ 限速低于源端 → 停读/断开/重连循环，不丢不重；⑥ Xmx 6g、
  默认预算下的堆峰值与 GC（含 50 MiB 大 value）；⑦ 内存相的 PTTL 精度与重启后的偏移量；⑧ 集群三通道
  共用池、热分片倾斜；⑨ 与 SPOOL 模式的吞吐和 CPU 对比。
