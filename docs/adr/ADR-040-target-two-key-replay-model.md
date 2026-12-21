# ADR-040：目标侧两键模型与不确定批次的重放语义

- 状态：Accepted（已实施，按五个提交落地：文档与错误分类表 → 会话原语与单机路径 → 集群路径 →
  空批次合并写 cursor 与接管终局 → 能力版本 3 与设计文档；2026-12-04 修订第 2 节：fence 发布被
  目标以瞬时类错误拒绝时退避重试、重试用尽阻塞而非失败；2026-12-04 修订第 5 节：续传遇源端同
  replId、同偏移的 FULLRESYNC 时丢弃 RDB 继续而非阻塞，部分重同步之后的空闲链路不再每秒重连；
  2026-12-05 修订第 5 节：续传遇源端同 replId、更大偏移的 FULLRESYNC 时按下一字节重新 PSYNC，
  不再阻塞；2026-12-07 修订第 5 节：diskless 全量之后按 100 ms 轮询补发 ACK，首批命令不再等一个
  读超时；2026-12-07 修订第 6 节：源端心跳改为 `SET` 加 `PEXPIRE`，被拒记录按批内条数说明其余命令
  是否生效；2026-12-08 [ADR-043](ADR-043-source-offset-watermark.md) 取消源端心跳，第 6 节里关于
  心跳的两段只作历史记录；2026-12-08 修订第 3 节：恢复时清掉追平标志，空闲任务恢复后重新报告
  追平；2026-12-10 [ADR-049](ADR-049-batch-pacing-and-spool-overflow.md) 修订第 5 节：队列满不再
  阻塞读循环，重试期间的积压留在 spool 里）
- 日期：2026-12-03（修订 2026-12-04、2026-12-05、2026-12-07、2026-12-08、2026-12-10）
- 决策者：susongyan
- 关联契约：ADR-002（目标 fence 的排斥边界，本文修订）、ADR-004（失败关闭，保持）、
  ADR-013（目标 fence 与 checkpoint 为数据写入的最终事实，保持）、ADR-025 / ADR-026
  （"未确认批次只能阻塞核实，不能自动重放非幂等命令"，本文修订）、ADR-039（任务事件可携带
  Redis Key 名）
- 实施位置：拆分仓 `redis-ops-sync` 先行落地；回归 monorepo 时本文搬到根 `docs/adr/`，并按
  附录清单修订文档

## 背景

Sync Worker 把源端复制流写入目标 Redis 时，每个增量批次都要在目标上确认。当前协议
（`batchConfirmationVersion = 2`，基线为 monorepo 的 `docs/sync-target-batch-confirmation.md`）
对每个 slot 的每个非空批次做三个事务：

1. prepare：`WATCH fence ckpt` / `GET fence` / `GET ckpt` / `MULTI` / `SET ckpt = pending-batch-v2:…` / `EXEC`
2. apply：`WATCH fence ckpt` / `GET fence` / `GET ckpt` / `MULTI` / N 条业务命令 / `EXEC`
3. confirm：`WATCH fence ckpt` / `GET fence` / `GET ckpt` / `MULTI` / `SET ckpt = 新 checkpoint` / `EXEC`

每个命令单独 flush，所以单机目标一个非空批次 18 次往返；集群目标按 slot 分组，每个 slot
各走一遍（新 slot 再加 6 次发布 fence），批次末尾再写一次锚点 cursor，合计
`S×18 + 6 (+ 6 × 新 slot)`——随机 key 的一批 100 条命令要碰近 100 个 slot，折合每条命令约 18 次往返。
保留键同样按 slot 落：`ckpt` 和 `fence` 各一把，一个跑完全量 keyspace 的通道各有 16384 把。

pending 标记的作用是：批次结果不确定（进程在 apply 和 confirm 之间挂掉、连接中断）时留下
证据，接管方读到即阻塞 `BLOCKED_TARGET_BATCH_UNCONFIRMED`，由人核实后决定重放还是重建。
实际运行中有三个事实削弱了这道人工关卡：

- 平台不提供"只推进 offset"或"跳过这一批"的操作，人工核实之后能做的只有恢复（= 从
  checkpoint 重放，和自动重放是同一件事）或 RESTART_FULL。
- 接管路径遇到 pending 时抛出的 `SyncBlockedException` 不会被恢复扫描转成 BLOCKED：任务
  状态不变、runtime 被释放，扫描每 2 秒重捡一次，每次把目标 fence 的 generation 推高一级。
- 目标端主从切换时标记本身可能没有复制到新主，接管方看不到标记，照样重放。

另一个早已成立的前提：源端在命令入队后立即 `REPLCONF ACK`，不等目标确认；持久性一直靠
加密 spool（ACK 之前落盘）加目标 checkpoint。因此"从 checkpoint 重放"本来就是批次与批次之间
崩溃的恢复模型，pending 只是把它扩展到了批次内部。

最后，18 次往返里有 15 次是因为每个命令单独 flush，`WATCH+GET+GET` 和 `MULTI+…+EXEC` 各自
合成一次 flush 即可消掉，与 pending 无关。真正要改的是集群的按 slot 分组和键的布局。

## 决策

### 1. 保留键布局：每 (任务, 通道) 两把键，都在锚点 slot

| 目标形态 | 键 | 说明 |
|---|---|---|
| 集群 | `__redis_ops_sync_fence__:{tag}:taskId:channel` | 锚点 slot，每次 runtime 领取发布一次 |
| 集群 | `__redis_ops_sync_cursor__:{tag}:taskId:channel` | 锚点 slot，每批写一次 |
| 单机（含集群源→单机目标） | `__redis_ops_sync_fence__:{taskId}:channel` | 键名不变 |
| 单机 | `__redis_ops_sync_ckpt__:{taskId}:channel` | 键名不变，即 cursor |

值格式不变：fence 仍是 `v1|epoch|generation|runtimeId|workerId|publishedAt`，cursor 仍是
`TargetCheckpoint` 的 TAB 分隔记录。不再写按 slot 的 `ckpt`/`fence`，不再存在 pending 值。
`hb`（源端心跳）与单机全量路径的 `full_progress` 不在本文范围内，保持不变。

保留键解析白名单（`ckpt`、`hb`、`fence`、`cursor`、`full_progress`）不变，janitor 和预检
继续把旧版按 slot 的键识别为本任务键；任务终态时随其他保留键一起清理。Worker 不提供旧键的
迁移或清理，升级窗口内的清理由运维执行（见第 9 节）。

### 2. Fence 发布：每次 runtime 领取一次，读校验与写入分开

`[WATCH fence cursor, GET fence, GET cursor]` → 校验 → `[MULTI, SET fence, EXEC]`，2 次往返。
校验规则同今天：已存在 fence 的 epoch 必须等于本任务的 epoch，否则
`BLOCKED_RESERVED_NAMESPACE`；generation 不得回退，同 generation 但 runtime/worker 不同，
均 `FencingException`。cursor 在同一 WATCH 窗口内读出，直接作为恢复入口的 checkpoint，不再
单独 GET。fence 或 cursor 键里的值无法解析（含旧版 pending 值）按
`BLOCKED_RESERVED_NAMESPACE` 阻塞。

发布过程本身失败（2026-12-04 修订）——这条路径在第 5、6 节之外，此前只有 IO 异常的规则：

- IO 异常：关闭会话、重开一次（第二次读到的是第一次留下的状态）；仍不可达 → 任务转 BLOCKED，
  原因码 `BLOCKED_TARGET_UNREACHABLE`，保留键。
- 目标对 worker 自己的命令回了错误回复（`WATCH` / `GET` / `SET fence`），按第 6 节同一张分类表：
  - 瞬时类（`CLUSTERDOWN`、`LOADING`、`OOM`、`READONLY`、`MOVED`/`ASK` 等）：被拒的命令没有
    执行——`WATCH`/`GET` 只读，`MULTI` 里 `SET fence` 被拒则整个事务一条都不生效——重试不产生
    任何写入，也不碰保留键。等 1 秒、2 秒、4 秒、8 秒后在新会话上重试（集群目标先重开会话、
    重拉拓扑），共 5 次尝试、约 15 秒；每次记任务事件 `TARGET_FENCE_REFUSED attempt=N
    error=<错误类>`，不带原文。5 次仍被拒 → 任务转 BLOCKED，原因码 `BLOCKED_TARGET_UNREACHABLE`，
    保留键；之后恢复 = 从 cursor 重放。
  - 永久类（含未分类）：没有可等的东西，照旧 FAILED 并清理保留键。
- 重试期间租约失效照旧 `LeaseLostException` → runner 自毁（LEASE_LOST）。

起因是 2026-12-04 经平台的端到端验证：目标集群一个 master 被 kill 后带 RDB 重启，重新加入后约
2 秒内集群仍是 `cluster_state:fail`，此时点恢复，fence 发布的 `WATCH` 被回 `CLUSTERDOWN`。
旧实现只对 IO 异常阻塞，错误回复原样抛进 `channelFailed()` 的默认分支——任务 FAILED 并清理
保留键；清理此刻同样连不上目标（`reserved keys were left on the target: cleanup failed`），
残留的 4 把键要到下一次同目标的预检查才被清掉。单机 runner 的错误回复则不在
`publishTargetFence` 的捕获之列：原样抛出而不经 `fail()`，接管时任务状态不变、runtime 被释放，
恢复扫描每 2 秒重捡一次（与第 2 节"接管终局"修订前相同的循环）。

### 3. 增量批次：按目标节点分组，每节点一次 pipeline，锚点一次写入

集群目标：批次按 `PlannedCommand.slot()` 路由到目标 master，再按 master 分组。

1. 锚点 `[WATCH fence cursor, GET fence, GET cursor]`，校验 fence 属于本 runtime、cursor 的
   epoch 等于本任务。cursor 的 offset 大于本批次 offset 时采纳 cursor、跳过本批不发送（与
   今天一致）；fence 不属于本 runtime → `FencingException`；epoch 不同或值无法解析 →
   `BLOCKED_RESERVED_NAMESPACE`。
2. 逐个节点：该节点的全部命令一次 flush（无 `MULTI`，跨 slot 不能成事务），读回全部回复。
   任一回复是错误 → 按第 7 节处理，不再发送剩余节点。
3. 全部节点回复正常后，锚点 `[MULTI, SET cursor, EXEC]`。第 1 步的 WATCH 仍有效：期间 fence
   或 cursor 被任何人改动，EXEC 返回 nil → `FencingException`，runner 自毁。

合计 N+2 次往返（N = 本批次触达的目标节点数）。全部命令被跳过的批次（源端 PING、过滤
范围外的 key、拆分后为空的多键命令、没有范围内写的源事务）不单独写 cursor：内存中的
appliedOffset 立即推进，cursor 记为待写；下一个含目标命令的批次写入时一并覆盖；超过 5 秒
仍没有这样的批次，由 apply 循环在 `poll` 空闲时单独写一次（读校验 + WATCH 保护写，2 次
往返，不另起线程）；暂停、完成和停机 drain 之前先补写。因此 cursor 落后源端已消费位置不会
超过 5 秒，恢复时至多重放这 5 秒内已判定跳过的命令并再次跳过。先读校验再写是必须的：若把
fence 校验和 cursor 写入合在一次 flush，旧 Writer 会在新 Owner 已经推进 cursor 之后把它写回
旧值。

**2026-12-08 修订：追平标志在恢复时清掉。** 追平（任务 `CAUGHT_UP`）的判定是"已应用偏移等于
已收到偏移、待应用队列为空"，只含被跳过命令的批次不改变追平标志，这两条不变。新增一条：恢复
（resume）时 runner 先把追平标志清掉。协调器恢复任务时先把任务置为 `INCR_SYNCING` 再恢复
runner，此后只有 runner 能把任务报回 `CAUGHT_UP`；此前标志在暂停与恢复之间保持为真——集群
runner 只有含目标命令的批次才会让它离开追平，恢复后待应用的只有被跳过的命令（空闲源端每
`repl-ping-replica-period` 一条的 `PING`）时任务就一直停在 `INCR_SYNCING`，直到下一条真实写入；
单机 runner 在恢复时队列为空的话也是一样，直到下一条命令到达（至多一个
`repl-ping-replica-period`）。2026-12-08 经平台验证 [ADR-043](ADR-043-source-offset-watermark.md)
时发现（任务 70：恢复后 7 分钟仍是 `INCR_SYNCING`，一条 `INCR` 之后才回到 `CAUGHT_UP`）。清掉
之后，应用循环在下一次轮询时按上面的判定重新报告追平；有积压时照旧先应用再报告。

单机目标：`[WATCH fence ckpt, GET fence, GET ckpt]` → `[MULTI, N 条命令, EXEC, WATCH fence
ckpt, GET fence]` → `[MULTI, SET ckpt, EXEC]`，仍是 3 次往返。`EXEC` 会清掉连接上的全部
WATCH，所以业务 flush 在 `EXEC` 之后紧接着重挂 `WATCH fence ckpt` 并回读 fence（同一次
flush，不增加往返）；回读值必须仍是本 runtime 的 fence，随后的 cursor 写入就在这个重挂的窗口
里进行——业务 `EXEC` 与 cursor 写入之间发生接管时，旧 Writer 的 cursor `EXEC` 返回 nil。
保留 `MULTI`：一批内的业务效果原子，入队期错误时一条都不生效。

批次大小是任务级配置，与全量的 pipeline 大小同一套机制：控制表 `sync_task` 行上的
`incremental_apply_pipeline_size`（platform 建/改任务时写入，范围 1–10000），worker 每批读一次，
`updateLimits` 推来的新任务行对下一批即生效；行值为 0 时用 worker 属性
`sync.engine.incremental-apply-pipeline-size`（默认 1000，与全量 pipeline 的默认值一致）。它约束的是一批里的命令条数：单机是一个
更长的 `MULTI`，集群是每个节点一条更长的 pipeline。spool 回放路径另有 1 MiB 字节上限，不随它
变化；源端事务不会被它拆开。第 4 节的重放窗口与第 7 节旧 Writer 的排斥边界都按它计，调大即
同比放大。

### 4. 语义：cursor 是批次效果的唯一事实

一批的效果以 cursor 是否推进到它的 offset 为准。cursor 未写 = 未确认；恢复时从 cursor 重放，
非幂等命令的重复不超过一批（每个节点至多一批）。这是本 ADR 有意接受的边界，取代
ADR-025 / ADR-026 中"未确认批次只能阻塞核实，不能自动重放非幂等命令"的结论。
`BLOCKED_TARGET_BATCH_UNCONFIRMED` 及其接管路径随之删除。

### 5. 连接中断（IO 异常）

业务命令已发出、cursor 未写时连接断了，任务不断开，apply 循环自己处理：

1. 关闭连接，重建目标会话（集群重拉拓扑）。重建最多尝试 3 次，期间不写任何东西。
2. 锚点 `[WATCH fence cursor, GET fence, GET cursor]`：
   - cursor 已到本批次 offset → 本批的控制写其实已落地，直接继续下一批；
   - fence 不是本 runtime 的 → 租约已被别人拿走，runner 自毁（LEASE_LOST，不改任务状态）；
   - 否则 → 本批结果不确定。
3. 结果不确定时：若全部业务回复已收齐、只是 cursor 写失败，只补写 cursor；否则重发回复未
   收齐的节点的子批次（已收齐的节点不重发），再写 cursor。**最多重发一次**：每次重发都会把
   第一次已落地的那部分再重复一份，重发一次才能守住"重复不超过一批"。记任务事件
   `TARGET_BATCH_RESENT`（命令数与原因，集群目标另带节点数；不带 Key）。
4. 重发再遇 IO 异常，或会话重建 3 次都失败 → 任务转 BLOCKED，原因码
   `BLOCKED_TARGET_UNREACHABLE`，保留键；之后恢复 = 从 cursor 重放。

今天一次重试仍失败会按 FAILED 收场并在 5 秒后清理保留键，本文改为阻塞并保留键。
重试预算要小：期间源端照常读、照常 spool、照常 ACK，apply 队列（10 000 条 / 32 MiB）满后
读循环阻塞，源端 backlog 一旦撑爆，重连就是 FULLRESYNC。

2026-12-10 修订（ADR-049）：队列满不再阻塞读循环。放不下的命令只留在 spool 里，写线程恢复后
从 spool 追到尾再回到队列，所以重试期间积压落在本地 spool 而不是源端的复制缓冲。上面"预算要小"
的规则不变。

2026-12-18 修订（ADR-054）：内存队列删除。读线程只写 spool，写线程一律从 spool 回放；上面修订里
"追到尾再回到队列"不再发生，积压落在本地 spool、读线程不停的行为不变。

续传遇源端答 FULLRESYNC（2026-12-04 修订）——接管或重连从 checkpoint 续传时，源端对 `PSYNC
<replId> <offset>` 一律拒绝位于 backlog 首字节之前的偏移，而 backlog 恰在本通道全量起点之后
一字节创建，所以"全量之后一条命令都没消费"的通道（源端分片无写入、worker 刚做完全量就停下）
每次重连得到的都是 `+FULLRESYNC`，此前即 `BLOCKED_REQUIRES_FULL_RESYNC`（2026-12-04 端到端
验证跑出）。现在答复里的 replId 与 offset 都与通道停下的一致时，丢弃源端送来的 RDB、从原偏移
继续：同一个 replId 意味着 backlog 自本通道全量起一直存在、期间每个写命令都计入了 offset，
offset 未动即源端没有传播过任何命令，RDB 就是目标已持有的数据。replId 不同（backlog 被释放后
重建、分片故障切换）照旧阻塞；offset 更大见下一条修订。

续传遇源端答同 replId、更大偏移的 FULLRESYNC（2026-12-05 修订）——2026-12-04 的规则把"offset
不同"一律当成本通道没见过的写入而阻塞，在 diskless 源端（`repl-diskless-sync yes`）上会误伤
没丢任何命令的通道。`+FULLRESYNC <replId> <offset>` 在磁盘模式下于 `syncCommand` 里同步写出；
diskless 模式下由 fork 出的子进程在 master 的下一次 cron tick 写出，而 `replicationCron` 在同一个
tick 里先向副本传播周期 PING（`repl-ping-slave-period`，默认 10 s；每帧 14 字节、计入 offset）
再启动 BGSAVE。PSYNC 恰好落在 PING 所在 tick 之前约 1 s 内时，答复的 offset 比请求的大 14，
同偏移判定不成立（2026-12-05 在 diskless 源端上跑全量门控时 `ClusterSyncTaskRunnerIntegrationTest
.recoversChannelsThatConsumedNothingAfterTheFullSync` 因此失败；探针在静止的 diskless master 上
每 10 轮恢复出现 1 轮）。同 replId、offset 更大只说明源端无法从请求的偏移起回放——backlog
首字节在它之后——不说明数据缺失：若 backlog 仍从通道偏移的下一字节起，这一字节之后的内容都
在其中。现在这种答复不再直接阻塞，而是换一条连接按 `offset + 1` 重新 PSYNC，至多 3 条连接：
源端答 `+CONTINUE` 就照常回放 backlog 并续上（漏掉的是 PING 还是写入都一样；通道停下期间源端
有写入的情形由此一并覆盖——此前同样阻塞）；仍是 FULLRESYNC（backlog 被重建或缩放、ping 周期
短到每次重试都落在窗口里）或 replId 不同，照旧 `BLOCKED_REQUIRES_FULL_RESYNC`。replId 相同仍是
前提：id 在 backlog 创建、释放时更换，同一个 id 保证 backlog 里的字节接得上通道已有的数据。

续传成功之后的空闲链路（2026-12-04 修订）——源端接受部分重同步后回 `+CONTINUE <replId>\r\n`，
随后从**请求的偏移本身**开始回放 backlog，也就是把读端已经计数的最后一字节（上一帧结尾的
`\n`）再送一次；源端没有新写入时这就是唯一的后续字节，其后链路空闲。读循环此前把这种分隔符
计入"已消费字节"，其后的一次读超时被当成半帧转成 EOF，runner 一秒后重连，而每次重连得到的答复
一模一样：追平的任务在静止的源端上每秒 PSYNC 一次，直到源端有写入（同一次端到端验证跑出）。
现在帧首之前的 `\r` / `\n` 不计入帧的字节数，其后的超时仍是空闲——照常 `REPLCONF ACK`、写心跳、
等下一条命令；半帧防御（帧已开始消费则转 EOF、offset 不推进）不变。

diskless 全量之后的首批命令（2026-12-07 修订）——diskless 传输以 EOF marker 结束，Redis 5 的子进程直
接往副本连接上写，写完 marker 即退出；master 要到之后的 cron tick 才回收它，回收时才把副本置为
ONLINE，此后才接受 `REPLCONF ACK` 放行其后缓冲的写命令（`putSlaveOnline`），回收之前到达的 ACK 只记
下偏移和时间、不放行。磁盘模式的副本在 RDB 写完时已是 ONLINE，不受影响。runner 在 RDB 之后立即发出的
第一个 ACK 通常早于回收——读完 marker 到发出 ACK 只有几毫秒，回收却在 fork 之后的下一个 tick——读循环
带着 1 s 读超时阻塞，超时才会话补发的 ACK 才被接受：每次 diskless 全量之后的第一条实时命令因此晚到约
1 s（2026-12-05 对真实 master 验证时观察到）。数据不丢：这段时间源端的写入仍由 master 缓冲，随后一并
到达。现在会话在 diskless RDB 之后（`spoolRdb` / `drainRdb`）记下这一点，首条命令到达之前以 100 ms
的短超时轮询读，每次超时照常补发 `REPLCONF ACK`，直到第一条命令到来；读循环可见的读超时不变（仍由
runner 设的时长到点才抛出），心跳与空闲处理照旧。100 ms 取 master 的默认 cron 周期（hz 10）：回收之
后的第一次补发即被接受，首批命令在一到两个周期内到达（以上是 Redis 5 的行为）。半帧防御不变——轮询超
时落在帧中间同样转 EOF、重连。只作用于同一条链路上紧跟 diskless RDB 的读（初次全量，以及续传时同偏移
FULLRESYNC 丢弃的那个 RDB）；部分重同步一上来就是 ONLINE，不轮询。6.0 起（2026-12-07 核对源码，并在
Redis 7.0.10 上实测，数字见落地记录）子进程改经管道交出 RDB，`REPLCONF ACK` 到达时 master 先就地回收
一次子进程：子进程已退出的话同一个 ACK 就放行；紧跟 marker 的第一个 ACK 在子进程退出之前到达时同样只
记下偏移，要等之后的下一个 ACK——实测中轮询补发的那个 ACK 都被接受，首批命令最晚约 100 ms 到达，与
cron 周期无关。实现不区分源端版本。

### 6. 错误回复（毒丸命令）

批内某条命令被目标回错误回复，与 IO 异常的区别是结果已知：单机 MULTI 下其余命令已原子生效
（入队期错误则一条都没生效）；集群 pipeline 下出错那条之外的基本都生效；cursor 未写。
错误类 = 错误回复的第一个词，分类表放在 `sync-protocol`，随命令策略版本走，可单测。

- 永久类（`WRONGTYPE`、语法/参数错误、`CROSSSLOT`，以及**任何未分类的错误类**）：停发
  剩余节点，不写 cursor，任务转 BLOCKED，原因码 `BLOCKED_TARGET_COMMAND_REJECTED`。
- 瞬时类（`OOM`、`READONLY`、`CLUSTERDOWN`、`MISCONF`、`LOADING`、`MOVED`/`ASK`）：等 1 秒
  （集群目标先重建会话刷新拓扑），按第 3 节"读校验 → 发送"重发一次；仍被拒绝转
  `BLOCKED_TARGET_COMMAND_REJECTED`。这几类失败时命令本身未执行，重发不产生重复。
- 任务事件 `TARGET_COMMAND_REJECTED`：`key=<键名> command=<命令名> error=<错误类>` 加批内
  序号；不带 Redis 错误原文、不带 value。ADR-039 允许任务事件携带 Key 名，排障页面据此定位。
  命令名是该命令在复制流里的第一个参数（2026-12-07 修订）：只记命令名，不记参数；不是 1–32 个
  可见 ASCII 字符时记 `?`。阻塞异常的消息（也就是 `BLOCKED_TARGET_COMMAND_REJECTED` 的原因链，
  任务事件与 `last_error` 用的都是它）和 worker 日志同样带命令名与批内序号。括号里说明批内是否
  有别的命令已生效（2026-12-07 修订）：有记 `after other commands took effect`，没有——批内只有
  这一条，或整批都被拒——记 `nothing applied`。单机 `MULTI` 对 `SET … PXAT` 这类语法错误到
  `EXEC` 才回，入队期不拦，实测前单命令批也记成前者；集群侧按此前已确认的节点和本节点未被拒的
  命令算。起因是 ADR-041 落地时
  实测到的：7.0 源端把 `SETEX` 传播成 `SET key value PXAT <毫秒>`，5.0.7 目标端回
  `ERR syntax error`，而记录只有"index 0、ERR"，看不出被拒的是哪条命令——命令名正是判断"目标
  版本不认识这个参数"的线索；键名只在事件里，日志与 `last_error` 的原因链里没有它。
- 恢复路径：人工修掉原因（删除目标上类型不符的旧 key、扩大 maxmemory）后点恢复，从 cursor
  重放这批，已生效部分重复一次（第 4 节的边界内）；原因未修会再次阻塞。不自动跳过，本文
  不提供按 key / 按命令的跳过清单。

同一张分类表也约束 worker 自己发往**源端**的心跳写（`SET hb … PX`，不在数据路径上，只是 RPO
水位）：失败后关会话、重解析端点、重开一次（覆盖源端切换后的 `MOVED`）；仍失败时，IO 异常或
瞬时类不失败也不阻塞任务——下一个心跳周期（≤1 秒）再试，lag 从最后一次成功的心跳继续增长，
计数 `sync_source_heartbeat_deferred_total`（tag `channel`），每通道每分钟至多一条任务事件
`SOURCE_HEARTBEAT_DEFERRED error=<错误类或异常名>`；永久类（含未分类）照旧 FAILED 并清理保留键，
端点解析被阻塞（`BLOCKED_CLUSTER_TOPOLOGY*`）照旧 BLOCKED。起因是真实数据初始化时实测到：源
集群一个 master 卡顿超过 `cluster-node-timeout` 即对全部写回 `CLUSTERDOWN`，几秒后自愈，复制
链路并未中断，旧实现却在第二次心跳失败时把任务判成 FAILED。

心跳写的形式（2026-12-07 修订）：`SET hb <毫秒时间戳>` 与 `PEXPIRE hb 60000`，同一次写里先后发出、
各读回一个回复；原来是一条 `SET hb <时间戳> PX 60000`。心跳写会进复制流，集群 runner 把它原样
应用到目标端（`CommandPlanner` 放行本任务自己的心跳键），而 Redis 7.0 起把一切带过期时间的 `SET`（含
`SETEX` / `PSETEX`）改写成 `SET key value PXAT <绝对毫秒>` 再传播（7.0.10 `src/t_string.c`）；
`PXAT` 自 6.2 才有，低于 6.2 的目标端对每秒一次的心跳回 `ERR syntax error`——永久类，任务在全量之后
的第一批增量上就 `BLOCKED_TARGET_COMMAND_REJECTED`。2026-12-07 在一次性实例 7.0.10 → 5.0.7 上实测：
没有任何业务写入的用例也全部这样阻塞。不带选项的 `SET` 与 `PEXPIRE` 自 2.6 起就有：7.0 把 `PEXPIRE`
改写成 `PEXPIREAT hb <毫秒>`（`src/expire.c`，绝对时间按源端自己的时钟算），5.x / 6.x 原样传播，两种
形式 5.0.7 都接受（实测：键值一致，TTL 约 60 秒）。过期时间按相对时间给，也是为了这个——worker 与
源端的时钟差不会让心跳刚写就过期。代价是复制流、spool 与目标端每秒多一条命令；两条命令先后到达时
可能落成两批，各自是一次承载批、各写一次 cursor；runner 读水位只取 `SET hb <时间戳>` 的第三个参数，
不受影响。worker 自己的写必须是这种各版本源端传播出去、各版本目标端都认的形式；业务命令不这样
改写（ADR-041 第 1 节末）。

以上两段自 2026-12-08 起由 [ADR-043](ADR-043-source-offset-watermark.md) 取代：worker 不再向源端写
心跳，上面写的形式、推迟规则与事件只作历史记录。分类表本身对目标端的命令回复仍然有效。

### 7. 旧 Writer 的排斥边界（修订 ADR-002）

ADR-002 承诺"旧 Worker 的事务要么在新 fence 前完整生效，要么在 EXEC 时冲突失败；不会与
新 Worker 并发有效写入"。两键模型下业务命令所在的其他节点没有 fence 可 WATCH，这条承诺
改为：

- 锚点上的 fence 与 cursor 写入都在 WATCH 保护下，旧 Writer 不可能改写 fence，也不可能把
  cursor 写回旧值。
- 旧 Writer 在新 fence 发布后，最多再向其他节点发送一批业务命令（≤ 批大小）。
- 该窗口由租约控制面关闭：新 Writer 只在租约（30 秒）到期后才接管，旧 Writer 的 LeaseGuard
  单调期限是租约减安全余量（2 秒），只有在 `assertValid` 与 pipeline 写之间停顿超过 2 秒
  才会落入窗口。

因此"并发有效写入"从不可能变为"至多一批、实际几乎不可能"，其后果与第 4 节的重复同类。

全量路径与拆分路径同理不再有按 slot 的 fence。集群目标上，每个节点的 RESTORE 批是一条不带
`MULTI` 的 pipeline，拆分 key 的元素批与收尾批（`RENAME` + `PEXPIREAT`）是所在节点上不带 `WATCH`
的 `MULTI`（收尾仍原子），`FUNCTION LOAD` 直接发到每个 master；三者都只在发送前后校验租约。
依据：RESTORE `REPLACE` 幂等、全量以整个 RDB 为 checkpoint，接管方从头重跑；拆分 key 的收尾
把完整的新值原子换上，旧 Writer 的窗口由租约关死；`FUNCTION LOAD REPLACE` 幂等。单机目标的
全量与拆分路径仍在锚点 `WATCH` 之下，不变。

### 8. 破坏性命令

`FLUSHDB` / `FLUSHALL` 规则不变：发送前拦截，`BLOCKED_DESTRUCTIVE_BATCH_CONFIRMATION`。
cursor 住在目标上，清库即失去恢复事实，不能靠重放补救。

### 9. 能力版本与升级

- `/actuator/info` 的 `syncCapabilities.batchConfirmationVersion` 升为 3。它只是部署核对
  信息，不是调度门禁；真门禁需要在 worker 注册表加能力列并由平台拒绝派单，不在本文范围。
- 升级流程：停（v2 Worker 上所有任务暂停或优雅停机，确认停机日志没有
  `still had a target batch in flight`）→ 升（全部 Worker 换 v3，核对能力版本全部为 3）→
  恢复。v3 接管时在锚点按第 2 节发布 fence（覆盖旧 fence，generation+1）并读 cursor。
- v3 不识别、不清理旧键；旧版按 slot 的 `ckpt`/`fence` 不再读写。回滚到 v2 能接管 v3 的
  任务（cursor 格式未变，按 slot 的旧 ckpt 比 cursor 旧，不会误判为已应用），但 v2 一运行
  就重新写 pending，回滚前同样先停任务。
- 不在恢复路径上 SCAN 目标寻找旧 pending：几百万 key 要几秒到几分钟，且只有升级窗口这一次
  有意义。

## 后果

- 往返：单机 18 → 3；集群 `S×18+6` → `N+2`（3 节点 100 条随机 key 命令约 1800 → 5）。
  在 spool 逐命令 fsync 的天花板（约 1k–10k cmd/s）下协议不再是瓶颈；之后要提吞吐靠批大小，
  批大小是任务级配置（第 3 节），重放窗口随之放大。
- 保留键：每通道最多 32768 把 → 2 把；新 slot 不再有首次发布的 6 次往返。
- 删除：`PendingTargetBatch`、`watchPending`、按 slot 的 `ensureFence` / `publishedFences`、
  `applyTarget` 中依赖 pending 的重试分支、接管死循环。新增：IO 重发与错误分类
  （`sync-protocol`）、两个原因码、两个任务事件。
- 原因码变化：删除 `BLOCKED_TARGET_BATCH_UNCONFIRMED`；新增 `BLOCKED_TARGET_UNREACHABLE`、
  `BLOCKED_TARGET_COMMAND_REJECTED`；`BLOCKED_RESERVED_NAMESPACE` 多一种触发（本任务键里的
  值无法解析）。
- 有意接受的边界：批次中间崩溃或被接管 → 重放，重复 ≤1 批/节点；毒丸批次恢复时已生效部分
  重复一次；旧 Worker 在新 fence 后至多多写一批。三者的"一批"都是当前配置的增量批大小。
- 读侧瓶颈随之转移到 spool 的逐命令 fsync（`EncryptedSpool.append`），组提交另立 ADR（见 ADR-048）。

## 替代方案与取舍

- **保留 pending，只改布局与分组（M）**：pending 写在锚点 cursor 里，单机 3、集群 N+3 次往返。
  与本文在 fsync 天花板下没有可测差别；它多保住的是"崩溃在批次中间也由人决定"。放弃它的
  原因是背景节列的三个事实——人工关卡在实际运维中只剩"点恢复"，而点恢复就是重放。
  两键布局是共用的，若日后需要回到阻塞语义，只是协议版本号的变化。
- **崩溃重放、IO 异常阻塞（A'）**：同样是崩溃后重放，却让一次网络抖动阻塞任务，对同一
  种目标状态给出两种处理，运维上说不通；本文统一为重放。
- **每节点一把 fence**：能完全保住 ADR-002 的逐节点原子排斥，但需要为每个节点选稳定的锚
  slot、接管时 N 次发布、处理 reshard；为第 7 节那个已被租约关死的窗口不值得。
- **只做 pipeline 不改分组**：单机 18 → 6，集群每 slot 仍 6 次往返，随机 key 仍不可用。
- **Lua 做原子校验加写入**：能把锚点读写压到 1 次往返，但要求目标开放 `EVAL` 权限，当前
  协议刻意不在目标上执行脚本。

## 落地与验证

代码（`redis-ops-sync/sync-service`，按模块；`docs/sync-design-analysis.md` 的 §5-4、§6、§10 已按本文更新）：

- `TargetCommandSession`：`publishFence` 改为两段式并返回同窗口读出的 cursor；`apply`
  改为"读校验 → 单机 MULTI / 集群 pipeline → WATCH 保护写 cursor"三段；删除 pending 相关
  分支与按 slot 的 `ensureFence` / `applySlot` / `watchPending`；`restoreNodeBatch` 改为节点
  RESTORE pipeline，集群 `applySplitBatch` 改为无 `WATCH` 的 `MULTI`，`loadFunction` 不再带
  fence。`deleteOwnReservedKeys`、`heartbeat`、单机全量路径不动。
- `TargetBatchApplier`：第 5、6 节的恢复循环，驱动一个 `Batch`（读校验 / 发送 / 写 cursor 三段）；
  单机的 `SessionBatch` 每一步都取当前会话，集群的 `ClusterBatch` 与它共用同一个循环。
- `ClusterTargetRouter` / `MasterConnection`：实现 `TargetBatchApplier.Reconnect`，`reopen` 关闭
  全部节点会话并重拉拓扑；按 master 分组，一次 pipeline；每个 master 两个会话——节点会话
  （业务 pipeline、RESTORE、FUNCTION、拆分）与只有锚点所在 master 才打开的锚点会话。
  `ClusterBatch` 记录回复未读回的命令及其批内序号，节点整条 pipeline 读回后才移除，每次
  发送按当前拓扑重新分组（重开或 `MOVED`/`ASK` 之后自然路由到新 owner），拒绝事件带节点地址
  与批内序号。删除 `ensureFence`、`publishedFences`；`applyCursor` 并入锚点写入。
- `StandaloneSyncTaskRunner` / `ClusterSyncTaskRunner`：`applyTarget` 改为 `TargetBatchApplier`
  加 `SessionBatch`（单机）或路由的 `apply`（集群）；`fail()` / `channelFailed()` 新增两个
  原因码的 BLOCKED 分支（保留键）与 LEASE_LOST 分支（fence 或租约已易主：自毁，不改任务状态，
  不清理保留键）；路由目标上 fence 发布丢失回复时重开路由后重试一次。`publishTargetFence`
  的发布被拒或两次都不可达时先经 `fail()` 给任务定终局（BLOCKED 带原因码，或 LEASE_LOST）再抛出，
  `NativeSyncRunnerManager` 按这个终局释放 runtime——此前接管发布失败会原样抛出，任务状态不变、
  runtime 被释放，恢复扫描每 2 秒重捡一次、每次把 generation 推高一级。`DeferredCursor`
  记录待写 cursor：`commitPlanned` 对空计划只推进内存 offset 并标记待写，apply 循环空闲超过
  5 秒、暂停、完成、drain 前补写，每次补写 2 次往返；spool 只裁剪到已持久化的 offset；
  `finish()` 在阶段已终结或仍有待写 cursor 时失败关闭。集群通道自己的心跳键落在锚点 slot 上，
  每秒一次作为含目标命令的批次写入 cursor，所以集群上待写 cursor 实际不超过 1 秒。
- `sync-protocol`：错误回复分类表（永久 / 瞬时）；`RedisErrorException` 携带错误原文并可按表分类，
  `TargetCommandSession.failOnError` 改为抛它（消息格式不变）。
- `SourceHeartbeat`：两种 runner 共用的源端心跳——1 秒节流、失败后重解析端点重试一次、瞬时类与
  IO 异常推迟到下个周期并计数（第 6 节末段）；`ClusterSyncTaskRunner` / `StandaloneSyncTaskRunner`
  的手写心跳逻辑并入其中。
- `FencePublicationRetry`（第 2 节 2026-12-04 修订）：两种 runner 的 fence 发布共用的重试壳——
  丢失回复重开目标后只再试一次；瞬时类拒绝记事件 `TARGET_FENCE_REFUSED attempt=N error=<错误类>`、
  按 1/2/4/8 秒退避（`TargetBatchApplier.pause`，在租约内等待，租约失效即 `LeaseLostException`）、
  重开目标会话（集群 `ClusterTargetRouter.reopen`，单机重建 `TargetCommandSession`；等待期间重开失败
  不作数，由下一次尝试判定）后重试，共 5 次，仍被拒抛 `SyncBlockedException(BLOCKED_TARGET_UNREACHABLE)`；
  永久类拒绝原样抛出。预算约 15 秒，在 30 秒租约减 2 秒安全余量之内：集群通道的发布在通道线程上、
  租约由 manager 续期；单机接管 runner 的发布在 `leaseAcquired` 内同步完成，此时 runner 尚未登记到
  `active`、没有续期，靠这个预算保证不越过租约。
- `SyncCapabilitiesInfoContributor`：`batchConfirmationVersion = 3`。
- 增量批大小（第 3 节）：`WorkerSyncTask` 多一列 `incremental_apply_pipeline_size`；
  `StandaloneSyncTaskRunnerFactory` 读 `sync.engine.incremental-apply-pipeline-size`（1–10000），
  两个 runner 每批按 `limits` 行取值（行值 > 0 优先，否则 worker 默认），`applyLive` /
  `replaySpool` 的切批与 `SourceExecutionBatcher.accept(commands, offset, batchSize)` 的
  单元大小用同一个值，源端事务不拆。
- 删除 `PendingTargetBatch`、`PendingTargetBatchTest`、`BLOCKED_TARGET_BATCH_UNCONFIRMED`。

测试（改 Flyway/Mapper 不涉及；租约、fence、命令策略变更必须有测试）：

- 单元：错误分类表；`RedisErrorException` 的消息格式与分类；cursor 值解析对 pending / 异常值抛
  `BLOCKED_RESERVED_NAMESPACE`；空计划批次不立即写、下个非空批次覆盖、空闲 5 秒单独写、drain 前
  补写；IO 重发最多一次；`NativeSyncRunnerManagerTest` 的 drain 用例保留；`SourceHeartbeatTest`
  以假时钟覆盖节流、重试一次、瞬时类 / IO 推迟并计数、报告限频、永久类与阻塞照旧抛出、关闭后不再写。
- 真实 Redis：`ClusterSourceFailureIntegrationTest.transientlyRejectedHeartbeatIsDeferredAndReplicationContinues`
  ——源端对心跳持续回 `CLUSTERDOWN` 期间任务保持健康、复制照常、有计数与事件，源端恢复后心跳
  自动续上；`rejectedHeartbeatFailsTheTask`（`-ERR`）与 `onceRejectedHeartbeatIsRetriedAndReplicationContinues`
  语义不变。
- 需要真实 Redis 的（沿用现有 opt-in 环境变量）：批次中间崩溃 → 接管后从 cursor 重放、
  INCR 恰好多一次；连续空批次后空闲 → cursor 一次性推进到最新 offset、目标无业务写入；
  apply 后 cursor 写丢失 → 重连只补写 cursor、不重发；pipeline 中途断连 →
  重发该节点、已收齐节点不重发；连续失败 → `BLOCKED_TARGET_UNREACHABLE` 且保留键；
  永久类错误 → 无重试、`BLOCKED_TARGET_COMMAND_REJECTED`、事件含 key、命令名与错误类；
  瞬时类错误 → 重发一次成功后继续；新 fence 发布后旧 Writer 的锚点写 EXEC 为 nil；
  新 Owner 推进 cursor 后旧 Writer 不能写回旧值；FLUSH 仍阻塞；集群部分节点失败 → cursor
  不动、恢复后整体重放；v2 布局的键存在时 v3 接管 → fence CAS 成功、读 cursor、旧键不读。
  故障注入改为 `TargetFaultProxy`（替代原 `DropExecReplyProxy`）：按连接逐条转发，可丢业务
  `EXEC` 的回复、在 `EXEC` 之前断连，或在指定 `EXEC` 前后执行钩子（模拟接管）；放在某个
  master 前面时可丢该节点 pipeline 的回复或在命令经过时执行钩子。
- 已落地的真实 Redis 用例：`TargetBatchRedisTest`（单机会话）与 `ClusterTargetBatchRedisTest`
  （锚点会话，同一矩阵）、`ClusterBatchRecoveryRedisTest`（三 master 路由：跨节点批次只在锚点
  留两把键、节点回复丢失只重发该节点且事件带 `nodes=`、`MOVED` 后刷新拓扑重发一次、毒丸事件带
  节点与批内序号、锚点读与节点 pipeline 之间被接管 → cursor 写 EXEC 为 nil、接管后已确认批次
  不重放、v2 布局的逐 slot ckpt/fence 还在时只读锚点 cursor 且不碰旧键）、
  `ClusterRestoreNodeBatchRedisTest`（节点 RESTORE pipeline：整批落地、被拒后连接
  仍可用、租约失效不写）。
- 已落地的接管与空批次用例：`DeferredCursorTest`（待写 cursor 的 5 秒时钟、下个含目标命令的批次
  覆盖、写不到待写 offset 保持待写）；`NativeSyncRunnerManagerTest`（接管时 fence 发布被拒、
  丢失、崩溃 → runtime 分别以 BLOCKED / LEASE_LOST / FAILED 释放）；`ClusterBatchRecoveryRedisTest`
  的批次中途崩溃用例（接管后从 cursor 重放一次，INCR 恰好多一次）；
  `StandaloneSyncTaskRunnerIntegrationTest.fullySkippedBatchesDeferTheCursorUntilIdleOrDrain`
  （跳过的命令不写 cursor，5 秒内一次补写，drain 前补写）；`ClusterSyncTaskRunnerIntegrationTest`
  的 `.fullySkippedBatchesDeferTheChannelCursorUntilDrain`（通道上同一语义，drain 补写一次）；
  `ClusterTransactionExecutionTest.sourcePingDefersTheCursorUntilFlushed`（源端 PING 批次只在内存
  推进，spool 只裁剪到已持久化 offset，补写后裁剪到补写的 offset）。
  增量批大小：`SourceExecutionBatcherTest`（单元大小跟随给定值、源端事务不被拆、默认 1000）；
  `StandaloneTransactionExecutionTest`（任务行 40 → 250 条普通命令 7 个 MULTI / 7 次写 cursor，
  行值 0 → 100 / 100 / 50）；`StandaloneSyncTaskRunnerIntegrationTest
  .incrementalBatchSizeComesFromTheTaskRowAndChangesApplyLive` 与 `ClusterSyncTaskRunnerIntegrationTest
  .channelBatchesFollowTheTaskRowIncrementalBatchSize`（真实 Redis：行值 5 → 8 批、`updateLimits`
  推 8 → 下一波 5 批、推 0 → worker 默认一批）。
  集成用例 `ClusterSyncTaskRunnerIntegrationTest` / `ClusterSourceFailureIntegrationTest` 的一次性
  实例端口由 `SYNC_IT_CLUSTER_*` 环境变量给出。
- fence 发布被拒（2026-12-04 修订）：`FencePublicationRetryTest`（单元：瞬时类按 1/2/4/8 秒退避、
  每次重开新会话、事件文本；全程被拒 → `BLOCKED_TARGET_UNREACHABLE`；永久类不重试；丢失回复只补
  一次；等待期间重开失败不作数；租约吊销 → `LeaseLostException`）；`FencePublicationRedisTest`
  （单机真实 Redis，目标经 `TargetRejectingProxy` 对 `WATCH` 回 `CLUSTERDOWN`：两次被拒 → 等待后
  TAKEOVER_CLAIMED、事件 attempt=1/2、不 BLOCKED 不 FAILED、不重放已提交的 INCR；全程被拒 → 约 15 秒后
  BLOCKED 带原因码、4 条事件、fence / ckpt 键保留、无 purge，目标恢复后下一次接管从 cursor 续上；
  `-ERR` → 一次即 FAILED 并 purge）；`ClusterSyncTaskRunnerIntegrationTest
  .fenceRefusedWithClusterDownIsWaitedOutOnRecovery` 与 `.fenceRefusedThroughTheBudgetBlocksAndKeepsTheChannelKeys`
  （集群锚点 master 前的代理拒 `WATCH`：前者等待后通道从 cursor 续上，后者即 2026-12-04 端到端跑出的
  缺陷——BLOCKED 而非 FAILED、三份 fence 与 cursor 键保留、目标恢复后续上）。`TargetRejectingProxy`：
  按连接逐条转发 RESP 数组、对指定条数的 `WATCH` 直接回错误行的测试代理。
- 续传遇同偏移 FULLRESYNC（2026-12-04 修订）：`SourceReplicationSessionTest
  .aFullResyncStartingWhereTheChannelStoppedIsDrainedAndTheStreamContinues`（单元：同 replId 同
  偏移判定成立、RDB 整体丢弃后命令流从原偏移继续；差一字节或换 replId 不成立）；
  `StandaloneSyncTaskRunnerIntegrationTest.recoversWhenNothingWasConsumedAfterTheFullSync` 与
  `ClusterSyncTaskRunnerIntegrationTest.recoversChannelsThatConsumedNothingAfterTheFullSync`
  （真实 Redis：先释放 backlog 让本任务的全量新建它，首个 runner 全量后即关，接管时源端对每个
  分片都答同偏移 FULLRESYNC，丢弃 RDB 后恢复过来的第一条写入复制到目标）。RDB 传输的定长 /
  EOF marker 读取抽到 `sync-protocol` 的 `RdbTransferReader`（spool 落盘与丢弃共用，
  `RdbTransferReaderTest`）。diskless 传输每次最多从源端读 `RdbTransferReader.READ_BYTES`（64 KB）：
  读到 40 字节 EOF marker 之前的最后一次读可能把 marker 之后的字节一起带进来，这些字节要推回
  `PushbackInputStream`；原来一次读 256 KB（`CHUNK_BYTES`）而回退缓冲区只有 64 KB，同一读里 marker
  之后多于 64 KB 就 `Push back buffer is full`、全量失败。Redis 5.0.7（源码与实测）不会把传输期间
  缓冲的写命令粘在 marker 后面——它们要等副本第一次 `REPLCONF ACK` 才发，而会话读完 marker 才
  ACK——所以以 Redis 为源端时触发不到；协议并不保证所有 master 都如此，上限作为防御保留。会话的
  回退缓冲区按这个常量创建。`RdbTransferReaderTest
  .disklessPushesBackNoMoreThanOneReadBehindTheMarker`（单元）与 `SourceReplicationSessionTest
  .aDisklessRdbIsDrainedUpToTheMarkerHoweverMuchTheMasterWritesBehindIt`（脚本 master 一次写出
  marker 后 320 KB 命令——Redis 自己不会这样做，读端也不依赖这一点），修复前均以
  `Push back buffer is full` 失败。
- 真实 diskless master（2026-12-05 验证，Redis 5.0.7，`repl-diskless-sync yes`、
  `repl-diskless-sync-delay 0`）：`PSYNC ? -1` 之后副本处于 `WAIT_BGSAVE_START`，fork 发生在
  master 的下一次 cron tick——delay 0 时 `+FULLRESYNC` 0.6–1.4 s 后到，默认 delay 5 时约 6.3 s
  （握手读没有超时，`start()` 只是阻塞）。子进程写完 marker 退出；父进程到之后的 cron tick 才
  回收它，回收时把副本置为 ONLINE 且 `repl_put_online_on_ack=1`；`REPLCONF ACK` 只在副本已是
  ONLINE 时被接受（`putSlaveOnline`，源码注释："we don't want to glue the end of the RDB
  trasfer with the start of the other replication data"）。实测：传输期间处理 6000 条 SET
  （1,125,890 B），约 2.4 MB 的 RDB 里没有命令帧、marker 之后 0 字节，ACK 前 2 s 静默，
  ACK 后 0.1 ms 内全部到达。所以修复前的 256 KB 读对真实 Redis 源端不会 `Push back buffer is
  full`：把修复前的 `RdbTransferReader` + `SourceReplicationSession` 编出来，按 worker 的顺序
  （读到 marker → ACK → 读命令）对真实 diskless master 跑，传输期间压 1.1 MB 写入，9/9 通过；
  现实现 9/9 通过。读上限作为防御保留——协议不保证；实测在 5.0.7 与 7.0.10 上做，其余版本的源码
  （2026-12-07 核对，见下）同样不会把缓冲的写命令粘在 marker 后面。观察：worker 在 spool 完
  立即发出的第一次 ACK 通常早于 master 回收子进程而被忽略，读循环 1 s 读超时时再 ACK 才
  放行，所以每次 diskless 全量的第一条实时命令晚到约 1 s——不丢数据（第 5 节 2026-12-07
  修订）。IT：`SourceReplicationSessionDisklessTest`
  （真实 6390，用例内把 ping 周期调到 600 s 让链路上只有这一批写入：EOF 头、RDB 读到 marker、
  首个 ACK 之后 6000 条 SET 偏移首尾相接并停在 `master_repl_offset`；2026-12-05 的版本还断言过
  ACK 前读不到任何字节，会话改为读时补发 ACK 之后这项无法再从会话外观察到，以上面的实测为准；
  用例 2026-12-07 起另断言首批命令的延迟，见下）与
  `StandaloneSyncTaskRunnerIntegrationTest
  .copiesADisklessFullSyncWithTheWritesBufferedDuringTheTransfer`（副本挂上后持续写 6000 条，
  覆盖 fork 前后与传输期间；目标键与值和源端一致、偏移追平、之后的增量照常）；两个用例自己
  改配置并在 finally 还原。集群 runner 没有单独的 diskless 用例，走的是同一个
  `SourceReplicationSession`。带 IT 的全量门控在 diskless 源端上跑了一遍（全部一次性实例
  `repl-diskless-sync yes`、delay 0）：协议 97、服务 319 运行 / 16 跳过 / 1 失败——
  `ClusterSyncTaskRunnerIntegrationTest.recoversChannelsThatConsumedNothingAfterTheFullSync`，
  接管的通道在 7502 上 `BLOCKED_REQUIRES_FULL_RESYNC`。失败与读 RDB 无关：diskless 下
  `+FULLRESYNC` 到 fork 时才写出，这期间 master 的周期 PING 推进了偏移，2026-12-04 的同偏移
  判定不成立（第 5 节 2026-12-05 修订）。
- 续传遇同 replId、更大偏移的 FULLRESYNC（2026-12-05 修订）：`SourceReplicationSessionTest
  .aFullResyncAnswerPastOurOffsetIsFollowedByAPsyncForTheNextByte`（第一条连接答
  `+FULLRESYNC <id> 1888828`，第二条按 `offset + 1` PSYNC 得 `+CONTINUE`，命令偏移首尾相接）、
  `.aFullResyncWithAnotherReplicationIdIsNotRetried`、`.aFullResyncAnswerPastOurOffsetIsRetriedOnAtMostThreeLinks`；
  `StandaloneSyncTaskRunnerIntegrationTest.copiesTheWritesTheSourceTookWhileTheTaskWasDownAfterAFullSync`
  与 `ClusterSyncTaskRunnerIntegrationTest.recoversChannelsTheSourceWroteToWhileTheTaskWasDown`
  （真实 Redis：全量到 CAUGHT_UP 后停下 runner，源端有写入，接管的 runner 追平并复制这些键；
  修复前稳定 `BLOCKED_REQUIRES_FULL_RESYNC`，磁盘与 diskless 两种源端各跑一遍）。
- 续传成功后的空闲链路（2026-12-04 修订）：`ReplicationCommandReaderTest
  .aBareNewlineBehindContinueIsAnIdleLinkNotHalfAFrame`（单元：裸 `\n` 之后的超时原样抛出、offset
  不动，紧随其后的命令从正确偏移起算）；`StandaloneSyncTaskRunnerIntegrationTest
  .anIdleResumedLinkIsNotReconnectedEverySecond`（真实 Redis：首个 runner 读回自己的心跳后关闭，
  接管恰好落在源端当前偏移，源端只回一个重发字节；修复前接管一秒后重连一次——源端日志
  `Sending 1 bytes of backlog` 后 `Connection with replica lost`——修复后空闲期间只有接管自己的
  那一次 PSYNC，链路照常承载下一条写入）。
- diskless 全量之后的首批命令（2026-12-07 修订）。真实 master 上的时序（Redis 5.0.7，约 2.4 MB
  的 RDB，探针）：fork 后约 30 ms marker 读完，fork 后约 100 ms（下一个 cron tick）回收子进程；
  回收之前到达的 ACK（marker 之后 0 / 25 / 50 ms 发出）之后 1.5 s 内不放行一个字节，回收之后的
  第一个 ACK 0.2 ms 内放行。`SourceReplicationSessionTest
  .behindADisklessRdbTheFirstCommandDoesNotWaitOutTheReadTimeout`（脚本 master 把命令扣到链路上
  来第 3 个 ACK：首条命令不到一个读超时就到达，ACK 恰好 3 个——runner 的 1 个加每轮 1 个）、
  `.behindADisklessRdbTheReadTimeoutStillBoundsTheWait`（一直不收 ACK 的 master：400 ms 读超时
  照常抛出，期间补发多次）、`.behindADisklessRdbThePollingStopsAtTheFirstCommand`（首条命令之后
  恢复调用方的读超时，一次空闲读只补发一次）；前两个修复前以读超时失败。真实 Redis：
  `SourceReplicationSessionDisklessTest
  .theWritesBufferedDuringTheTransferDoNotWaitOutAReadTimeoutBehindTheMarker`——按 runner 的顺序
  读完 marker、ACK，断言首条命令在 ACK 之后 800 ms 内到达：默认 hz 下实测 180–220 ms（含用例
  等待那批写入回复的时间），修复前同一用例 1.0–1.1 s。用例把 master 的 `hz` 调到 2（回收落在
  fork 后 500 ms，实测 440–490 ms）：默认 hz 下回收窗口只有 100 ms，JVM 里从 RDB 读完到发出 ACK
  偶尔已越过它，那样修复前的代码也能通过（4 次里 1 次），用例就不成立。
- 源码核对（2026-12-07；download.redis.io 的发布包，5.0.7 另与华为云镜像逐字节一致）：5.0.7、
  6.0.20、6.2.24、7.0.15、7.2.17、7.4.12、8.2.12、8.12.1 的 `replication.c` / `rdb.c` /
  `networking.c` / `server.c`，只读、未编译运行。
  - 5.0.7：`rdbSaveToSlavesSockets` fork 出的子进程把副本连接改成阻塞后直接写 RDB 与 EOF marker，
    经管道报回成功的副本列表即退出。父进程在 `serverCron` 里回收子进程——每个 tick 一次
    `wait3(WNOHANG)`，tick 间隔 `1000/hz`——`backgroundSaveDoneHandlerSocket` →
    `updateSlavesWaitingBgsave` 把副本置为 ONLINE、`repl_put_online_on_ack=1`，同时打出日志
    `Waiting for REPLCONF ACK from slave to enable streaming`。传输期间缓冲的写命令进了副本的回复
    缓冲区，但不排进待写队列（`clientInstallWriteHandler`、`flushSlavesOutputBuffers` 都要求副本
    已 ONLINE 且该标志为 0）。`REPLCONF ACK` 只更新 `repl_ack_off` / `repl_ack_time`，标志为 1 且
    已 ONLINE 时才 `putSlaveOnline`——清标志、装上写处理器，同时打出
    `Synchronization with replica … succeeded`。master 只在 `WAIT` 时向副本发 `REPLCONF
    GETACK`，放行靠的是副本自己发来的 ACK。与探针和第 5 节的描述一致。
  - 6.0 起：RDB 由子进程写进管道，父进程 `rdbPipeReadHandler` 转发到副本连接，读到管道 EOF 才
    关闭 `rdb_child_exit_pipe` 让子进程退出；`REPLCONF ACK` 的处理在标志判断之前多了一步——副本
    还在 `WAIT_BGSAVE_END` 且有 RDB 子进程时就地 `checkChildrenDone()`（源码注释："There's a
    chance the ACK got to us before we detected that the bgsave is done … so run a quick check
    first"）。7.0 起标志改名 `repl_start_cmd_stream_on_ack`（`replicaPutOnline` /
    `replicaStartCommandStream`），放行门槛在 `putClientInPendingWriteQueue`，以上各版本一致。
  - master 日志印证（一次性 6390，Redis 5.0.7；`Waiting for REPLCONF ACK` 到随后的
    `Synchronization with replica … succeeded`）：fork 到回收为 100–102 ms（hz 10，个别 111 ms）
    或 500–502 ms（hz 2）。修复前的对照运行，默认 hz 四次里三次相隔 1060–1082 ms，另一次第一个
    ACK 恰在回收之后到达，32 ms；hz 2 三次都是 646–657 ms（回收在 fork 后 500 ms，读超时仍在 ACK
    后 1 s 到点）。修复后 IT（hz 2）52–68 ms；diskless 模式的全量门控 17 次都是 1–60 ms。
- Redis 7.0.10 上的实测（2026-12-07；Debian bullseye-backports 的
  `redis-server 5:7.0.10-1~bpo11+1`，按签名与哈希校验后解包在 `~/software/redis-7.0/`，不进 PATH；
  放行路径上的九个函数与读过的 7.0.15 源码逐个比对一致。一次性 6390，约 2.4 MB 的 RDB）：
  - 探针（修复时用的那个，脚本不入库）：`+FULLRESYNC` 到 marker 读完 12–22 ms。marker 之后 0 ms
    发出的 ACK 6 次里 4 次当场放行（之后 0.3–0.4 ms 收到第一个字节）、2 次被丢弃——1.5 s 内不放行
    一个字节；5 / 10 / 25 ms 发出的 18 次全部当场放行（ACK 之后 0.2–0.3 ms）；50 / 100 ms 的 6 次
    到达时子进程已被 cron tick 回收，同样当场放行（之后 0.1 ms）。
  - 会话（`SourceReplicationSession`，按 IT 的顺序读完 marker → ACK → 读命令；hz 10、delay 0 的
    80 轮，hz 2 的 20 轮，7.0 默认 delay 5 的 25 轮）：第一个 ACK 105 轮里 38 轮被接受，首批命令
    0–22 ms 后到达；其余 67 轮它早于子进程退出，被丢弃，100 ms 轮询补发的第二个 ACK 全部被接受，
    首批命令在 100 ms 到达，hz 2 下也一样。没有一轮抛出调用方的 1 s 读超时，没有一轮用到第三个
    ACK。master 日志（40 轮）：fork 到管道读完 11–21 ms，fork 到回收 12–121 ms，整段区间里都有，
    不都落在 cron tick 上；就地回收的直接证据是探针里放行紧跟 ACK。
  - IT：`SourceReplicationSessionDisklessTest` 与 `StandaloneSyncTaskRunnerIntegrationTest` 在
    7.0.10 → 7.0.10、5.0.7 → 7.0.10 上全绿（共 12 个用例，2 个需要 Lua / ACL 专用实例而跳过）。
    集群 runner 没有在 7.0 源端上跑。
  - 7.0 的默认配置是 `repl-diskless-sync yes`、`repl-diskless-sync-delay 5`：`PSYNC` 到
    `+FULLRESYNC` 实测 4.5–5.9 s（master 等 5 s 看有没有别的副本可以共用一次 fork），每次 diskless
    全量因此多等 5 s；握手读没有超时，不影响正确性。
  - 顺带发现（由 ADR-041 处理）：7.0.10 → 5.0.7 时 `StandaloneSyncTaskRunnerIntegrationTest`
    执行的 9 个用例全部 `FAILED`，原因只有一句 `target master remained unavailable during full
    restore`——目标端其实可用，只是在拒绝负载，worker 日志里没有它的回复。全量应用走 `RESTORE`，
    worker 把源端 RDB 的版本号写进负载尾部（`RdbStreamParser.toDumpPayload`），7.0 的负载是版本
    10，5.0.7 对每种类型都回 `ERR DUMP payload version or checksum are wrong`；探针把尾部改写成 9
    并重算 CRC 之后，字符串与集合（intset / hashtable）能落地，列表（quicklist2）、哈希与有序
    集合（listpack）、流（listpacks2）回 `ERR Bad data format`——这些编码是 7.0 才有的。即源端
    不低于 7.0 而目标端低于 7.0 时全量无法完成；目标端 6.x 按源码同样不认识这些编码（未实测）。
    这里当时写的"预检查不比对版本"是错的：预检查的 `VERSION_COMPATIBILITY` 一项本来就拦新到旧
    的迁移，平台启动任务还要求十分钟内通过的预检查报告，上面的失败是 IT 直接驱动 runner 才出现
    的。处理与更正见 ADR-041。
- 源端心跳被自己阻塞（2026-12-07 修订第 6 节）。ADR-041 的转码落地之后，一次性实例
  7.0.10 → 5.0.7 上集群 runner IT 的全量都能落地，随后每个用例都在第一批增量上 `BLOCKED`；目标端
  MONITOR 里每秒一条 `SET __redis_ops_sync_hb__:{…} <时间戳> PXAT <毫秒>` 回 `ERR syntax error`
  ——worker 自己的心跳。改成 `SET` 加 `PEXPIRE` 之后（均为一次性实例）：
  - 7.0.10 集群（7521–7523）加 7.0.10 单机源端（6390）→ 5.0.7 集群（7511–7513）加 5.0.7 单机
    目标端（6392）：`ClusterSyncTaskRunnerIntegrationTest` 12 个用例全绿（加第 12 个用例之前
    是 11 个，也全绿），`ClusterSourceFailureIntegrationTest` 5 个、`ClusterBatchRecoveryRedisTest`
    9 个全绿；单机 runner 7.0.10（6390）→ 5.0.7（6391）14 个用例里 11 个执行全绿、
    3 个按前置条件跳过（Lua / ACL 专用实例两个，流一个）。
  - 5.0.7 集群（7501–7503 → 7511–7513）加 7.0.10 单机源端（6391）→ 5.0.7 单机目标端
    （6392）：同上 12 + 5 + 9 个用例全绿。
  - 单机同版本 7.0.10 → 7.0.10：`StandaloneSyncTaskRunnerIntegrationTest`、
    `FencePublicationRedisTest`、`SourceReplicationSessionDisklessTest`、
    `SyncPrecheckSamplingRedisTest`、`TargetBatchRedisTest`、`FullRestoreRejectionRedisTest`
    共 40 个用例，34 个全绿、6 个按前置条件跳过。
  `TargetBatchRedisTest` 的
  `heartbeatIsAPlainSetAndARelativeExpireThatNoSourceHasToRewriteForAnOlderTarget`
  在 5.0.7 与 7.0.10 的目标端上各通过；集群槽位会话（`ClusterTargetBatchRedisTest`）里这条用例
  起初把心跳键写死成单机形式而失败，改成按会话取键（`5366bc2`）。心跳是两条命令，先后到达时
  可能落成两批（`fullySkippedBatchesDeferTheChannelCursorUntilDrain` 撞上过一次：多出一次
  cursor 写，101 字节），该用例改为等通道消费完 master 当前偏移再开测量窗口；worker 不改。
- 被拒记录的口径（2026-12-07 修订第 6 节）。单机 runner 上一条只含 `SET … PXAT` 的批次，目标端
  在 `EXEC` 里才拒绝，记录却是 `after other commands took effect`；现在按批内实际生效的命令数记，
  没有别的命令生效（单命令批，或整批都被拒）是 `nothing applied`。用例：
  `TargetCommandRejectedExceptionTest`（`beside`）、`TargetBatchRedisTest` 的
  `aRefusedCommandIsPartialOnlyBesideCommandsThatTookEffect` 与 `ClusterBatchRecoveryRedisTest` 的
  `refusedCommandIsPartialOnlyBesideCommandsThatTookEffect`（各三种排布，集群的消息带节点）、
  `StandaloneSyncTaskRunnerIntegrationTest` 的
  `aSetexA7xSourceRewroteBlocksATargetWithoutPxatWithTheRecord`（7.0.10 → 5.0.7：`last_error`
  以 `INCR_SYNCING: the target kept refusing a command of the batch: target rejected SET at
  index 0 (ERR, nothing applied)` 结尾，阻塞原因码 `BLOCKED_TARGET_COMMAND_REJECTED`，事件
  `TARGET_COMMAND_REJECTED key=dg:ttl command=SET error=ERR index=0 rejected=1`，目标端上没有
  这个键）；集群侧端到端是 `ClusterSyncTaskRunnerIntegrationTest` 的
  `aSetexA7xSourceRewroteBlocksAClusterTargetBefore62WithTheNodeInTheRecord`（事件带 `node=`，
  `last_error` 以通道的那条细节链结尾）。
- 用例的两个坑（2026-12-07）。其一，"源端静止"不成立：只要有副本挂着，master 每
  `repl-ping-slave-period`（默认 10 秒）经 `replicationFeedSlaves` 向 backlog 写一个 `PING`
  （14 字节），`master_repl_offset` 随之前移；7.x 默认 diskless 的全量还要先等
  `repl-diskless-sync-delay`（默认 5 秒）才 fork，第一个 runner 挂着的这几秒足以收进一个 PING。
  `recoversChannelsTheSourceWroteToWhileTheTaskWasDown` 的三次尝试因此全败
  （`repl_backlog_histlen:14`，MONITOR 里没有心跳写）；现在 `primeChannelsAtRest` 在第一个
  runner 期间把源端的 `repl-ping-slave-period` 调到 3600，之后恢复。worker 不需要为此改动：
  真实副本的行为相同，worker 记的偏移最多落后 master 14 字节，部分重同步照常处理。其二，探针
  留在实例上的东西会进 IT：`compat` 探针在 6390 上 `FUNCTION LOAD` 过一个库，之后两个用例报
  "the source carries a Redis Function library"，`FUNCTION DELETE` 之后恢复。
- 遗留（未改，待定）：单机 runner 的心跳键常量是 `__redis_ops_sync_hb__:<任务号>:standalone`（没有
  `{}`，自初始提交起），而会话写的是 `__redis_ops_sync_hb__:{<任务号>}:standalone`；`CommandPlanner`
  因而当内部键把它跳过——心跳不到目标端（无害），`heartbeatTimestamp` 也取不到，单机任务的
  `timestampLag` 恒为空。改它会改变到达目标端的命令，需要连同相关用例一起定。
  2026-12-08 起心跳整个去掉（[ADR-043](ADR-043-source-offset-watermark.md)），这一项不再存在。
- 打包后的 jar 直驱 runner 的降级端到端（2026-12-07 晚，一次性集群 7.0.10 三主 → 5.0.7 三主：全量、
  增量、暂停恢复、`FINISH`、27 种被拒的写入，结果在 ADR-041 落地与验证）里看到一处观测上的偏差
  （未改）：通道行的 `received` / `applied` 每秒最多上报一次，读循环在命令入队之后、应用之前先
  上报，应用之后的那次被节流挡掉；追平后的空闲任务上，多数采样的已应用偏移比已收到少一个心跳
  （96 字节）。checkpoint 与指标不受影响（指标按实时计数器算差值），只是通道行看起来总差一点。
- 验证：`mvn clean verify`（含 spotless）。本机 Redis 5.0.7 上 `TargetBatchThroughputRedisTest`
  （`SYNC_BATCH_BENCHMARK_REDIS`）：v3 `apply` 与手写的"只有成功事务"路径持平（100 批
  17–31 ms，ratio 0.65–1.0），即每批约 3 次往返、不再有 pending 的额外往返。

文档：本文；`docs/sync-design-analysis.md` 中 pending 的段落；monorepo 侧见附录。

## 附录：回归 monorepo 时的文档修订清单

行号为 2026-12-03 的 monorepo 状态，搬运前重新核对。

- 本文搬到 `docs/adr/ADR-040-target-two-key-replay-model.md`，`docs/adr/README.md` 加索引。
- 旧 ADR 加 superseded-by 链接（不改结论）：ADR-002 L14-16、L22-23；ADR-025 L44-47；
  ADR-026 L21。
- `docs/sync-target-batch-confirmation.md`：协议表 L18-22、故障规则 L30-44、状态行 L3、
  L76-77、L88-97、L122-124、L133 → 按本文重写，或标 Superseded 指向 ADR-040。
- `docs/architecture-contract.md` §3 L53-55、§4 L69-76、§8 L131-137。
- `docs/sync-worker-lifecycle.md` L157、L306-307、L320-321、L528-530；
  `sync-worker-failure-takeover.md`；`sync-operations-runbook.md` L26、L41-44、L62、L89；
  `sync-business-key-delivery.md` L42-51；`sync-design-analysis.md` L77-80；
  `sync-source-transactions-v3.md` L23、L30、L64；`sync-multi-key-v2.md` L41；
  `sync-redis5-transactions.md` L10；`sync-worker-deployment.md`（能力版本 3 与升级流程）。
- `phase1-tasks.md`、`architecture.md`、`reports/` 中对 pending 的提法逐一核对。
