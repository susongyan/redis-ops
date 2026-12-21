# ADR-053：相对 TTL 命令按源端时钟改写为绝对过期时间

- 状态：Accepted
- 日期：2026-12-18（第二阶段：逐条精确、跨重启落盘、TIME 降频，同日）
- 决策者：Redis Governance Platform
- 关联契约：ADR-045（降级迁移的增量命令改写，同一接缝）、ADR-043（源端只读连接与 `INFO replication`
  水位）、ADR-049（`IncrementalInbox`：队列与 spool 两条交付路径）、ADR-047（epoch 目录）、ADR-048
  （spool 记录格式不变）。涉及 `RelativeExpiryRewriter`（新）、`CommandPlanner`/`CommandPlan`、
  `TargetDialectRewriter`、`TargetEncodingResolver`、`SourceOffsetWatermark`、`TargetCommandSession`、
  `IncrementalInbox`、`ReceiveTimeJournal`（新）、`EncryptedSpool`、`StandaloneSyncTaskRunner`、
  `ClusterSyncTaskRunner`、`StandaloneSyncTaskRunnerFactory`。

## 背景

线上任务（源 Redis < 7.0，三主 `.217/.218/.219`）在积压期间，目标键的过期时间比源端晚 100 多秒、
各键不一致。根因：Redis 7.0 之前的版本把 `EXPIRE key s`、`PEXPIRE key ms`、`SET key v EX|PX n`
（6.2 起）、`SETEX`/`PSETEX` 按客户端给的**相对时长**原样传播，复制端在**应用时刻**起算——每把键的
偏移 = 该命令被应用时写线程的落后量。全量走 `RESTORE … ABSTTL`，是绝对时间，无偏移；已偏移的键
不会自愈。7.0 起源端自己改写成 `PEXPIREAT` / `SET … PXAT`，所以只有 < 7.0 的源有这个问题。积压越大
偏移越大：带宽限速 100 MiB/s 时观测到上百秒；锁、验证码、会话这类短 TTL 键在目标上多活这么久。

## 决策

worker 在计划层、命令到目标之前，把相对 TTL 命令改写为**以源端时钟为准的绝对时刻**，时刻 = 读线程
**收到该命令**时源端的钟。第一阶段把偏移从"写线程的落后量"降到"采样节拍"，队列路径仍取 apply 时刻、
重启后环是空的。第二阶段按三点收口：**只在启动/恢复时读一次源端时钟、之后降频刷新**；**命令在队列或
spool 里等多久都按它到达 worker 的时刻改写**，跨重启也不变；**只遇到过期命令才记时间**。纯 worker
改动：零 DDL、零契约变更、零 spool 记录格式变更，epoch 目录里多一个**密封**边车文件，旧 jar 无感；
platform/前端不动；混部安全（旧 worker 只是继续有偏移，不会读坏数据）。

1. **改写器 `RelativeExpiryRewriter`**（sync-protocol，纯函数、绝不抛）。T = 源端在该命令被 worker
   **收到**时的时刻——晚界，目标键不会先于源端过期。

   | 源命令 | 目标 ≥ 6.2 | 目标 < 6.2 |
   |---|---|---|
   | `EXPIRE k s` / `PEXPIRE k ms`（3 参数） | `PEXPIREAT k T+ms` | 同左 |
   | `SETEX k s v` / `PSETEX k ms v` / `SET k v EX|PX n` | `SET k v PXAT T+ms` | `SET k v` + `PEXPIREAT k T+ms` |
   | `SET k v … EX|PX n … XX` | 原位把这一对换成 `PXAT T+ms`，条件语义原子保留 | `SET k v XX` + `PEXPIREAT k T+ms` |
   | `SET k v … EX|PX n … NX` / 带 `GET` | 同上（原位 `PXAT`） | **不动**（见残留） |
   | `RESTORE k ttl payload [opts]`，ttl > 0 且无 `ABSTTL` | ttl 换成 `T+ms`，追加 `ABSTTL` | 同左 |

   已是绝对形式的（`EXPIREAT`/`PEXPIREAT`/`EXAT`/`PXAT`/`KEEPTTL`）、数字不成 long、`T < 0`、乘加溢出
   一律不动；动词大小写不敏感（Lua 传播可能是小写）；拆出的命令复制原 slot 与原命令的
   `sourceEndOffset`。`carriesRelativeTtl(ReplicationCommand)` 是"这条命令带相对 TTL"的唯一谓词，
   改写器与接收时间索引（决策 3）共用，所以索引的范围 ⊇ 改写的范围。只在遇到候选命令时才问源端
   时钟，`rewrite(plan, LongUnaryOperator)` 让**每条候选按自己的 `sourceEndOffset` 各问一次**，没有
   相对 TTL 的流零开销。先于 `TargetDialectRewriter`（ADR-045）应用，四种版本组合都成立（5.x→5.x 拆两
   条、5.x→≥ 6.2 用 `PXAT`、6.2→5.x 先拆再由方言处理、7.x→5.x 本改写器不动）。

2. **源端时钟（降频）**：`SourceOffsetWatermark` 在读线程的**第一次 `read()`**、每次 `reset()`（重连、
   换主）之后的第一次 `read()`，以及此后**至多每 60 s** 一次，在 `INFO replication` 之后同一只读连接上
   发 `TIME`（3 s 超时），`offset = sourceMs + rtt/2 − localMs`。差值是两个走时的钟之差，以 ppm 漂移，
   60 s 内至多几毫秒；60 s 刷一次只为兜住本机 NTP 步进。原地 PAUSE→RESUME 不重取：读线程暂停期间
   照常收命令、记样本，读数最多 60 s 旧。**尽力而为**：`TIME` 失败不动 INFO 的结果、不退避、不发事件，
   只计 `sync_source_clock_unavailable_total{channel}` 并保留上一次读数，下一次 `read()`（1 s 后）再试；
   INFO 失败则不问 TIME；连接断了就一并丢掉，让下一次读重开。

3. **接收时间索引（逐条精确）**：`IncrementalInbox.publish` 在锁内 `received.set` 之后记样本——
   - 命中 `carriesRelativeTtl` 的命令 → **无条件**记 `(endOffset, t)`，逐条精确（谓词在锁外用
     `rawArguments()` 求，不克隆参数）；
   - 其他命令距上一个样本 ≥ 250 ms → 记一个节拍样本（每通道至多 4 个/s），只作环满对折后的兜底；
     未到节拍的非候选命令零成本（一次动词判断 + 一次 `nanoTime`）。
   - **存什么**：采样时有读数 → 存**源端时刻** `local + (source − local)`，差值在采样时冻结，落盘后与
     主机无关；没有读数（进程启动到第一次 `TIME` 回来之间的几条）→ 存 `-(local + 2)`，查询时用现读数
     补上，不把 −1 烤进样本。
   - **按已应用截头**：每次记样本前丢掉 `offset ≤ applied` 的样本。会被查询的只有未应用的命令（队列、
     spool 回放、事务），它们的 offset 必 > applied；环只装活窗口，追平态几乎为空，积压期才增长。
   - **环满对折**：32,768 项（每通道 512 KiB）满了保留每对里较新的一个，继续逐条记；晚度 = 相邻保留
     样本的跨度 × 2^k（k = 对折次数）。有 250 ms 节拍在，繁忙流下环覆盖 ≥ 2.3 h 才开始对折，之后积压
     每翻一倍晚度翻一倍（10 h 积压最老的样本晚 ≤ 2 s，24 h ≤ 4 s）；TTL 密集的流更细。对折 O(N)，但每
     N/2 个样本才一次，摊还 O(1)。
   - **倒退清环**：`endOffset < 最新样本` → 清环（ADR-052 同 epoch 重做全量、源换节点），与现在一致。
   - **查询** `sourceTimeMillis(endOffset)`：环空 / 早于最老样本 → `-1`；晚于最新样本 → 源端的"现在"
     （无读数 → `-1`）；否则二分取**第一个 offset ≥ endOffset 的样本**再解码——命令绝不按早于它到达的
     时刻改写，两个样本之间的命令归后一个样本。
   - 开关现读：`newInbox()` 传 `BooleanSupplier`（`absoluteExpiryEnabled`）与读数 `LongSupplier`
     （`watermark`，为 null → 无读数）；关 → 不采样，查询恒 `-1`。

4. **跨重启落盘：密封边车 `receive-times.bin`**。
   - `EncryptedSpool.readSidecar/writeSidecar`：AES_GCM 时文件 = 12 字节 IV + `seal(iv, aad("sidecar:"
     + name), plain)`，与段同一把密钥，加密目录里不留明文的 offset/时间；NONE 时明文。写法照
     `saveFullMetadata`：`.tmp` → `Files.move(ATOMIC_MOVE, REPLACE_EXISTING)`，`durable` 时 `force` +
     `fsyncDirectory`。`directoryBytes()` 不计 `receive-times.*`（边车与 `.tmp` 都在 spool 限额之外）；
     `wipeFreshEpochDirectory()` 连它一起清；旧 jar 忽略该文件。
   - `ReceiveTimeJournal`（runtime 包，只管记录格式）：`RDT1` + int 数量 + N × (long endOffset, long
     时刻)，只写环里的 `clockCount` 条。加载校验：数量 ≤ 环容量、offset 严格递增、时刻 ≠ −1；魔数不对、
     解封失败、任何不符 → 当作空并计数。
   - **周期快照**：`publish()` 解锁后，距上次落盘 ≥ 5 s 且有新样本 → 锁内编码、锁外 `writeSidecar(…,
     false)`（读线程，≤ 512 KiB 进 page cache，不 fsync）。进程被 kill -9 不丢 page cache；只有机器掉电
     或内核崩溃才丢最后几秒的样本。
   - **停机** `inbox.close()`（幂等、任何线程可调、绝不抛）：锁内置 `closed`（之后 `publish` 不采样、不
     落盘）并编码，锁外 `writeSidecar(…, true)`。调用点在两个 runner 的 `closeQuietly(spool)` **之前**
     ——`spool.close()` 把密钥清零，而清零的密钥仍能封出文件，只是谁也打不开；所以 `writeSidecar` 在
     spool 关闭后直接拒绝（IOException，计数）。`freshFullOnResume` 不调 `close()`（目录已清、新流）。
   - **加载** `inbox.load()`：集群在 `initialize()` 的 `spool.prepare()` 之后，单机在 `openSpool()` 的
     `newInbox()` 之后；只保留 `offset ≤ spool.durableEndOffset()`（≥ 0 时）的样本——kill -9 未刷盘的
     尾巴会被截掉、源端从 durableEnd 重发，样本若越过它会触发倒退清环。
   - 失败只计 `sync_receive_time_journal_failed_total{channel}` + WARN（每分钟至多一条），不影响任务：
     丢的只是重启后那一段的精度，退回第一阶段的相对。

5. **接入**：两个 runner 在 `prepare()` 解析目标方言后构造 runner 级改写器（`TargetDialect` 新增第三
   分量 `targetSupportsSetAbsoluteTtl` = 最低版本目标 master ≥ 6.2）；四个计划层调用点各加一行：
   `withAbsoluteExpiry(plan, endOffset)` → `rewriter.rewrite(plan, offset -> sourceTimeFor(offset >= 0 ?
   offset : endOffset))`，再 `rewriteForTarget(dialectRewriter, plan)`。`CommandPlan.PlannedCommand` 带源
   命令的 `sourceEndOffset`（`CommandPlanner` 从源命令取，MSET/DEL/UNLINK 拆分各自继承，两个改写器
   新造的命令复制），所以**事务内每条命令各用自己的接收时刻**；没有 offset 的（两参构造器、`-1`）
   用单元末尾 offset 兜底。`sourceTimeFor` 直接返回 `inbox.sourceTimeMillis`；`-1` → 不改写。计数器：
   `sync_absolute_expiry_rewritten_total{channel}`（改写条数）、`sync_absolute_expiry_unavailable_total
   {channel}`（看到相对 TTL 但没有可用时间的条数）。

6. **开关**：`sync.engine.absolute-expiry`（默认 `true`，环境变量 `SYNC_ENGINE_ABSOLUTE_EXPIRY`），
   工厂 `configureAbsoluteExpiry(boolean)` 透传两个 runner；不调 `prepare()` 的单测行为不变（改写器
   初值 `DISABLED`）。

## 后果

- 目标键的过期时刻与源端对齐到读线程的接收时刻：追平态偏移为 0（队列里的每条 TTL 命令有自己的样本，
  不再取 apply 时刻的 now）；积压期晚度有上界；重启 / 升级（PAUSE→升级→RESUME）期间积压的命令回放
  时保持绝对；事务内逐条。
- 目标 < 6.2 时 `SETEX`/`SET … EX`（含 `XX`）拆成两条：同一节点 pipeline 里相邻但不原子，与 ADR-045
  的拆分相同（重发整组、目标恰在两条之间崩溃才会留下无 TTL 的键）。事务单元最多膨胀一倍（10k 条/
  16 MB → 20k 条），普通批的 1→2 展开计入既有的事后体积检查。
- 每通道每分钟多一条 `TIME`（`INFO` 仍每秒一条）；每通道 512 KiB 采样环 + ≤ 512 KiB 边车；epoch
  目录多一个文件；停机多一次 ≤ 512 KiB 的 fsync 写。
- 混部：新旧 worker 各自按自己的逻辑写，无格式差异；旧 worker 不读也不写边车，它运行的那段时间回放
  的命令保持相对——发版须全量升级 worker 才能全程保持。

## 残留

- **Lua 脚本内部的相对过期**：源端 < 7.0 默认按脚本复制，流里只有 `EVALSHA`。源端可动态
  `CONFIG SET lua-replicate-commands yes` 或升到 7.0——源端配置不在 worker 手里。
- **< 6.2 目标上的 `SET … NX`（及带 `GET` 的）**保持相对：复制流里的 `SET … NX` 都是源端成功的，但
  目标的同名键可能还没过期（晚界内）——拆开后 `SET NX` 空操作而 `PEXPIREAT` 会把**旧值**的 TTL 刷成
  整段新时长，锁场景下目标多活一个 TTL 且值是旧的；不拆则旧值在 ≤ 晚度内自然过期。Lua 备选（`EVAL`
  原子 `SET NX` + `PEXPIREAT`）要往目标发 EVAL、涉及 ACL，另议。
- **对折后的老样本**：积压超过环容量后最老的样本晚度随积压对数增长（繁忙流 10 h ≤ 2 s）；对折样本之后
  紧跟空闲段时把空闲段也算进去。
- **早于最老保留样本的命令**（重启后 spool 里比边车最老样本更早的段、对折丢掉且后面没有保留样本的）
  → 相对，`sync_absolute_expiry_unavailable_total` 可见。
- 读线程自身落后（spool ≥ 90% 背压、源端输出缓冲）时，误差 = 读线程的落后量。
- 已偏移的存量键不修复（等过期或重做全量；"目标 PTTL 对账"另议）。
- 机器掉电 / 内核崩溃丢最后 ≤ 5 s 的样本（进程被 kill 不丢）；本机时钟被 NTP 步进后、下一次 `TIME`
  （≤ 60 s）之前记的样本带步进量的误差。

## 替代方案与取舍

1. spool 记录带接收时间戳：改格式，旧 worker 会截残尾（ADR-048 已否决）。
2. 应用后对目标做 PTTL 对账：逐键读源，代价无界，只能修存量。
3. 永远拆两条：≥ 6.2 目标白付一倍命令数，丢掉 `PXAT` 的原子性。
4. 用 `estimatedLagSeconds` 估：秒级、按批不按键。
5. 源升到 7.0：不在我们手里。
6. 每条 TTL 命令发一次 `TIME`：读线程上每条一次往返，源端 QPS 与读线程延迟都翻倍；差值以 ppm 漂移，
   60 s 一次足够。
7. 边车明文：加密目录里不留明文的 offset/时间；与段同一把密钥封装不额外管密钥。
8. 边车每次落盘都 fsync：每几秒一次额外 fsync，只换来 kill -9 下的最后 5 s——而 kill -9 本就不丢
   page cache。

## 落地与验证

- 单测：`RelativeExpiryRewriterTest`（表格每一格的输出参数、`carriesRelativeTtl` 与改写范围对所有形式
  一致、`XX` 拆分 / `NX` 不计候选 / `GET` 不动、slot 复制、按命令各用自己的 offset、拆分与原位改写后
  `sourceEndOffset` 保留、小写动词、溢出不抛、同一实例、`DISABLED` 零开销、没有候选零查询）；
  `CommandPlannerTest` / `TargetDialectRewriterTest`（`sourceEndOffset` 带入与复制）；
  `SourceOffsetWatermarkTest`（首次 `read()` 即取、60 s 后再取、失败保留读数并下一秒重试、`reset()`
  后重取、INFO 失败不问 TIME、关闭后的回复不发布）；`TargetCommandSessionReplicationOffsetTest`
  （`TIME` 解析与非 TIME 回复）；`IncrementalInboxTest`（TTL 命令逐条精确、其他按节拍、两个样本之间
  归后一个、早于最老 → −1、对折仍是晚界、倒退清环、无读数样本由现读数补、按 `applied` 截头、5 s 落盘
  / 重开读回 / 按 durableEnd 截尾 / `close()` 落盘幂等 / 坏文件当作空并计数 / 写不进只计数 / 开关关
  全 −1）；`ReceiveTimeJournalTest`（新：往返、只写 count 条、残缺/坏魔数/乱序 → 空）；
  `EncryptedSpoolTest` +2（边车密封或明文、不计 spool 限额）；`TargetEncodingResolverTest`（第三分量）；
  `StandaloneSyncTaskRunnerFactoryTest`（开关透传两个 runner、默认开）。
- 集成验证（PTTL 对比；暂停→重启→RESUME 后回放保持绝对）在发版前于测试环境做：暂停期间写
  `SET … EX` 后 RESUME，追平后源/目标 `PTTL` 差 ≤ 1.5 s；开关关上作反向对照。
- 发版：零 DDL；只升级 worker，须全量升级；开关可随时关回。
