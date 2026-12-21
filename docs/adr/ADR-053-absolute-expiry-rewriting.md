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
   - **周期快照**（2026-12-19 修订）：边车跟 spool 的 **fsync 定时器**走——`EncryptedSpool.flushOnTimer()`
     在每次 fdatasync 之后调监听器，收件箱有新样本就锁内编码、锁外 `writeSidecar(…, false)`（≤ 512 KiB
     进 page cache，不 fsync）；读线程 `publish()` 解锁后另有 ≥ 5 s 一次的兜底（`fsync-interval-ms: 0`
     没有定时器、或定时器卡住时仍有 5 s 的界）。索引因此和定时器刚做成持久的数据一样新，空闲尾巴的最后
     几条样本也不必等下一条命令。写失败不算已写：下一拍重试、`close()` 补写；三个写方（读线程、定时器、
     关闭）由 `sidecarWrite` 监视器串行，关闭先等在途的写结束再定"还没写的"，关闭后的非持久写直接放弃。
   - **停机** `inbox.close()`（幂等、任何线程可调、绝不抛）：锁内置 `closed`（之后 `publish` 不采样、不
     落盘）并编码，锁外 `writeSidecar(…, true)`。调用点在两个 runner 的 `closeQuietly(spool)` **之前**
     ——`spool.close()` 把密钥清零，而清零的密钥仍能封出文件，只是谁也打不开；所以 `writeSidecar` 在
     spool 关闭后直接拒绝（IOException，计数）。`freshFullOnResume` 不调 `close()`（目录已清、新流）。
   - **加载** `inbox.load()`：集群在 `initialize()` 的 `spool.prepare()` 之后，单机在 `openSpool()` 的
     `newInbox()` 之后；只保留 `offset ≤ spool.durableEndOffset()`（≥ 0 时）的样本——kill -9 未刷盘的
     尾巴会被截掉、源端从 durableEnd 重发，样本若越过它会触发倒退清环。
   - **丢失段（2026-12-19 修订）**：读回的最新样本之后到 durableEnd 之间，是上一个进程落了盘、没来得及
     写进边车就被 kill -9 带走的命令（源端从 durableEnd 续传，不会再发这一段）。这一段不再按"重启时的
     源端时钟"定，而按**上一个进程最后一次 append 的时刻**（`EncryptedSpool.lastAppendMillis()`：
     `prepare()` 在截残尾**之前**读各段文件的 mtime——截断会把它盖成 now；kill -9 后 mtime 在页缓存里，
     fdatasync 过的在盘上，因为 append 改 i_size、inode 随数据一起落）。它是这一段每条命令接收时刻的
     **晚界**（段里最后一条是它自己的时刻，早几条最多晚一个 flush 的时长），再夹在 [边车最新样本的时刻,
     源端时钟 now] 之间：段文件时间比 now 还晚（目录被不带时间属性地拷贝过）→ now；比最新样本还早
     （时钟被步进）→ 最新样本；无读数 → −1；段文件时间未知 → now（原行为）。有精确样本的命令仍用
     自己的样本；倒退清环时一并清掉；没有边车（旧版本留下的积压）时整段都按它定，也比 now 准。
   - 失败只计 `sync_receive_time_journal_failed_total{channel}` + WARN（每分钟至多一条），不影响任务；
     下一拍重试，只有一直写不进才丢重启后那一段的精度（按丢失段处理，见上）。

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
  紧跟空闲段时把空闲段也算进去。**TTL 密集的流不成立**：环只留最近 ≈ 245k 个样本，更早的命令查不到样本、
  保持相对——2026-12-20 活体发现，见文末"修订待定"。
- **早于最老保留样本的命令**（重启后 spool 里比边车最老样本更早的段、对折丢掉且后面没有保留样本的）
  → 相对，`sync_absolute_expiry_unavailable_total` 可见。重启后还有四种，前三种都是"最老样本在往前挪"：游标后
  一代之内没有样本；重发流的样本把盘上积压的样本挤稀、最老样本被推到写线程前面；之后每次 PING 把环修剪
  到已应用 offset 之上第一个幸存样本留下的缺口；第四种是丢失段起点之前的一小段——边车最新样本被对折掉
  时，它之前几条命令查到的"第一个样本"是重发流的，按重发时刻——2026-12-20 活体 ⑦ 三次量到（151,206 条里
  1,116 条；147,302 条里 4,017 条；147,203 条里 487 条），见文末"晚补充"。
- 读线程自身落后（spool ≥ 90% 背压、源端输出缓冲）时，误差 = 读线程的落后量。
- 已偏移的存量键不修复（等过期或重做全量；"目标 PTTL 对账"另议）。
- **kill -9 / 掉电的最后一段**（2026-12-19 修订后）：定时器每拍先 fdatasync 再写边车，所以进程被 kill -9
  丢的只是"这一拍 fdatasync 与边车写之间"那几微秒里的样本，加上边车写不进 / `fsync-interval-ms: 0`
  （读线程 5 s 兜底）/ 机器掉电（边车没 fsync）时最多一拍的样本；这一段按上一个进程最后一次 append 的
  时刻定（晚界 ≤ 一拍 = 200 ms，默认配置下），不再是"重启时的 now"（本机活体实测原为 +16.5 s）。
  边车每次定时器落盘**不** fsync：`FSYNC_TIMER` 是全进程一根线程，多一个 fsync 会把有效周期拉长，
  掉电的那一拍由上面的晚界兜住。本机时钟被 NTP 步进后、下一次 `TIME`（≤ 60 s）之前记的样本带步进量的误差。

## 替代方案与取舍

1. spool 记录带接收时间戳：改格式，旧 worker 会截残尾（ADR-048 已否决）。
2. 应用后对目标做 PTTL 对账：逐键读源，代价无界，只能修存量。
3. 永远拆两条：≥ 6.2 目标白付一倍命令数，丢掉 `PXAT` 的原子性。
4. 用 `estimatedLagSeconds` 估：秒级、按批不按键。
5. 源升到 7.0：不在我们手里。
6. 每条 TTL 命令发一次 `TIME`：读线程上每条一次往返，源端 QPS 与读线程延迟都翻倍；差值以 ppm 漂移，
   60 s 一次足够。
7. 边车明文：加密目录里不留明文的 offset/时间；与段同一把密钥封装不额外管密钥。
8. 边车每次落盘都 fsync：每几秒一次额外 fsync，只换来掉电下的最后 5 s——而 kill -9 本就不丢
   page cache。（2026-12-19 起边车跟 fsync 定时器每拍写，更不该再加 fsync：全进程只有一根定时器线程，
   多通道下每拍多出的 fsync 会把有效周期拉长；掉电丢的那一拍按"丢失段"定。）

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
  全 −1；**2026-12-19 +6**：定时器每拍落盘与空闲尾巴 / 写不进下一拍重试、关闭补写 / 丢失段按最后
  append 定而不按重启时的 now / 夹在 [最新样本, now] 之间、无读数 −1 / 没有边车整段按它 / 倒退清环
  连丢失段一起清）；`ReceiveTimeJournalTest`（新：往返、只写 count 条、残缺/坏魔数/乱序 → 空）；
  `EncryptedSpoolTest` +2（边车密封或明文、不计 spool 限额；**2026-12-19 再 +2**：定时器监听器在每次
  flush 之后跑、监听器抛异常不拖停定时器；`lastAppendMillis` 在截残尾之前读、全新目录 −1、干净关闭照读）；
  `TargetEncodingResolverTest`（第三分量）；
  `StandaloneSyncTaskRunnerFactoryTest`（开关透传两个 runner、默认开）。
- 集成验证（PTTL 对比；暂停→重启→RESUME 后回放保持绝对）：2026-12-19 本机活体（Redis 5→5、5→7、
  7→5、7→7 回环）结果见下文"活体"节；测试环境的发版前验证仍是：暂停期间写 `SET … EX` 后 RESUME，
  追平后源/目标 `PTTL` 差 ≤ 1.5 s；开关关上作反向对照。
- 发版：零 DDL；只升级 worker，须全量升级；开关可随时关回。

## 修订 2026-12-19：kill -9 残留

**Why:** 本机活体（下面的 S5）量到：worker 被 kill -9 后，停前最后几秒写的键在目标上多活 +16.5 s——
那几条命令的样本只在上一个进程的内存里（边车 5 s 才写一次），重启回放时查不到样本，按"源端时钟 now"
定，于是晚了一个停机时长。

**做了两件事**（`IncrementalInbox` / `EncryptedSpool`，零格式变更、零 DDL、新旧 worker 可混部）：

- **A. 边车跟 fsync 定时器走**：`flushOnTimer()` 的 fdatasync 之后调监听器，收件箱有新样本就写边车
  （page cache，不 fsync）；读线程的 5 s 节拍保留为兜底。写失败不算已写（`notedVersion`/`writtenVersion`
  计数），下一拍重试、`close()` 补写；`sidecarWrite` 监视器串行三个写方，关闭后的写直接放弃，`freshFullOnResume`
  里 spool 先关不再误计失败。代价：环满（未应用的样本 ≥ 32,768 条）时每通道每拍写 ≤ 512 KiB 进 page
  cache（12 通道 ≈ 30 MiB/s 的写放大，与 spool 本身相比可忽略；AES_GCM 下本机无 AES-NI 封一次 ≈ 11 ms，
  多通道会占定时器线程，线上有 AES-NI 可忽略）。
- **B. 丢失段按最后一次 append 定**：`load()` 记下 (边车最新样本, durableEnd] 为丢失段；查询落在其中
  时按 `EncryptedSpool.lastAppendMillis()`（`prepare()` 截残尾之前读的段文件 mtime）定，夹在
  [最新样本时刻, now] 之间（见上文第 4 节）。没选"按更早的那条样本定"：空闲流里单独一条 TTL 命令、
  几秒内被 kill，按更早样本定会早几小时 → 目标上的键被提前删掉；mtime 是安全的晚界。

**效果**：kill -9 后残留 = 一拍（200 ms）以内的晚度，停机期间源端写的键仍多活一个停机时长（固有）。

**活体（2026-12-19，本机回环，runner 级 harness，`logs/` 在 `/home/pc/workspace/bench/live054`）**：

| 场景 | 目标 PTTL − 源 PTTL（Redis 5 源 → 5 目标） |
|---|---|
| S1 追平态 | +0…+7 ms |
| S2 积压 10 s（2000/s）后追平 | +157…+161 ms |
| S3 PAUSE 15 s 后 RESUME | +71…+73 ms |
| S4 优雅停机 15 s（停前 g / 停机期间 d） | +85…+88 / +15,030 |
| S5 kill -9（修订前；c1 = 停前 6 s、c2 = kill 前 1.5 s、c3 = 停机期间） | −1…+0 / **+16,551…+16,570** / +15,035…+15,037 |
| S5' 真 kill -9（修订后；c1 = 停前 6 s、c2 = kill 前 0.18 s、cz = kill 前 17 ms、c3 = 停机期间），默认 200 ms 拍，kill 前那一拍落在 c2 之后 | +2…+6 / −2…0 / **+1…+4** / +16,283…+16,286 |
| S5' 同上，默认拍，那一拍没赶上（最近一拍在 c2 之前、下一拍在 kill 之后） | +0…+8 / **+162…+165** / **−1…+2** / +16,236…+16,239 |
| S5' 同上，fsync 拍调到 2000 ms | +8…+9 / **+155…+157** / **−1…0** / +16,248…+16,254 |
| S6 开关关掉（反向对照） | ≈ 积压时长 +9.8…+10 s |

Redis 7 源的传播流本就是绝对时间（`rewritten=0`，全 ≈0）。

**S5' 的做法与读法**：worker 跑在子 JVM 里（`LiveChild`，runner 级、不接平台），控制文件在 = PAUSE
（写线程停、读线程照读进 spool）；c1 写完 6 s 后写 c2、再过 17 ms 写 cz，随即 `kill -9`（退出码 137；边车
的最后一次 append 落在 kill 前 ≈20 ms），停机 16 s 期间写 c3，第二个子 JVM 在同一目录 `resume`：
`RECOVERING_PSYNC`（`sync_partial_ok` +1、`sync_full` 不变）→ `RECOVERING_SPOOL` 回放丢失段。

- 默认 200 ms 拍、kill 前那一拍落在 c2 之后（边车 22 个样本，最新一个就是 c2 的最后一条 TTL 命令，
  kill 前 183 ms 记的）：c2 用自己的样本（−2…0），cz 的样本随进程丢了 → 按最后一次 append 定：
  **+1…+4 ms**（修订前 +16.5 s）。
- 默认拍、那一拍没赶上（最近一拍在 c2 之前、下一拍在 kill 之后；边车只有 12 个样本、最新在 c1 里）：
  c2 也落在丢失段里，按 cz 的 append 定 → **晚 162–165 ms = 这两条命令的间隔**；cz 按自己的 append
  定（−1…+2 ms）。两种情况都在一拍以内：一条 TTL 命令的样本要么在下一拍落盘，要么按丢失段里它
  之后那条命令的 append 定——最多晚到下一拍。
- 拍调到 2000 ms：边车只写到 c1（最新样本在 kill 前 6.2 s），c2 与 cz 都落在丢失段里。cz 按自己的
  append 定（−1…0 ms）；c2 按 cz 的 append 定 → **晚 155–157 ms**，同上；段文件 mtime 比真实 append
  早 ≤ 一个内核时钟拍（本机 HZ=250 → 4 ms）。
- 以上都是 B 的晚界在起作用：宁可让目标上的键多活这几十到两百毫秒，也不按"更早的样本"定而提前删键。
- c3 与 `SET … NX`（< 6.2 目标不改写）仍晚一个停机时长：固有，不在这两件事的范围内。

**高速率下 kill -9 → 续传**（生产默认：段 256 MiB、fsync 200 ms / 64 MiB 批、限速 50k ops/s、spool
限额 8 GiB）：50 万个底数键全量之后以 ≈50 万条/s 灌 `hr:*`，读线程收到 32.5 MB、写线程应用到 7.1 MB
（spool 47.9 MB）时 `kill -9`，源端再写 2 s（共 246.5 万条、master 偏移 148.3 MB）；随后起第二个
子 JVM，kill 后 ≈3.9 s 从 **32,559,263** 续传（被杀进程日志里最后一个收到偏移之后 2,360 字节，即
durableEnd），`RECOVERING_PSYNC` → `RECOVERING_SPOOL`：从 backlog 重发 110.3 MB（71.7 MB 是 kill
之后写的、38.6 MB 是 kill 时读线程还没取走的），读线程 7.9 s 取完（≈14.6 MB/s），写线程按限速回放
141.2 MB，kill 后 ≈51 s 追平（`sync_full` 2→2 不变、`sync_partial_ok` 1→2）；spool 峰值 ≈227 MB
（继承的 50 MB 段 + 新段 177 MB），继承段应用过后降到 176.9 MB；目标 296.5 万键 = 源，抽样 3,500
个值 0 个不一致。这是一轮的数字；另一轮同量级（从 33,453,762 续传、重发 112.1 MB、读线程 8.2 s
取完、kill 后 ≈52 s 追平、301 万键一致）。

**顺带发现的一个产品侧隐患（2026-12-19 已修，方案 1）**：同一测试第一次跑时 harness 把 spool 限额照抄成 64 MiB，
读线程在 90% 背压处（`spool.bytes() ≥ 0.9 × 限额`）永久暂停、既不失败也不出事件（实测冻在 spool=60,398,023
字节、received 71,075,012）——空间只由 prune 删**已关闭**的段释放，而活动段只在下一条记录放不下时才轮转
（默认 256 MiB），所以限额 < 284 MiB（= 256 MiB ÷ 0.9）时活动段能独自越过 90% 线。生产默认 50 GiB 不会碰到；
platform 侧任何正数都收。读代码发现只封段还不够活，一并改了四处，外加 cluster 一处对齐（零 DDL、零契约、
零 spool 格式变更）：

1. **暂停时封掉活动段**（`EncryptedSpool.sealActiveSegment()`）：按轮转的方式关掉——强制 fdatasync、段尾记入
   `segmentTails`，不开新段（下一次 append 自然开，不留空文件）；没写过或已关闭时是空操作。applier 应用到段尾
   后 prune 即可删除，空间回来读线程继续。每次等待多一次 fdatasync，每个"暂停→恢复"周期多一次建段 + 目录 fsync。
2. **只在事务外暂停**：读循环只在 `!inbox.insideTransaction()` 时看 90% 线。否则封掉的段尾落在未闭合的 MULTI
   里——命令被 `transactionBatcher` 缓存、`applied` 不推进、prune 永不删，而 EXEC 又没读，照样冻死。事务余下
   部分照读，越线幅度以事务剩余大小为界，由 90% 线留的 10% 兜着；余下部分 > 10% 限额走第 4 条。
3. **空闲时也 prune**：携带批次之后的 prune 有 1 s 节流（250 ms 一批的节拍下多数时候被节流掉），而那之后
   `deferredCursor` 不脏、空闲分支原本只刷游标——封掉的段应用完后没人删。两个 runner 的 apply 循环空闲分支各加
   一次 prune（standalone `pruneSpoolThrottled()`，cluster `spool.pruneCommandsThrough(persisted)`），节拍仍 ≤1
   次/秒。PAUSE 期间不 prune（那时没有东西会变成可删）。
4. **硬限改为写前检查并 BLOCKED**：原先 `ensureLimit()` 在**写入并计数之后**抛 `IllegalStateException`，落进
   读循环的 `catch (Exception)` → `reconnect()` → 在未推进的 `receivedOffset` 处 PSYNC → 同一条记录再 append →
   再抛。活体（修复前的代码树 `68446c9`，512 KiB 限额、5,000 条小命令后跟一条 230 KB 的事务）：任务停在
   INCR_SYNCING、lastError="source read interrupted: IllegalStateException: sync spool limit exceeded"、
   永不到 BLOCKED，spool 以 ≈118 MB/s 增长（11.5 s 内 40 MB → 1.4 GB，回环下每秒约 500 轮重连重写这一条记录），
   直到盘满——此前说的"硬限至少是可见失败"是错的。现在 `append` 写前判 `bytes + recordBytes > limitBytes`
   就抛 `SyncBlockedException("BLOCKED_SPOOL_LIMIT_EXCEEDED", …)`，读循环既有的
   `catch (RespProtocolException | SyncBlockedException)` 把它变成带 reason 的 BLOCKED：同一场景一次封在
   BLOCKED、spool 406,882 字节（≤ 512 KiB）、received 不再动、目标没有这条记录。触发条件：单条记录 > 10%
   限额，或未闭合事务的余下部分 > 10% 限额。`writeRdb` 的 `ensureLimit()`（RDB 写完之后）与 `prepare()` 的
   限额检查（启动时已超）保持原样。
5. **cluster 的等待线对齐到本通道限额**：通道 spool 的硬限是 `max(segmentBytes, 限额 ÷ 源主节点数)`，等待线
   原先拿整任务限额算 9/10，多通道时通道硬限先到、走第 4 条的旧路径。现在比的是本通道 `spoolLimit × 9/10`；
   下限 `max(segmentBytes, …)` 本身没动。

小限额下的动态：读线程在 ≥ 0.9×限额处停下并封段，applier 以限速应用该段，prune（≤1 次/秒，空闲时也做）在
`persisted ≥ 段尾` 后删掉它，读线程再往新段里读——一轮约 0.9×限额的记录，周期 = 应用这段的时间 + ≤1 s 的
prune 节流，背压由此传导到源端复制缓冲。验证：`EncryptedSpoolTest` +3（封掉的段随 prune 释放、空操作与关闭
之后、放不下的记录写前 BLOCKED）；standalone IT `waitsOutASmallSpoolLimitAndReadsOnAsTheApplierFreesIt`
（512 KiB 限额、1 MiB 段、限速 1 万 ops/s、3.3 万条突发含 300 个小事务，spool 峰值落在 90% 线与限额之间，
整条 8 s）与 `aRecordThatDoesNotFitUnderTheSpoolLimitBlocksTheTaskOnce`（第 4 条的场景，BLOCKED 后 1 s 内
received 与 spool 不再变）；cluster IT `waitsOutASmallSpoolLimitOnAChannelAndReadsOnAsTheApplierFreesIt`
（通道限额落到 1 MiB 下限、6 万条，整条 13.6 s）；两个 IT 类整类回归 18 条 / 32 条各 0 失败（3 / 11 条门控
跳过）。对照：三条 IT 放到修复前的代码树上都是超时——两条小限额
IT 是 received=applied 冻在线上、phase=CAUGHT_UP、error=null（standalone），`spoolBytes=472176` 不动
（cluster）；硬限那条是上面的重连循环。

## 修订待定 2026-12-20：采样环的可达范围（活体发现，未修）

**现象**：ADR-055 的活体 ⑦（`SET k v EX 600` 一次灌 813k 条 ≈ 88 MB、apply 限速 5,000 ops/s、SPOOL、
Redis 5.0.7 回环、写 2.5 s 后 kill -9、停 15 s）里，kill **之前**就已经有键按 apply 时刻定了：第 10k 个键
+1.9 s、第 100k 个 +36 s、第 250k 个 +66 s、第 500k 个 +115 s、第 520k 个 +119 s，与"没改写、相对过期被
apply 的落后量拉长"逐键吻合（偏移 ≈ 16 s + 键序号 ÷ 5,000）；只有 kill 前已应用的前 5k 个键
（+14…+76 ms）、丢失段 [第 523.5k, 第 538k] 个（按 kill 时刻，+≈1.2 s）和源端重发的 27 万条
（按重发时刻，+18 s）有日子。子进程每 2 s 打出的环（`RING` 行）在 kill 前 0.3 s：applied 在第 8.3k 条、
received 在第 304k 条，环里 23,524 个样本、最老的在第 67k 条——applier 要查的那一段没有样本，
`sourceTimeMillis` 回 −1。不 kill、不限速不到积压的诊断（12 万条）里逐键都在接收落后量之内，是因为
12 万 < 环的可达范围。

**原因**：每条带相对 TTL 的命令都记一个样本；环满 32,768 就对折（`decimateLocked`：留奇数位——每对里
较新的一个，**最老的那个每次被丢**）。对折 k 次后环里只剩最近 15 代（15 × 16,384 ≈ 245k 个样本）：
它是"最新一段流"的窗口，不是覆盖 [applied, received] 的索引。上文"对折后的老样本晚度随积压对数增长"
只对非 TTL 流成立（那些每 250 ms 才一个样本，245k 个 ≈ 17 h）；对 TTL 密集的流，**未应用的带 TTL 命令
超过 ≈ 245k 条时，更早的那些查不到样本、保持相对**——kill 与否、SPOOL 与 MEMORY 都一样（环是同一个）。
本机 192k 条/s 的接收速率下，限速 5,000 ops/s 的 applier 1.3 s 就掉出窗口；线上一次带 EX 的批量预热
/ 缓存刷新就能到。`sync_absolute_expiry_unavailable_total` 会动，但没人看它就知道不了。12-19 的活体
（10 s 积压）在这个范围之内，所以没暴露。

**建议的修法（待定，未动代码）**：把环改成 [applied, received] 上的晚界索引——加一个按流字节计的步长
`stride`（初始 1）：带 TTL 的命令离最新样本 ≥ stride 才记（其他命令照旧按 250 ms 节拍）；环满对折时
`stride ×= 2`；`trimLocked(applied)` 把样本截到 ≤ 8,192 时 `stride ÷= 2`（下限 1）。效果：环始终盖住
整个未应用段，样本间距 ≤ 积压字节 ÷ 16,384——90 MB 积压 ≈ 5.4 KB ≈ 50 条命令，按 325k 条/s 的写入
速率误差 < 0.2 ms；1 GiB ≈ 61 KB ≈ 1.7 ms；追平后 stride 回到 1、逐条精确。边车格式（升序
(offset, time) 对）与丢失段逻辑不变，零格式变更、可混部；单测里"TTL 命令逐条精确"的断言在 stride > 1
后改成"按步长"；修后拿本 harness 的 ⑦ 用 2.5 s（≈ 813k 条）复验，SPOOL 全程应 shifted = 0。
另一个选择是把环加大（4 MiB/通道）：内存与边车写入量都 ×8，仍是有界的窗口，不如步长。
### 2026-12-20 晚补充：kill -9 之后，回放到最老样本之前的命令没有日子（SPOOL 相，活体 ⑦ 的 0.6 s 档）

**现象**（同一 harness 的 ⑦，突发压到环的可达范围之内：0.6 s 灌完、写停 0.3 s 后 kill -9、停 15 s、限速
5,000 ops/s，三次跑）：

| 跑 | 写入 | 盘上积压 | 保持接收时刻 | 按停机时长偏移 | 偏移落点 |
|---|---|---|---|---|---|
| `m55-ttl4` | 199k 条 ≈ 21 MB | 151,206 | 150,090（均值 +282 ms） | **1,116**（+17.3…+17.7 s） | 全在前 ≈ 2,900 条：第 4,332–4,442（111）、4,888–4,954、5,332–5,338、5,836–5,850、6,332–7,2xx 条 |
| `m55-k9c` | 209k 条 | 147,302 | 143,285（均值 +326 ms） | **4,017**（均值 +19 s，最大 +22.6 s） | 到第 31,828 条为止：开头 ≈ 3,600 条，其余 ≈ 1,200 条在第一个 PING 处 |
| `m55-k9d` | 189k 条 | 147,203 | 146,716（均值 +292 ms） | **487**（+17.4…+17.7 s） | 第 4,633–6,374 条之内四段（重发只有 42k 条、对折 3 次，之后的 PING 没留缺口），另有丢失段起点之前 1 条（第 138,975 条） |

三次源端重发的（47,794 / 61,698 / 41,797 条）全部按重发时刻（+16.8…+17.1 s），这是预期。边车：25,685 /
23,124 个样本、0 个无日期，最老样本在游标之后 ≈ 102 条（11,984 B / 514,867 B − 503,845 B）——最老一代
对折后的间距是 128 条。

**原因**（都在索引这一层，与模式无关；只在 SPOOL 相暴露，因为只有它靠边车跨重启）：`sourceTimeMillis`
对"早于最老保留样本"的命令一律回 −1，applier 就让它的 TTL 保持相对、按 apply 时刻过期。而最老样本在
回放期间一直往前挪，挪到哪，哪之前的命令就没日子：

1. **游标之后的一代没有样本**：`trimLocked(applied)` 把 ≤ applied 的样本都丢了，边车是上一个进程最后一
   次快照时的环，最老样本落在它当时游标之后最多一代（128 条，积压更久时更宽）。这是上文"残留"里写的
   那种情形，量 = 最老一代的间距（两次都在开头：`ttl4` 111 条、`k9c` 102 条）。
2. **重发流的样本挤稀盘上积压的样本**：重启后读线程从 durableEnd 重收源端重发的 5–6 万条，每条带 TTL
   就是每条一个样本，0.3–0.5 s 内把 32,768 的环填满、对折 4 次，每次对折丢掉最老的一个、并把边车装进
   来的样本隔一丢一；applier 以 5,000 ops/s 才回放了五、六千条，最老样本已被推到它前面几千条（`k9c`：
   重发收完时最老样本在第 ≈ 9,200 条，写线程才到第 ≈ 6,200 条；`ttl4`：第 7,136 条对第 6,332 条）。
3. **丢失段起点之前的一小段**：边车最新样本之后是丢失段，按上一进程最后一次 append 定日子（对）；但
   边车最新样本本身若被对折丢掉，它之前、最后一个幸存样本之后的几条命令查到的"第一个样本"是重发流的，
   按重发时刻（`k9d` 的那 1 条：第 138,975 条就在丢失段起点之前）。新进程的样本从这里起全是重发的。
4. **之后每个 PING 留下的缺口**：重发收完源端安静，读线程每 10 s 收到一个 PING，`sampleLocked` 照样
   `trimLocked(applied)`——最老样本跳到已应用 offset 之上第一个**幸存**样本，幸存样本被挤稀到哪，缺口就
   多宽；写线程下一批若已越过已计划的那一批，缺口里的命令全没日子（`k9c`：第一个 PING 时写线程在第
   ≈ 30,600 条，最老样本跳到第 31,828 条，≈ 1,200 条偏移；后三个 PING 的缺口落在已计划的那一批之内，
   没有偏移）。`ttl4` 的幸存样本较密，只在开头出现。

三次的差别只在幸存样本的疏密（重发条数、被杀进程环里的代数），所以偏移的条数与落点没有固定上界：
条数 ≈ 开头几段 + 每个 PING 最多一段幸存间距 + 丢失段起点前几条；落点最远到回放结束前的任一 PING。

**修法补充（与上面的步长方案一起，待定，未动代码）**：把"早于最老保留样本 → −1"改成"按最老保留样本
的时刻"——它本来就是晚界：同一条流里 offset 随时间单调上升，环里的最老样本一定晚于它之前的每条命令的
接收时刻（流倒退或换源时环整个清掉，不存在"另一个源的最老样本"）。而且它**不会比现在的相对回退更差**：
样本在写线程计划这条命令之前就记下了，所以样本时刻 ≤ apply 时刻；真实接收时刻 ≤ 样本时刻；相对回退
= apply 时刻 + TTL，新规则 = 样本时刻 + TTL，夹在两者之间。效果：第 1、2、4 处缺口都缩到"一段幸存间距的
流时间"（本机 10k–300k 条/s 下是几十到几百毫秒），不再是停机时长；`unavailable` 只在环里一个样本都没
有时才计数。第 3 处另补一条：不晚于 `lostThrough` 的命令，若查到的第一个样本已越过 `lostThrough`
（重发流的），按丢失段的规则定日子（上一进程最后一次 append），而不是按那个样本。原先想的"冻结 `load()`
装进来的样本、不参与对折"不需要了——它只解决第 2 条，第 1、4 条仍在。边车格式不变、零 DDL、可混部。
修后拿本 harness 的 ⑦ 复验：SPOOL 半程按 ≥ 1 s 计的 shifted 应为 0；现断言按现机制写成"少数、≈ 停机
时长、其余在索引自身的晚界之内"。
