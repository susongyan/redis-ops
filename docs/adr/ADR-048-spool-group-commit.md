# ADR-048：spool 组提交，以及回放与清理提速

- 状态：Accepted
- 日期：2026-12-09
- 决策者：Redis Governance Platform
- 关联契约：契约 6、`EncryptedSpool`、`SourceReplicationSession`、`StandaloneSyncTaskRunner`、
  `ClusterSyncTaskRunner`、`StandaloneSyncTaskRunnerFactory`、ADR-040、ADR-047

## 背景

worker 本地 spool 是 reader 线程和目标集群之间的缓冲：每条从源端读到的命令先写进
`commands-%08d.pseg`（或加密的 `.seg`），应用线程按游标回放。2026-12-08 在开发机上实测（HEAD
`4af6acc`，40 万条 `SET`，61 MB 分 4 段），有三处数量级的浪费：

1. **每条命令一次 `fdatasync`**：明文 944–950 条/秒，AES_GCM 858 条/秒；把 force 去掉是 31–33 万条/秒。
   每个通道的读链路被钉在约 1k 命令/秒，源端写入稍密就永远追不上。
2. **`pruneCommandsThrough` 每次把所有非活动段完整解码一遍**，只为拿最后一条的 endOffset，而且全程持有
   spool 锁：61 MB 每次 1.17–1.58 秒，AES_GCM 约 5 秒，折算到 256 MB 的段是 5–7 秒（AES 约 18 秒）。并发
   测试里 reader 的 append 最长停了 1.53 秒，期间不读也不 ACK。
3. **读段无缓冲，且每条记录 CRC、RESP 解码完才判断 `endOffset > applied`**：明文 25–32 万条/秒。它决定
   恢复回放的时长，也是上一项扫描慢的原因。

另外 cluster runner 每批 apply 都调一次 prune，standalone runner 的 `flushDeferredCursor` 那一处也不节流，
无可删段时每次 41–63 µs（两次列目录），还和正在 fsync 的 reader 争同一把锁。

第 1 项要改落盘语义，是本文的主体；第 2、3 项不改语义，但必须在去掉逐条 fsync 之前做完，否则写吞吐涨
上去以后 prune 立刻成为新的头号瓶颈。盘上格式（记录布局、段名、AAD）本文一律不动。

## 决策

### 1. 落盘：组提交

- `append` 只写页缓存，返回前仍然 `flush()`：文件结尾始终落在记录边界上（回放按文件大小取边界），
  每条命令一次 write 系统调用。不再逐条 force。
- `fdatasync` 在三个时机跑：
  1. **定时**：`prepare()` 起，进程级单线程定时器 `sync-spool-fsync` 每 `fsync-interval-ms`（默认 200）刷一次；
  2. **批量**：已追加未刷的字节数达到 `fsync-batch-bytes`（默认 64 MiB；原 1 MiB，2026-12-18 退为兜底，见文末
     修订）时，由追加者在锁外刷一次再返回；
  3. **关段和关闭**：`rotate()` 先刷再关旧段，所以除了最后一段，盘上的段都是整段落盘的；`close()` 刷最后一次。
- `fsync-interval-ms: 0` 是逐条 `fdatasync`，即原行为。
- 配置：`sync.engine.fsync-interval-ms`（原本是没人引用的死配置，复活）、`sync.engine.fsync-batch-bytes`，
  环境变量 `SYNC_ENGINE_FSYNC_INTERVAL_MS` / `SYNC_ENGINE_FSYNC_BATCH_BYTES`。工厂在启动时校验（间隔为负、
  字节数小于 1 都拒绝），并在 `prepare()` 之前设到 spool 上，因为定时器在 `prepare()` 里起。
- **force 不在锁里做**：锁内记下当前通道和目标字节数，释放锁后 `force(false)`，完成后发布 `durableEndOffset`。
  一次刷只做一次 force，刷的途中到达的记录等下一轮：reader 不停的话，共享定时器不会被一个 spool 占住。
  刷盘的延迟不落在应用线程和 reader 上。

### 2. ACK 只推进到"已落盘"或"已应用"的 offset

规则：发给源端的 ACK 不超过 `limit`（当前读到的 offset），也不超过
`max(durableEnd, appliedEnd, streamBase)`。

- `durableEnd`：本次运行最后一次刷的尾 offset，或上一个 owner 留在目录里的（见 §3）；`appliedEnd`：目标
  已应用到的游标。游标越过的记录已经不靠 spool 保护，所以 ACK 可以越过未落盘的部分跟到游标。
- `streamBase` 是命令流的起点（全量 RDB 之后的 offset，或 PSYNC 的 offset），做下限：全新全量在第一次刷
  之前，盘上什么都没有、目标也没应用，ACK 停在基准上。全量基准那一次 `acknowledge(full.offset())`
  因此是精确的。
- runner 在打开源会话时调 `acknowledgeUpTo(spool, applied)`，此后三处 ACK 调用点（逐条、空闲链路、全量
  基准）都走这条规则，调用点本身不用判断。
- **少 ACK 永远安全**：源端只是多留一段 backlog，`WAIT` 多等至多一个刷盘间隔。

**ACK 去重和心跳**：同一个 offset 不再每条命令发一次 socket write，隔 `ACK_HEARTBEAT_MILLIS`（1 秒）再
发一次。磁盘卡住时 ACK 停在原地不动，源端仍能看到链路活着，不会按 `repl-timeout` 把副本踢掉。

### 3. 崩溃与断电之后的尾部

- **进程崩溃**（kill -9、OOM）：页缓存里的数据还在，文件里是一串完整的记录，只是上一个 owner 没 ACK
  过它们。重启后直接续用。
- **断电、机器重启**：最后一次 `fdatasync` 之后的内容可能是残的——半条记录，或者中间有洞（几条没落盘、
  后面的落了）。`prepare()` 在没有 `.clean` 标记时对**最后一段**做尾部检查：逐条校验（明文 CRC、加密
  GCM 认证），并核对偏移连续（`start(N+1) == end(N) + 1`）；遇到洞或坏记录就截断到最后一条完整记录，
  打一条 WARN，并对截断后的文件 `fdatasync`。其它段都是整段关闭时落盘的，不检查。
- 截掉的部分靠下一次 PSYNC 从源端重新要。被 ACK 过的记录一定在盘上，所以不会丢已确认的数据。
- **`.clean` 标记**：`close()` 在最后一次 force 成功后写下（内容是 durable end 的十进制），随
  `force(true)` 和目录 fsync 落盘。下一次 `prepare()` 读到它就免去尾部检查，直接以标记值为 durable end；
  标记在追加任何记录之前删除，免得它为本轮留下的尾巴担保。最后一次 force 失败则不写标记。
- 加密段第一条就认证失败的，整段截到 0：在本 worker 的密钥下读不出来的段对它没用，截掉的从源端重取。

### 4. 仍然强刷的地方（一次性屏障）

| 位置 | 做法 |
|---|---|
| `writeRdb` | `.tmp` 文件 `force(true)` → `ATOMIC_MOVE` → 目录 fsync。改名是全量同步的提交点 |
| `saveFullMetadata` | `full.meta.tmp` `force(true)` → `ATOMIC_MOVE` → 目录 fsync |
| 新建段 | 明文段写完魔数后 `flush()` + 目录 fsync；加密段 `flush()` + 目录 fsync。新文件的名字先于其中任何记录落盘 |
| `prepare()` 建目录 | 每建一级目录，对它的父目录 fsync 一次 |
| 新 epoch 启动清空目录（ADR-047） | 删除后目录 fsync |
| 关段、关闭 | 关段前 `force(false)`；`close()` 最后一次 force + `.clean` 标记 `force(true)` + 目录 fsync |
| 截尾 | 截断后 `force(false)` |

记录本身只做 `fdatasync`（数据，不是目录项），所以新文件、改名、新建目录这些"名字"都要单独钉一次。
目录 fsync 尽力而为，失败只 WARN，不挡启动。

### 5. prune 提速

- **段尾缓存**：本进程关段时记下最后一条的 endOffset 和这段计入 `bytes` 的字节数。
- **三段式**：锁内做节流判断、列出没缓存的非活动段 → 锁外扫这些段 → 删除。扫描期间 reader 照常 append。
  扫描只校验记录的长度和完整性（明文读负载校 CRC、加密做认证），不构造命令。别的进程留下的段只扫一次。
- **节流挪进 spool**：1 秒内最多真正 prune 一次，五个调用点都不用改。prune 只是回收空间，晚 1 秒不影响
  进度。
- `bytes` 改成减法，不再每次遍历目录。

### 6. 回放提速

- 读段外面套 256 KB 缓冲。
- 先读记录头再决定：`endOffset <= applied` 的直接跳过，不做 CRC、不解 RESP，明文段连负载都不读。
- 扫描和回放共用一个遍历循环，长度校验只有一套（含 32 MB 记录预算）。

## 后果

同一份数据、同一台机器，改后实测：

| 项 | 改前 | 改后 |
|---|---|---|
| append，明文 | 944–950 条/s | 24.7–27.5 万条/s（约 290 倍） |
| append，AES_GCM | 858 条/s | 7.1–7.2 万条/s |
| append，1 KB 值，明文 | 14 万条/s（旧代码关掉 force 的理想值） | 9.1 万条/s（当时的批量 1 MiB：每 1 MiB 真刷一次盘） |
| `fsync-interval-ms: 0` | 944–950 条/s | 905–947 条/s（原行为可以原样退回） |
| 回放，全部命中 | 25–32 万条/s | 45–69 万条/s |
| 回放，游标在 90% / 99.9% 处 | 同上 | 整个文件 151–254 ms / 68–86 ms（全部命中是 580–887 ms） |
| 回放，AES_GCM | 7.7–9.8 万条/s | 10.4 万条/s |
| prune，重启后第一次 | 每次都 1.17–1.58 s | 81 ms，仅一次；之后 0.6–0.7 ms |
| prune，AES_GCM | 每次约 5 s | 3.5 s，仅一次；之后 0.7 ms |
| prune 删掉全部 4 段 | 1.16–1.58 s | 10–11 ms |
| 稳态 prune（只有活动段） | 41–63 µs/次 | 节流内 0.4 µs；真正执行的约 0.35 ms |
| reader 的 append 最长停顿 | 1532 ms | 15 ms（逐条 fsync）；组提交下 4.4–4.9 ms，是追加者自己那一次批量刷盘（当时的批量是 1 MiB） |

行为上的变化：

- **ACK 最多滞后 `fsync-interval-ms`**（默认 ≤ 200 ms）。任务的延迟和进度都按读取 offset 和游标算，不看
  ACK，所以不影响"是否追平"的判断；受影响的只有源端 `WAIT` 的客户端（多等至多一个间隔）和源端 backlog
  的占用（多 200 ms 的量）。
- **断电会丢最后不到一个刷盘窗口的记录**（≤ 200 ms 的量，且不超过一个批量：原 1 MiB，2026-12-18 起
  64 MiB）：它们从源端重取，不是数据丢失——前提
  是源端 backlog 还在，不在就回退到全量。进程崩溃不丢。原来的做法断电也不丢，这是用"至多一个窗口的
  重取"换约 290 倍的写吞吐。
- 空闲时最后一次刷由定时器完成：停止写入后至多一个间隔，`durableEndOffset` 追上最后一条（实测 1 秒内
  三种模式都追平）。

**已知残留：**

- **AES_GCM 模式下回放的游标跳过没有收益**：offset 在密文里，每条都要解密。省下的只有 RESP 解码。
- **AES_GCM 模式下，重启后的第一次 prune 和非正常结束后的尾部检查要把段整个解密认证一遍**：71.7 MB
  约 3.5 秒，折算 256 MB 的段约 12–18 秒。扫描不持锁、reader 不停，但调用 prune 的应用线程要等它。
  每段每进程一次。
- 目录 fsync 尽力而为。失败之后再来一次断电，可能出现"删掉的段回来了"（下次再删），或者"标记回来了而
  它担保的内容没有"（回放抛错，安全失败）。
- 依赖 `fdatasync` 的语义（数据加上写它必需的元数据）。
- 跳过是读过去的（约 170 ns/条）：游标贴近一个 256 MB 段的尾部时，回放启动有一次 0.3–0.4 秒的额外开销。
- 单条命令编码后超过 32 MB 记录预算的，回放和尾部检查都会抛错（本次之前就如此，未在此处理）。
- `append` 里的序列化拷贝（`arguments()` 深拷贝、两次 `toByteArray()`）和每条一次 write 系统调用没动：
  明文 80 字节值的上限是 31 万条/s，远高于应用侧的消耗速度。
- `bytes()` 的一次小偏差：一次全量 RDB 或元数据写入会重算字节数，此后再删除本进程关掉的明文段时，每个
  段少减 4 字节（魔数）。只会让上报偏大几个段级字节，重启时重算。
- **混部**：盘上格式不变，新旧 worker 可以先后接管同一个目录。但只有新 worker 会写 `.clean` 标记和按
  游标截尾；旧 worker 关闭时不写标记，新 worker 接手时做尾部检查。

## 替代方案与取舍

1. **只按条数或字节数刷，不加定时器**：写入稀疏时最后几条要等下一条到来才落盘，ACK 停在那里。定时器
   补的就是这一段。
2. **写缓冲攒批，去掉逐条 `flush()`**：还能省掉每条一次的系统调用，但文件结尾不再落在记录边界上，回放
   会读到半条记录，需要另一套"已刷水位"的协议。没做，收益（上限 31 万 → 更高）用不上。
3. **spool 自己保证断点续传的精确幂等**：按 ADR-040 的两键模型，断点恢复由目标端的 fence + cursor 承担，
   spool 不承担。所以 ACK 只需要"不越过未落盘的"，不需要每条都立即落盘。
4. **加密记录把 offset 放到密文外面**，跳过时不解密：要改盘上格式，升级前写的段就读不了。没做。
5. **prune 的扫描异步化**：每段每进程一次，不持锁，只有 AES 模式下要等十几秒。没做，列为残留。
6. **每次启动都检查尾部，不要 `.clean` 标记**：检查的代价是最后一段（可达 256 MB）的 CRC 或解密；标记把
   正常关闭这个常见路径变成 O(1)。

## 落地与验证

1. `EncryptedSpool`：`fsyncPolicy()`、`durableEndOffset()`、定时器和 `flushDurable()`、尾部截断、`.clean`
   标记、目录 fsync 屏障、`walk()` 统一遍历、段尾缓存、prune 节流（包内可见的时钟，测试可替换）。
2. `SourceReplicationSession`：`acknowledgeUpTo()`、`safeEnd()`、ACK 去重与心跳。
3. `StandaloneSyncTaskRunner`、`ClusterSyncTaskRunner`、`StandaloneSyncTaskRunnerFactory`、
   `application.yml`：配置透传与校验，绑定源会话。
4. 纯单测，用 `@TempDir`，不碰 Redis / MySQL：
   - `EncryptedSpoolTest`：durable end 只在刷盘后推进；批量规则和定时器都刷并发布；间隔为 0 时逐条落盘；
     非法的策略被拒绝；`prepare()` 把残尾截到最后一条完整记录、在有洞处截断、接受完整的一段；正常关闭
     留下标记并让下一次启动免检；没追加过记录的 spool 不留下 durable end。回放只返回游标之后的记录
     （明文、加密各一次），能读跨越缓冲区的大记录。prune 从段尾缓存删除、保留尾在游标之后的段、别的进程
     写的段只扫一次、1 秒内至多一次，32 MB 预算对回放和继承段仍然生效。原有的 RDB、加密、模式切换、锁
     的用例不改，证明盘上格式没变。
   - `SourceReplicationSessionTest`：盘上和应用进度都没有时只 ACK 到流的起点；只是读到、既没落盘也没应用
     的 offset 不 ACK；落盘或应用之后才跟着推进；空闲读超时时发的 ACK 同样受限；同一个 offset 1 秒内不
     重发，过了 1 秒作为心跳重发。
   - `StandaloneSyncTaskRunnerFactoryTest`：非法的策略被拒绝；策略传给两种 runner。
5. 全量单测通过（`sync-service` 461 条，0 失败，120 条集成测试按环境变量门控跳过；`sync-protocol`
   175 条），`spotless:check` 通过。集成测试需要共用的测试 Redis，本次没有跑。
6. 活体验证（2026-12-09）：新 jar 以 测试环境 环境的 Apollo 配置在本机起一个独立实例，源和目标是本机的两个
   私有三主集群（Redis 5.0.7）。每一项都等到 CAUGHT_UP 之后比对全部 10 万个 `k:*` 键，源和目标一致。

   | 场景 | 结果 |
   |---|---|
   | 10k `SET`/秒持续 60 秒，段 1 MiB | 接收 599,988 条，0 错误；读取稳定落后 1 条；prune 每通道留 1–2 段。同环境的旧 jar 每通道只收到约 950 条/秒 |
   | 负载下 `SIGTERM` | 约 1 秒内停完，每个通道目录留下 `.clean` 标记；重启后接管，不做尾部检查 |
   | 负载下 `kill -9` | 重启后接管，最后一段完好，没有 WARN |
   | `kill -9` 后在最后一段末尾追加残尾：半条记录、37 字节垃圾、偏移跳 1000 的完整记录 | 三条 WARN，各自截回到最后一条完整记录（120 / 37 / 198 字节） |
   | `BLOCKED` 之后重新全量（ADR-047） | 建立新的 epoch 目录，旧 epoch 目录在 30 秒后的下一轮清扫删除，记事件 `SPOOL_EPOCH_PURGED` |

   AES_GCM 模式没有做活体，只有单测。

## 修订 2026-12-18：批量规则退为兜底（默认 1 MiB → 64 MiB）

**起因**：默认的 1 MiB 批量把大 value 增量流的读入卡住了。`append` 本来只写页缓存，但每满 1 MiB，追加者
（读线程）要自己在锁外等一次 `fdatasync`；本机盘一次约 3.4 ms，摊到流上就是每 MiB 多等 3.4 ms，而读线程
自己处理 1 MiB 只要约 2.4 ms CPU。无 Redis 的微基准（单通道、明文、256 MiB 段、限速关）：

| `fsync-batch-bytes` | 100 KB 值 | 1 MiB 值 |
|---|---|---|
| 1 MiB（原默认） | 184 MiB/s | 177 MiB/s |
| 16 MiB | 317 MiB/s | 306 MiB/s |
| 1 GiB（实际只剩 200 ms 定时器） | 382 MiB/s | 355 MiB/s |

读线程的 CPU 不变（≈2 ms/MiB），差的全是等刷盘。

**决策**：定时器是常规的刷，按字节的批量规则只做兜底，默认 64 MiB（`67108864`）。一个间隔 200 ms 内要
送满 64 MiB 得 320 MiB/s，所以单通道速率在这个数以下时规则不会先于定时器触发；它只在两种情况下起作用：
读线程超速，或者盘卡住、定时器刷不动。保留规则而不删掉（或放开配 0）：盘卡住时它是"未刷数据有上界、
读线程最终被背压"的唯一保证，内核的脏页阈值（GB 级、全机共享）做不到按通道限定。

**后果**：

- 未落盘的尾巴从 ≤ 1 MiB 变成 ≤ min(64 MiB, 200 ms × 速率)，每通道。断电或节点故障后从源端重取的量随之
  变大，不是丢失；源端 `repl-backlog-size` 要能覆盖这段加重启耗时。进程崩溃不受影响（页缓存还在）。
- ACK 滞后的上界不变（≤ 200 ms）。大 value 流上原来每 MiB 刷一次、滞后只有几毫秒，现在是一个间隔；受影响
  的仍只有源端的 `WAIT`。
- 页缓存里每个通道最多攒约 64 MiB 未刷数据（原来 1 MiB）。
- 小命令的限速路径基本不变：默认 5 万条/s（132 字节 ≈ 6.3 MiB/s）一个间隔攒 ≈1.3 MiB，原来批量也只比定时器
  略勤；不限速时读线程 ≈20 万条/s ≈ 25 MiB/s，原来每 ≈40 ms 刷一次，改后归到定时器。

**没选的做法**：完全交给内核回写、不再 `fdatasync`——ACK 跟着已落盘的 offset 走，内核默认 30 s 才到期回写，
源端 `WAIT` 要等这么久；未落盘的尾巴改由内核参数决定；脏页超阈值时内核还会在 `write()` 里节流读线程，
等待更不可控。

**验证**：`EncryptedSpoolTest.theDefaultBatchLeavesAFastStreamToTheTimer`（默认批量下连写 2 MiB 不触发刷盘，
原默认在第 4 条就会刷）；全量单测、`spotless:check` 通过。微基准脚本 `/tmp/spool-bench/qvs`（`run.sh fsync`）。
线上盘的 `fdatasync` 延迟没测；测试环境大 value 流的读入速率和高速率下 `kill -9` 后的续传，留到发版前验证。
