# 大 Key 拆分同步设计方案（全量 RDB 阶段）

> 状态：**P0 已实施（2026-11-09），P1 起待实施**（2026-10-20 初稿，2026-11-09 评审定稿并对齐 f32e271 批量改造后的代码现状；三项待决问题已决，见 §14）
> 范围：sync-worker 全量同步（FULL_SYNCING / RECOVERING_SPOOL）阶段的大 key 处理
> 关联代码：`sync-protocol`（RDB 解析）、`sync-service/runtime`（全量恢复链路）

## 1. 背景与问题

当前全量同步对每个 key 的处理路径是：RDB 编码字节 → DUMP payload → 单条 `RESTORE ... REPLACE ABSTTL`。
该路径对大 key 存在四类问题（按 2026-11 现状重新核对）：

| # | 问题 | 现状（2026-11-09 核对） | 位置 |
|---|------|------|------|
| 1 | ~~队列背压按条数而非字节~~ | **已缓解**：`FullRestoreQueueBudget` 字节信号量已随 f32e271 改造落地（默认 64MB，`@Value` 兜底）。遗留两点：① oversized 单条按 `min(bytes, limit)` 独占全部许可、队列清空后单独放行（语义刻意，注释在案）；② 配置键 `full-apply-queue-max-bytes` **未出现在任何 yml / env example**（`application.yml:65-68` 只有其余四个 full-apply 键） | `FullRestoreQueueBudget.java:7-33`（permits `:22-24`）、`StandaloneSyncTaskRunnerFactory.java:41` |
| 2 | 访问器 clone 造成单 key 内存放大数倍 | **比初稿认知更糟**：`RdbEvent.KeyValue` 构造时 clone + 每次访问器再 clone（`RdbEvent.java:6-19`），`RestoreRequest` 同样双 clone（`TargetCommandSession.java:783-798`）。单 key 全链路 ~9 份拷贝：解析器内 ~6 份瞬时（峰值 3 份并发）、2 份常驻（队列里的最终 payload + 中间传递）、下游 `estimatedBytes`/RESTORE 写出等访问器 4~6 份瞬时 | `RdbEvent.java:6-19`、`TargetCommandSession.java:783-798`、`FullRestorePool.java:147,157,214-215` |
| 3 | 超过 `full-apply-transaction-max-bytes`（默认 4MB）的单 key 仍单条 RESTORE，巨型 MULTI 原子阻塞目标主线程；worker 侧无 SoTimeout，无限期挂起 | **仍成立**（cluster 路径形态已变）：批量上限只切批、不切单条（单条超限时独立成批，`ClusterFullRestorePool.java:107-132`）；cluster 目标已是 per-slot pipelined 事务（两阶段 pipeline，见 §7），但 oversized key 依旧是单条巨型 RESTORE 落在某个 MULTI 里；SoTimeout 仍缺失。**新发现**：standalone 路径 `restoreBatch` 捕获 `RespProtocolException` 重试 3 次，把目标 OOM 掩盖成 "target master remained unavailable"（`FullRestorePool.java:187-201`） | `ClusterFullRestorePool.java:107-132`、`TargetCommandSession.java:363-406`、`FullRestorePool.java:187-201` |
| 4 | 解析阶段整个 value 在堆内物化 | **仍成立**：`readExact` 仍是 `input.readNBytes(length)` 整体物化（`RdbStreamParser.java:284`），无任何大小上限；解析器内单 key ~6 份瞬时拷贝（`readNBytes` → BAOS → `toByteArray` → `writeBytes` → CRC 装配 → 终版 `toByteArray`） | `RdbStreamParser.java:94-102, 260-270, 281-292` |

RESTORE 只接受完整 DUMP 对象，**该路径本质上不可拆分**。本方案为超过阈值的 key 引入一条
元素级重建路径（本文称"拆分路径"），小 key 继续走 RESTORE（快、原子）。

## 2. 目标与非目标

### 目标

1. 单 key 在 worker 堆内的常驻内存从 O(key 大小) 降为 O(batch 大小)；
2. 目标端不再被单条巨型 RESTORE 原子阻塞；
3. 拆分过程对目标读者原子可见（临时 key + RENAME）；
4. 崩溃/重启后可安全重来，不污染真实 key；
5. 与现有 fence / lease / 策略体系集成，不绕过任何安全检查；
6. 结构性无法同步的 key（超 hard-cap）**不拖死整个任务**：跳过 + 告警 + 报告清单（§5.3）。

### 非目标

1. 不拆分 stream（PEL/消费组重建复杂度过高，收益低）；
2. 不拆分 module 类型（维持 fail-closed）;
3. 不做增量阶段的命令级大 key 拆分。注意：增量主循环 `readCommand()` 实际**无界**
   （`SourceReplicationSession.java:57-63`），16MB 上限仅约束 MULTI/EXEC 装配
   （`SourceTransactionAssembler.MAX_BYTES`，超限 `BLOCKED_TRANSACTION_LIMIT` fail-closed）；
   即增量对普通大 value 命令仍会整体物化，对本方案是已知边界而非矛盾；
4. 不保证拆分后目标端内部编码与源一致（编码漂移是固有代价，见 §8）。

## 3. 总体方案

**阈值触发的混合策略**：

```
RDB 解析
  ├─ key payload ≤ full-apply-max-restore-bytes ──→ 现有路径：RestoreRequest → 恢复池 → RESTORE（不变）
  └─ key payload > 阈值 ──→ 按 §5.2 路由表分派：
        ├─ 可拆类型且 ≤ hard-cap ──→ 拆分路径：元素级解码（流式） → UNLINK 临时 key
        │     → 分批元素命令(TEMP key) → MULTI { RENAME temp→real; PEXPIREAT real } → 下一个 key
        └─ string（首版）/ 不可拆类型且 ≤ hard-cap ──→ 回退单条 RESTORE + WARN
        └─ 任何类型 > hard-cap ──→ 跳过该 key + 告警 + 报告清单（§5.3）
```

- 拆分是**极少数 key 的兜底**，默认阈值 64MB；绝大多数 key 仍走 RESTORE。
- 恢复池现状为双池（f32e271 后）：`FullRestorePool`（standalone 目标，per-lane batcher，
  每批新建连接重试）与 `ClusterFullRestorePool`（cluster 目标，per-slot pipelined 事务）。
  拆分 key **绕开两者**：串行处理（单写线程，天然保序），不进共享队列。
- 两个开关同时生效才启用：`full-apply-max-restore-bytes > 0` **且** 任务策略
  `SyncCommandPolicy.allowSafeSplit() == true`（复用现有"可安全拆分"语义，`CommandPlanner.java:56` 同源）。
  任一不满足 → 维持现状（单条 RESTORE），并在 precheck 报告中提示。

## 4. 配置项

新增到 `sync.engine`（`application.yml` / `deploy/conf/redis-ops.env.example`）：

| 参数 | 环境变量 | 默认值 | 说明 |
|------|----------|--------|------|
| `full-apply-max-restore-bytes` | `SYNC_ENGINE_FULL_APPLY_MAX_RESTORE_BYTES` | `67108864`（64MB） | 单 key 走 RESTORE 的上限；`0` = 禁用拆分，全部走现状路径 |
| `full-apply-split-batch-bytes` | `SYNC_ENGINE_FULL_APPLY_SPLIT_BATCH_BYTES` | 同 `full-apply-transaction-max-bytes` | 拆分路径单批字节数上限 |
| `full-apply-split-batch-commands` | `SYNC_ENGINE_FULL_APPLY_SPLIT_BATCH_COMMANDS` | `512` | 拆分路径单批命令数上限 |
| `full-apply-split-hard-cap-bytes` | `SYNC_ENGINE_FULL_APPLY_SPLIT_HARD_CAP_BYTES` | `503316480`（480MB） | 拆分/RESTORE 的总兜底上限：超过即跳过+告警（§5.3）。**必须小于目标端 `proto-max-bulk-len`**（默认 512MB），precheck 校验（§5.2 不变式） |
| `full-apply-unsupported-type-policy` | `SYNC_ENGINE_FULL_APPLY_UNSUPPORTED_TYPE_POLICY` | `FAIL` | 解析级不支持类型（module 等）的处理：`FAIL` / `SKIP`（见 §5.3） |
| `full-apply-socket-timeout-ms` | `SYNC_ENGINE_FULL_APPLY_SOCKET_TIMEOUT_MS` | `300000`（5 分钟） | 目标连接 SoTimeout（P0-3，覆盖所有恢复连接）；**2026-12-21 起 precheck 会话不再用它**，改用 `precheck-socket-timeout-ms`（30 秒） |
| `precheck-socket-timeout-ms` | `SYNC_ENGINE_PRECHECK_SOCKET_TIMEOUT_MS` | `30000` | precheck 每条命令连接的读超时（2026-12-21 新增）：预检跑在 worker 控制线程上，半开连接按检查次数计 30 秒，而不是每次 5 分钟 |
| `full-apply-precheck-sample-keys` | `SYNC_ENGINE_FULL_APPLY_PRECHECK_SAMPLE_KEYS` | `500`（2026-12-21 前 5000） | P3：precheck 源库 SCAN 采样预算（每节点 key 数，一页 SCAN）；探测用 `MEMORY USAGE … SAMPLES 5` 估算；**0 = 关闭采样**。`proto-max-bulk-len` 校验不受此开关控制（§5.4） |

同时补录存量缺口：`full-apply-queue-max-bytes`（已实现但缺文档）写入 yml 注释与 env example。

### 4.1 全量 apply 参数全景（2026-11-18 补录）

`full-apply-*` 是一组共同治理全量 RDB 回放流水线的参数，全部定义于
`sync-service/application.yml:66-94`（`sync.engine.*` 前缀，均可用环境变量覆盖）。先看数据流与
参数挂载点，各参数的含义自然清晰：

```
RDB 解析线程 ──submit──▶ apply 队列 ──▶ N 个 lane 线程 ──按批──▶ 目标 Redis
                        (反压缓冲)      (每通道 N=并发数)     (pipeline 攒批)
      拆分 key 绕开队列与 lane：每通道单写线程串行重建（§3、§7.1），不参与下图吞吐参数
```

**① 流水线吞吐**

| 参数 | 默认 | 说明 |
|---|---|---|
| `full-apply-concurrency` | 4 | 每通道 apply lane（恢复池工作线程）数。lane 同时是进度上报维度（`FullSyncProgressTracker` 按 lane 记录，即进度表"每通道 N+1 行"的 N） |
| `full-apply-queue-capacity` | 2000 | apply 队列**条目数**上限：解析线程生产、lane 消费，队满 submit 阻塞形成反压，防止解析把 worker 内存吃爆。多通道时按通道均分，但下限对齐并发数：`max(ceil(2000/通道数), 并发数)`（`ClusterSyncTaskRunner.java:127-132`） |
| `full-apply-pipeline-size` | 1000 | 每条 lane 向目标发命令时管道内攒多少条再批量 flush，摊薄网络往返（另有 `full-apply-transaction-max-bytes` 的字节上限） |

**② 队列字节预算**

| 参数 | 默认 | 说明 |
|---|---|---|
| `full-apply-queue-max-bytes` | 64MB | 队列在条目数之外的**字节维**限额——条数挡不住"2000 个大 key"的堆积。排队编码字节达限即阻塞 submit；oversized 单条按 `min(bytes, limit)` 独占全部许可、队列排空后放行（§1 问题 1 的语义）。多通道同样均分（下限 1KB，`ClusterSyncTaskRunner.java:129`） |

**③ 批量写与超时**

| 参数 | 默认 | 说明 |
|---|---|---|
| `full-apply-transaction-max-bytes` | 4MB | 事务/批量单批字节上限；只切批、不切单条（单条超限独立成批，§1 问题 3）。拆分路径的 `full-apply-split-batch-bytes` 非正值时继承此值 |
| `full-apply-socket-timeout-ms` | 5 分钟 | 所有目标命令连接（两 Runner、双恢复池、ClusterTargetRouter）的读超时（§7.4）；precheck 会话自 2026-12-21 起用 `precheck-socket-timeout-ms`（30 秒）。必须明显大于最慢单命令的耗时——一条接近容量上限的大 key RESTORE 在繁忙 master 上可能很慢，调小会误判超时 |

**④ 大 key 拆分**（本方案新增，路由详见 §3 / §5.2）

| 参数 | 默认 | 说明 |
|---|---|---|
| `full-apply-max-restore-bytes` | 64MB | wire 尺寸分界线：≤ 此值的 key 走 RESTORE（快、原子）；超过的**可拆集合**走元素级重建（私有临时 key + 原子 RENAME）。**0 = 完全禁用拆分**，全部走 RESTORE（旧行为）。判定用 wire（压缩后）尺寸，见 §5.2"路由尺寸" |
| `full-apply-split-batch-bytes` | 0（继承 4MB） | 拆分元素单批字节上限；非正值继承 `full-apply-transaction-max-bytes` |
| `full-apply-split-batch-commands` | 512 | 拆分元素单批命令数上限；与字节上限先到先切批（§7.2） |
| `full-apply-split-hard-cap-bytes` | 480MB | **总兜底**：拆分或 RESTORE 任一路径都超过此值的 key 直接跳过+告警+记任务事件（§5.3）。必须低于目标 `proto-max-bulk-len`（默认 512MB，480 = 留 32MB 余量），否则单命令本身会被目标拒绝；precheck 校验 + 元素级防御双重兜底 |

**⑤ 解析容错与预检**

| 参数 | 默认 | 说明 |
|---|---|---|
| `full-apply-unsupported-type-policy` | FAIL | 解析级不支持类型（MODULE_2）的处理：`FAIL` 任务失败（默认 fail-closed）/ `SKIP` 跳过该 key 继续。老 MODULE（type 6）无长度前缀、技术上不可跳过，不受此开关控制（§5.3） |
| `full-apply-precheck-sample-keys` | 500（2026-12-21 前 5000） | precheck 每源节点 SCAN 采样预算（SCAN + TYPE/MEMORY USAGE SAMPLES 5 逐 key 估算）。发现的大 key/不支持类型**只 WARN**、不翻转预检结论；0 关闭采样。`proto-max-bulk-len` 校验不受此开关控制——split 启用即校验（§5.3 可选性设计） |

**并发的三层解析（任务值 > yml 兜底；2026-11-18 补）**

`full-apply-concurrency` 与 `full-apply-pipeline-size` 存在任务级覆盖：控制表 `sync_task` 行上的
`full_apply_concurrency` / `full_apply_pipeline_size` 列，由 platform 建/改任务时写入
（范围校验 1–64，不传写默认 4 = `SyncTask.DEFAULT_FULL_APPLY_CONCURRENCY`，
`SyncService.java:112-113`）。worker 侧解析规则（`ClusterSyncTaskRunner.java:122`）：

```java
int taskConcurrency = task.fullApplyConcurrency() > 0 ? task.fullApplyConcurrency() : fullConcurrency;
```

- 任务行值 > 0 时优先生效；yml/环境变量只是行值为 0（直插 DB、历史遗留行）时的**兜底**。
  platform 正常流程总会写入具体值，所以兜底几乎不生效——调优应优先走任务级配置
  （改任务即可生效，无需动 worker）；
- 作用域是**每通道**而非任务全局：每个源 master 一个 `Channel`，各自独立建恢复池并传入同一
  taskConcurrency（`ClusterSyncTaskRunner.java:131,602,626`；两池实现为
  `Executors.newFixedThreadPool(concurrency)`，`FullRestorePool.java:76`、
  `ClusterFullRestorePool.java:42`）。实际 apply 线程总数 = 并发数 × 通道数（源 master 个数），
  再被目标拓扑（写按目标 master 连接串行化）与 `max-concurrent-tasks`（默认 2）封顶。

增量阶段有一条同构的配置：`incremental_apply_pipeline_size` 列（platform 建/改任务时写入，范围
1–10000）决定一批增量命令的条数，行值为 0 时用 `sync.engine.incremental-apply-pipeline-size`
（默认 1000）；worker 每批读一次任务行，所以改任务对下一批即生效，不需重启。它与上表的
`full-apply-pipeline-size` 是两回事：后者是全量 lane 的 RESTORE 攒批，前者是增量批次（单机一个
`MULTI`、集群每节点一条 pipeline）里的命令条数，重放窗口按它计（ADR-040 §3、§4）。

**设计主线**：条目数 + 字节数双维反压保护 worker 内存；按 wire 体积分流避免单命令超过目标
bulk-len 上限；拆批参数控制重建阶段的批次粒度；5 分钟读超时给大 RESTORE 留足余量。默认组合
（并发 4 / 队列 2000 / pipeline 100）即同步性能基准所用的默认参数组。

## 5. 解析侧设计（sync-protocol）

### 5.1 事件模型扩展

`RdbEvent`（sealed interface）新增三个变体，仅在 split 模式下产生：

```java
// RdbEvent.java 新增
record BigKeyValueBegin(int database, byte[] key, long expireAt,
                        int rdbType, long estimatedElements) implements RdbEvent {}
record KeyElement(byte[] member, byte[] value, byte[] score) implements RdbEvent {}   // 按 rdbType 语义化填充
record BigKeyValueEnd(byte[] key, long payloadBytes, long elementCount) implements RdbEvent {}
```

> **P1 落地勘误**：`KeyElement.score` 实现为 `byte[]`（解析侧已产出 `Double.toString` 文本，
> 直接透传避免二次 `parseDouble`/`toString` 往返；±inf/nan 由解析侧按 wire 特殊值归一），
> 下发侧 `SplitKeyRestoreWriter.appendCommand` 原样作为 ZADD 的 score 参数。

- `parse(Consumer<RdbEvent>)` 保持现有签名与行为（不破坏增量恢复链路）；
- 新增 `parse(Consumer<RdbEvent>, SplitOptions options)`：`options.splittableTypes()` 命中的类型走元素流，其余仍发完整 `KeyValue`；
- 关键约束：split 模式下元素**边读边发**，解析器不持有元素引用（复用单个读写缓冲），避免重新引入整体物化；
- 类型与长度在读取 value 之前已知（`RdbStreamParser` 类型常量 `:12-19`、`skipObject` 结构遍历 `:104-156`），
  阈值判定发生在物化**之前**——这是拆分路径能把大 key 内存降到 O(batch) 的前提。

### 5.2 类型支持矩阵与路由

| RDB 类型 | 编码 | 拆分方式 | 备注 |
|----------|------|----------|------|
| `TYPE_STRING`(0) | — | **首版不拆**（§14-3 已决，SETRANGE 路径推迟 P1.5）；超阈值回退 RESTORE | string 大 key 场景少，且 SETRANGE 分片期间目标持稀疏 SDS |
| `TYPE_LIST`(1) / `TYPE_LIST_QUICKLIST`(14) / `TYPE_LIST_QUICKLIST_2`(18) | listpack/ziplist 节点 | `RPUSH` 批量 | 需解码 quicklist 节点 blob |
| `TYPE_SET`(2) | hashtable | `SADD` 批量 | |
| `TYPE_SET_INTSET`(11) | intset | `SADD` 批量 | 需解码 intset blob |
| `TYPE_ZSET`(3) / `TYPE_ZSET_2`(5) | hashtable+skiplist | `ZADD` 批量 | score 用 Java `Double.toString`（最短往返表示，bit 精确） |
| `TYPE_ZSET_ZIPLIST`(12) / `TYPE_ZSET_LISTPACK`(17) | 压缩编码 | `ZADD` 批量 | 需解码 blob |
| `TYPE_HASH`(4) | hashtable | `HSET` 批量 | |
| `TYPE_HASH_ZIPMAP`(9) / `TYPE_HASH_ZIPLIST`(13) / `TYPE_HASH_LISTPACK`(16) | 压缩编码 | `HSET` 批量 | 需解码 blob |
| `TYPE_STREAM_*`(15/19/21) | — | **不支持拆分** | PEL/消费组无法用普通命令重建 |
| `TYPE_HASH_METADATA(24)` / `TYPE_HASH_LISTPACK_EX(25)`（字段级 TTL，Redis 7.4） | — | **不支持拆分** | 字段级 TTL 无法经 HSET 重建 |
| `TYPE_MODULE(6/7)`、pre-GA 编码 | — | **不支持** | 维持现有 fail-closed（解析期抛 `UnsupportedRdbTypeException`，与大小无关） |

**路由表**（"是否可拆"与"是否超阈值"是正交维度；2026-11-09 定稿：超 hard-cap 一律**跳过+告警+清单**，不再任务失败）：

| | ≤ 阈值 | > 阈值 且 ≤ hard-cap | > hard-cap |
|---|---|---|---|
| 可拆类型（list/set/zset/hash） | RESTORE（现状） | **拆分路径** | **跳过 + 告警 + 清单**（§5.3） |
| string（首版不拆） | RESTORE | 回退 RESTORE + WARN | 跳过 + 告警 + 清单 |
| 不可拆类型（stream / 字段级 TTL hash） | RESTORE | 回退 RESTORE + WARN | 跳过 + 告警 + 清单 |

不可拆类型超阈值时**不** fail-closed：单条 RESTORE 在 `proto-max-bulk-len`（默认 512MB）内本就可行；
只有超过 hard-cap（任何路径都必然失败）才跳过——跳过有显式告警与清单兜底（§5.3），不是静默缺数据。

**路由尺寸 = wire 尺寸（P1 集成测试实测钉死）**：LZF 压缩 blob 按压缩后大小参与阈值/hard-cap 判定
（`RdbStreamParser.readBlobValue`：`compressed > hardCap` 才跳过）；回退 RESTORE 的 `KeyValue` 事件
携带**仍是压缩形态**的 wire 记录，目标 RESTORE 负载即压缩字节数。推论：一个内存 200MB 但压缩后
低于阈值的 string 走的是"小 key"RESTORE 路径——合法且高效，不是漏网。

**单元素超限不变式**：单条元素（如 hash 某 field 的 value）≤ 整 key payload。只要
`hard-cap < proto-max-bulk-len` 成立（默认 480 < 512），则 ≤hard-cap 的 key 其任何元素都必然可写，
"key 可拆但元素不可写"的死角不存在。该不变式由 **precheck 校验目标 `proto-max-bulk-len` > hard-cap**
保证（`CONFIG GET proto-max-bulk-len`，取不到按默认 512MB）；若运维误配（hard-cap ≥ 实际上限），
解析侧在元素级再设一道防御判定（元素 > 目标 bulk 上限 → 该 key 终止拆分、UNLINK 临时 key、转跳过+告警），
避免依赖单一配置校验。

新增 `RdbValueDecoder`（包私有，`sync-protocol`）：负责 ziplist / listpack / intset / zipmap
blob 的元素解码。解码失败（含恶意/损坏数据）→ 该 key 回退 RESTORE；payload 仍超 hard-cap → 跳过+告警，
跳过前 `UNLINK` 已写入的临时 key。

> **实现勘误（2026-12-07）**：上表的紧凑编码 hash（9/13/16）与 zset（12/17）超阈值后，解析器此前按
> **单个条目**平铺下发（成对判定只认普通 hash 4），写入侧的 `HSET` / `ZADD` 因此拿到缺一半的元素，
> 任务失败（空指针，临时 key 不残留），拆分并不成立。默认阈值 64 MiB 下紧凑编码（默认 512 条目 ×
> 64 字节的量级）到不了拆分路径，既有用例也只覆盖了 set listpack，所以一直没暴露；阈值调低或源端
> 把 `hash-max-listpack-entries` / `-value` 调得很大时才会触发。现按本表成对下发
> （`RdbPrefixReader.arityOf`），`RdbStreamParserSplitTest.compactHashesAndZsetsSplitByPairsLikeTheirPlainForms`
> 覆盖五种编码。

### 5.3 跳过策略（2026-11-09 定稿扩展）

跳过的适用面（两类）：

1. **超 hard-cap 的任何类型 key**（§5.2 路由表最右列）——结构性不可同步；
2. **解析级不支持类型**（module 等，见下表）——与大小无关。

| 情况 | 是否可"跳过" | 默认策略 |
|------|--------------|----------|
| 超 hard-cap（任何类型）/ 单元素超 bulk 上限（防御兜底） | 适用 | **跳过 + 告警 + 清单**（本节统一语义） |
| 可同步但不可拆（stream / 字段级 TTL hash） | 不适用——RESTORE 完整支持，走 §5.2 路由表 | 回退 RESTORE |
| 老 MODULE（type 6）：模块自定义 IO 序列化，**无长度前缀** | **技术上不可能**——不实现模块编解码器就无法定位下一个 key 边界 | fail-closed（现状，不可配置） |
| MODULE_2（type 7）：payload 为长度前缀字符串 | 技术上可行（读 blob 丢弃；实现阶段用真实 module 数据验证边界） | 默认 fail-closed，可经 `full-apply-unsupported-type-policy: SKIP` 显式 opt-in |

> **P1 落地勘误**：MODULE_2 的 value 实为**操作码信封**（module 自定义 `load` 序列，opcode +
> 各自的长度/字段布局），并非一条简单的长度前缀字符串——RDB 层无法通用地"读完整个 blob 丢弃"，
> 跳过实现按 module value 结构遍历消费全部字节（复用 `skipObject` 家族的 opcode walk），
> 真实 module 数据的边界验证推迟到有实际样本时（P3 前置发现一并覆盖）。

**跳过三件套**（禁止静默跳过——跳过 = 目标缺数据，必须让用户看见）：

1. WARN 日志：key 字节长度 + key 名（**2026-11-10 修订**：原设计只打 SHA-256 指纹防敏感泄露，
   用户反馈指纹无法定位 key——平台各处（治理扫描/分布分析）本就展示完整 key 名，事件与日志
   改为直接携带 key 名，指纹仅存量旧事件兼容渲染）；
2. 计数：`sync_skipped_oversize_keys_total`（超限）/ `sync_skipped_unsupported_keys_total`（类型）；
3. **任务报告跳过清单**：每跳过一个 key 记入任务级报告（**key 名、类型、总元素个数、payloadBytes、
   原因**），FINISH/结算时供核对。元素个数语义：list/set/zset/hash 元素路径=RDB 声明长度；
   **quicklist 无整表总数——丢弃节点时顺带读各节点头（ziplist zllen/listpack 头，plain 节点=1）
   精确求和；LZF 压缩节点只解压头前缀（offset+2 字节）读头，同样精确**。节点头 0xFFFF
   （>65534 条目）、头前缀解压失败、整数编码节点、编码前 blob 不可知，这四类报 0。
   **2026-11-10 修正**：原实现遇 LZF 节点提前 return、且窥视用 readExactRaw 不喂 CRC——
   跳过点之后流错位 → 真机任务 36 `RDB checksum mismatch`、elements=0；现改为无论可知与否
   都整节点消费（peek 走 readExact 喂 CRC），可知性仅由 knowable 标志降级。
   **P1 实现通道**：`WorkerSyncExecutionPort.appendTaskEvent(taskId, "sync:split", "SPLIT_KEY_SKIPPED ...")`
   任务事件流（报告页展示归 P3）。**事件格式 v2（2026-11-10，契约 8）**：`key` 放行尾容忍空格，
   `elements` 按上述语义；v1 指纹格式仅存量事件；
4. **平台侧告警**：复用现有 `LARGE_KEY_FOUND` ruleType 触发（先例：`RiskScanService.java:329` 调
   `AlertService.trigger`，`AlertService.java:47-60`；无需 DDL 变更）。worker 侧经引擎事件/任务报告通道
   上报，平台侧接线归 P3。**✅ 已接线（2026-11-09，P3 B）**：platform `SyncSkipAlertWorker` 周期扫描
   `sync_task_event` 的 `SPLIT_KEY_SKIPPED` 前缀事件（默认 60s 一轮、600s 窗口），按 `SYNC_TASK/<taskId>`
   资源触发告警（value=任务累计跳过数），OPEN/ACKNOWLEDGED 期间不重复通知，RESOLVED 后新跳过重新打开
   （跨仓契约见 `../CONTRACT.md` 契约 8）。

**前置发现（P3，precheck 增强）**：precheck 阶段对源库 `SCAN` 采样 key 类型与 `MEMORY USAGE`，
发现 module / 不支持编码 / 超 hard-cap 的 key 时在预检报告中直接提示（含数量与类型名），让用户在
**任务创建时**决策（清理/拆分源 key 后再建任务），而不是同步跑到一半才跳过——这是比"跳过"更根本的改进。

**降级迁移里的 stream（2026-12-08，[ADR-042](adr/ADR-042-downgrade-migration-precheck.md) §3）**：迁移任务源端
高于目标端、且目标端读不了源端写出的 stream 时（7.0 – 7.1 → 6.2 及以下，7.2 及以上 → 7.1 及以下；按 RDB
类型 15 / 19 / 21 判断），采样到的 `stream` 同样记进 `findings`（`UNSUPPORTED_TYPE`），但消息写明这种键不是
跳过而是全量失败（ADR-041：worker 不重编码 stream）；预算内没采到时这一项照常 `PASSED`，消息仍提醒一句。

**可选性设计（2026-11-09 决议）**：采样是信息性前置提示，运行期"跳过+告警+清单"（§5.3）才是
正确性兜底，因此采样可整体关闭而不损失正确性。分层：
- **SCAN 采样可选**：`full-apply-precheck-sample-keys`（每节点 key 数预算，默认 500，**0 = 关闭**，
  §4）。发现项只进预检报告 WARN 提示（与 `commandHistoryRisk`/`targetDataRisk` 同级），
  **不翻转 passed**；采样失败降级为"样本不可用"提示，绝不让预检因采样失败而失败。
- **`proto-max-bulk-len` 校验不做开关**：每目标节点一次 `CONFIG GET`，成本≈0，且是 §5.2 硬不变式
  （误配现状只能靠 §7.2 元素级防御在同步深处兜底）——split 启用即校验，误配直接 fail precheck。
- **整体门控跟随 split**：`full-apply-max-restore-bytes = 0`（拆分禁用）时整个采样检查跳过，
  与运行期 `splitOptions()` 双重门控对齐。
- **2026-12-21 修订（采样做便宜）**：线上（任务 8/9/10，2026-12-21）每次预检 3.5–22 分钟，其中
  `SOURCE_KEY_SAMPLE` 是主因——5000 个键/节点的 `MEMORY USAGE` 不带 `SAMPLES` 是精确计算，对大
  hash/set/zset 是 O(N)，而预检会话的读超时又借的是全量的 5 分钟；预检跑在 worker 控制线程上，
  它每多跑一分钟，同 worker 的 START/CANCEL/RATE_LIMIT 就多等一分钟。改为：预算 5000 → **500**
  （一页 SCAN）、`MEMORY USAGE key SAMPLES 5` **估算**（64 MiB / 480 MiB 的分档对估算足够粗）、
  预检专用读超时 `precheck-socket-timeout-ms` = **30 秒**。依据：几千万键里采 500 或 5000 个都只能
  发现**密集**属性，"未发现"本就不代表没有，更大的样本换不来检测率。顺带把 `RESERVED_NAMESPACE`
  / 启动清理 / 发布 fence 共用的保留键 `SCAN` COUNT 从 1000 提到 10000——它是对目标端整库的一次游标
  全走，大目标上每个节点上千次往返；每次预检、每次 START 都走一遍。没做：预检各检查复用会话
  （每轮约 21 次建连、每次 3 个 RTT，总共 0.2 秒量级，不是瓶颈，不值得为此改八个检查的失败隔离）。

- 本轮修订将源端采样改为各主节点同时执行，每节点单独计算配置预算。SCAN 的 COUNT
  取本页剩余预算与原有页面大小 1000 的较小值。Redis 可能返回更多键，超出的部分
  不再发起 TYPE 和 MEMORY USAGE。过滤前计数，报告的 scannedKeys 是纳入采样的数量。
  单节点失败时仍只告警，报告不会使用不完整的统计结果。

## 6. 临时 key 设计

### 6.1 命名

```
Cluster：  "{" + <有效 tag> + "}" + ":__ropstmppart__:" + <taskId> + ":" + <channel>   （三段式，见下）
Standalone：__ropstmppart__:{<taskId>}:<channel>:<原key 的 SHA-256 hex 前 16 字节>
```

设计要点：

1. **同 slot 保证**（Cluster 路径，**P2 勘误：原稿"{原key 全文作 tag"对自带 hash-tag 的 key 不成立**——
   `{user:{123}:k}` 的 tag 会截断成 `user:{123`，RENAME 必 CROSSSLOT）。Redis hash-tag 取第一个 `{` 到
   其后第一个 `}` 之间的非空文本（空 tag/未闭合则整 key 参与哈希，见 cluster.c `keyHashSlot`）。
   因此按原 key 的**实际哈希输入**三段式命名：
   - 有有效非空 tag → 包裹该 tag：`{tag}:__ropstmppart__:taskId:channel`（tag 内必无 `}`，包裹精确）；
   - 整 key 哈希且 key 不含 `}` → 整 key 包裹：`{key}:__ropstmppart__:taskId:channel`（哈希输入还原为整 key）；
   - 整 key 哈希但 key 含 `}`（任何包裹形式都无法还原哈希）→ 碰撞 tag：取首个 CRC16 与原 key 同 slot 的
     无 brace ASCII 串（`rsopstmppart<i>`，确定性最小 i，平衡 14-bit 空间期望 ~16k 次尝试）。
   同 tag 的不同 key 映射到同一临时名：拆分按 channel 串行且 begin 先 `UNLINK`，名字不可能与在拆 key 重叠。
   `ClusterTargetRouter` 按 `RedisSlot.of(key)` 路由，临时 key 天然路由到同一节点。
2. **确定性命名**：同一真实 key 的临时 key 名固定。每次拆分开始先 `UNLINK` 临时 key，
   因此崩溃重跑会先清掉上一轮残留，无需全局清理扫描。
3. **保留命名空间冲突**：`TargetCommandSession.assertReservedNamespaceAvailable`
   （`TargetCommandSession.java:183`）会扫描 `__redis_ops_sync_*` 并 fail-closed。因此临时 key
   **刻意避开**该前缀，使用独立前缀 `__ropstmppart__`，不触碰现有检查；`full_progress` 等既有键不受影响。

### 6.2 可见性与 TTL

1. 拆分期间读者看到的是**旧的真实 key**，临时 key 对业务不可见（前缀私有）；
2. 收尾在一个 MULTI 内完成，原子替换：

```
WATCH fence → 校验 fence → MULTI
    RENAME  <tempKey> <realKey>          # O(1) 指针交换，原子覆盖旧值
    PEXPIREAT <realKey> <expireAt>       # 仅当源 key 有 TTL；RENAME 会继承 temp 的"无 TTL"，必须显式补
EXEC
```

3. 拆分期间目标端真实 key 与临时 key 并存，**目标内存瞬时最多多出一份大 key**，
   precheck 报告需提示该风险。

## 7. 下发侧设计（sync-service/runtime）

### 7.1 组件

```
StandaloneSyncTaskRunner / ClusterSyncTaskRunner 的 RDB 解析回调
  └─ payload > 阈值 且 allowSafeSplit → SplitKeyRestoreWriter（每 channel 单线程，串行）
       ├─ TargetCommandSession.applySplitBatch(...)   # 新增，复用 WATCH fence 事务模式
       └─ 进度上报 FullSyncProgressTracker（新增 SPLITTING_KEY 阶段，聚合上报锚点 :77-82）
```

- **串行写线程**：拆分 key 的元素批次必须严格有序，不能进恢复池的多 lane 共享队列（lane 间无顺序保证：
  `ClusterFullRestorePool.java:99-152` per-lane batcher）。拆分 key 本身按定义稀少，串行不影响整体吞吐。
- `applySplitBatch` 的两个参照（按目标形态择一）：
  - standalone 目标：`TargetCommandSession.restoreBatch`（`:319-349`，WATCH fence → MULTI → N 命令 →
    progress SET → EXEC）；
  - cluster 目标：`TargetCommandSession.restoreNodeBatch`（`:363-406`，两阶段 pipelined：先全部
    WATCH+GET，再全部 MULTI+N 命令+EXEC；**事务内无 progress SET**，进度走 MySQL 侧
    `FullSyncProgressTracker`）。
  **P2 落地说明**：两阶段 pipelined 是为"一个节点一批多 slot 命令"设计的；拆分路径单 key 串行，
  直接复用 P1 的顺序式 `applySplitBatch`（WATCH→GET→MULTI→N→EXEC），但 **WATCH 的 fence key 是临时 key
  所在 slot 的 fence**（每 slot 一个 fence key，首次使用前经 router `ensureFence` 发布），不是会话
  bootstrap slot 的 fence。会话经 `ClusterTargetRouter.MasterConnection` 的监视器复用（与恢复池 lane
  互斥，连接不另建）；writer 重连走 `reopenSplit`（关节点连接 + `refreshTopology`，MOVED 后重试自然
  路由到新 owner）。
  **ADR-040 落地说明**：按 slot 的 fence 已删除。集群目标的拆分批次现在是所在节点上不带 `WATCH` 的
  `MULTI`（`RENAME` + `PEXPIREAT` 仍原子），写者只受租约守卫约束——旧 Writer 的窗口由租约关死、
  收尾把完整的新值原子换上，见 ADR-040 第 7 节；standalone 目标仍在锚点 `WATCH` 之下，不变。
- **不得复用增量路径的 `apply()`**（现签名 `TargetCheckpoint apply(List<CommandPlan.PlannedCommand>, TargetCheckpoint, ...)`，
  destructive 检查在 `:524` 经 `SyncCommandCapabilities.destructive`）：其会拦截 `UNLINK`，且
  它以任务 cursor 确认增量进度（ADR-040 的两键模型），不适用于拆分场景。
- 新命令白名单（拆分路径专用）：`RPUSH / SADD / ZADD / HSET / RENAME / PEXPIREAT / UNLINK`（string 落地时
  追加 `SETRANGE / SETRANGE`首片所需 `SET`），需在 `SyncCommandCapabilities` 中登记为拆分路径允许集，与增量
  命令策略分类解耦。**发布注意**：`SyncCommandCapabilities` 位于 `redis-ops-sync-contract` 模块
  （`io.github.susongyan.redisops.sync.contract`，platform 以二进制依赖引用），改动需 contract 先发版、
  platform 后升级（部署顺序见 `../CONTRACT.md` 契约 1）。
  **P1 落地决议：契约白名单登记推迟到 P3**——P1 的拆分命令由 `SplitKeyRestoreWriter` 直接构造字节串
  下发（不经过增量 `apply()`/`CommandPlanner`，与命令策略天然解耦），不依赖 contract 改版即可发布；
  contract 侧能力协商随 P3 平台接线一并做。
  **P3 落地决议（2026-11-09）：不登记白名单，contract 0.3.x 不改版**——登记反而有害：finalize 批的
  `RENAME` 在 `SyncCommandCapabilities` 中属 HARD_BLOCKED（增量重放无法保证原子等价）、`UNLINK` 属
  随 `allowSafeSplit` 门控的 SAFE_SPLIT，这正是拆分收尾命令必须绕过增量命令策略层的证明；把拆分
  命令登记进策略表会制造"策略放行 = 拆分路径可用"的错觉。能力协商沿用既有
  `SyncCommandPolicy.allowSafeSplit()`（precheck 与运行期 `splitOptions()` 同一双门控）。

### 7.2 分批策略

- 批次边界：`batchBytes + next > full-apply-split-batch-bytes` **或** `batchCommands` 达上限即切批；
  单条元素超过批字节上限时独立成批（与 `ClusterFullRestorePool.java:107-132` 语义一致）；
- **元素级防御判定**（§5.2 不变式的兜底）：元素字节 > 目标 bulk 上限（precheck 探测值）→ 该 key
  终止拆分 → `UNLINK` 临时 key → 转跳过+告警；
- 收尾（RENAME + PEXPIREAT）必须是独立批次，绝不与元素批次混排——保证"要么完整旧值、要么完整新值"；
- 每批开始前 `leaseGuard.assertValid()`，批次间隔响应暂停/取消。

### 7.3 失败与恢复

| 场景 | 行为 |
|------|------|
| 元素批次连接类失败 | 重连重试 3 次（沿用 `FullRestorePool.restoreBatch` 模式，`:187-201`）；仍失败 → `UNLINK` 临时 key → 任务失败（全量从 RDB 头重来） |
| list 批次重试的二义性 | `RPUSH` 批**非幂等**：EXEC 已落但回包丢失时盲目重试会重复追加（hash/set/zset 元素级幂等无此问题）。批是原子事务，重连后先 `LLEN tempKey` 对账：等于已确认前缀 → 本批未落，安全重试；等于前缀+本批条数 → 已落，跳过继续。二值判定，无部分落盘态 |
| 元素批次目标 OOM（`OOM command not allowed`） | **不重试**（重试必然再 OOM，且现状会把 OOM 掩盖成连接错误）——立即 `UNLINK` 临时 key → 任务失败，错误信息原样透出。实施时须在重试入口按错误类型分流，修正 `FullRestorePool.java:187-201` 的掩盖问题 |
| 解码失败（压缩编码 blob） | **按阶段二分**：前缀/blob 解码失败（尚未发出任何元素事件，含 LZF 解压失败）→ 回退单条 RESTORE（≤hard-cap）；>hard-cap → 跳过+告警。**元素流阶段**（Begin 已发、元素已写入临时 key）失败 → 无干净回退点，fail-closed 任务失败（临时 key UNLINK 后抛出） |
| 进程崩溃/被接管 | 真实 key 未被触碰；新 runtime 全量重跑，拆分 key 首批前 `UNLINK` 清残留 |
| fence 被更高 generation 抢占 | standalone 目标：`WATCH` 失败抛 `FencingException`，正常失败路径；集群目标无 `WATCH`（ADR-040），由租约守卫在下一个批次边界关闭旧 Writer |
| lease 过期 | 任务转重新认领、全量重跑（非终态失败） |
| 暂停/取消 | 在批次边界生效；取消时 `UNLINK` 已创建的临时 key（writer 持有当前 key 引用） |

checkpoint 粒度维持"整个 RDB"不变，拆分 key 可安全重写。

### 7.4 超时

`TargetCommandSession` 构造时统一 `socket.setSoTimeout(...)`（`full-apply-socket-timeout-ms`，
默认 300000 = 5 分钟；precheck 会话自 2026-12-21 起传 `precheck-socket-timeout-ms`，默认 30000）。`requireMultiKeyVersion` 中临时改超时的逻辑不变（`:100-125` 现状）。
同时将单批内的命令字节总和写入执行日志，便于定位目标端慢命令。

## 8. 编码漂移（需在平台侧明示用户）

元素级重建不保留源端内部编码，目标端编码由目标配置与数据量重新决定：

- intset/listpack/ziplist 小编码 key：拆分后必然转为 hashtable/skiplist 等大编码；
- 影响：`OBJECT ENCODING` 输出不同、内存占用不同；功能语义等价。

缓解：**编码走 RESTORE 的 key 不受影响**；只有超过 64MB 的 key 才可能漂移，此类 key 本身
在源端也几乎必然是大编码。该结论需同步到平台文档与 precheck 提示。

## 9. 可观测性

| 项 | 说明 |
|----|------|
| `FullSyncProgressTracker` 新阶段 | `SPLITTING_KEY`（含当前 key 的字节数、已写入元素数/预估元素数），保持每秒聚合上报节奏（`FullSyncProgressTracker.java:77-82`） |
| Micrometer 计数 | `sync_split_keys_total`、`sync_split_elements_total`、`sync_split_batches_total`、`sync_split_fallback_total`（解码失败回退 RESTORE 次数，P1 实现为解析器 `decodeFallbacks()` 计数在 parse 收尾处一次性累入，tag `channel`）、**`sync_skipped_oversize_keys_total` / `sync_skipped_unsupported_keys_total`（跳过）** |
| 跳过清单 | 任务报告内嵌跳过明细（key 指纹、类型、payloadBytes、原因），FINISH 时可见；平台侧触发 `LARGE_KEY_FOUND` 告警（§5.3）**✅ P3 已接线**：TaskDetail `skippedKeys` + 前端跳过清单区（契约 8） |
| 日志 | 拆分开始/结束、跳过、回退各 WARN 级一条：taskId、key 字节长度、key SHA-256 前 8 字节、rdbType、元素数。**不打 key 内容**（防敏感数据泄露） |
| 指标落库 | `WorkerSyncFullProgress` 透传 split 阶段信息，Platform 侧展示沿用现有进度通道 |
| **拆分独立统计（2026-11-10 补，契约 9）** | `SPLITTING_KEY` 只是"正在拆某一个 key"的瞬时阶段，不能回答"这个任务拆了多少/多大"。为此 `sync_full_progress` 新增四列（V45）：`split_keys/split_bytes`（元素级重建并 RENAME 落地的个数与 wire payloadBytes）、`split_skipped_keys/split_skipped_bytes`（跳过的个数与 wire 大小）。拆分成功在 RENAME 收尾后经 `splitKeyDone` 喂数、跳过在 `emitSkip` 处经 `splitKeySkipped` 喂数；`parsed_keys/applied_*` 保持 RESTORE 路径语义不变。四列是通道级值（同通道各 lane 行同值，聚合只取 lane=-1）。前端全量进度面板有拆分活动时显示"拆分大 Key N 个 / X（跳过 M 个 / Y）"汇总与每通道列 |

## 10. 前置修复（P0，本方案的前置依赖）

| # | 修复 | 位置 | 状态 |
|---|------|------|------|
| 1 | 恢复池字节级背压：`Semaphore(fullApplyQueueMaxBytes)`，submit acquire / apply 后 release | `FullRestoreQueueBudget.java:7-33`、`FullRestorePool.java:86-106`、`ClusterFullRestorePool.java:54-73` | ✅ **已随 f32e271 落地**；遗留两项（配置键补录、oversized 独占许可单测）✅ **已于 2026-11-09 随 P0 补齐**（yml×2 + env example + `FullRestoreQueueBudgetTest`） |
| 2 | clone 消除（扩围）：`RdbEvent.KeyValue` **与** `RestoreRequest` 均改为"构造时 clone 一次（或解析侧直出唯一副本）、访问器直读"；`estimatedBytes` 改读字段长度 | `RdbEvent.java:6-19`、`TargetCommandSession.java:783-798`、`FullRestorePool.java:147,157,214-215`、`ClusterFullRestorePool.java:114,124,173-175` | ✅ **已实施（2026-11-09）**：`RdbEvent` 事件改为解析侧直出唯一副本（`readString` 各路径均新分配，防御性 clone 全删，`RdbEventTest` 钉契约）；`RestoreRequest` 构造时 clone 一次 + 访问器直读 + `estimatedBytes()` 收口三处同式公式（`RestoreRequestTest` 钉契约） |
| 3 | 目标连接 `SoTimeout`（§7.4） | `TargetCommandSession` 构造处 | ✅ **已实施（2026-11-09）**：`sync.engine.full-apply-socket-timeout-ms`（默认 300000，<1000ms 拒绝启动）经 Factory/PrecheckExecutor 穿透全部构造链（两 Runner、双恢复池、ClusterTargetRouter、precheck 8 处会话）；`requireMultiKeyVersion` 的临时改超时逻辑未动 |

P0 剩余两项不修，拆分路径自身会被同样的问题拖垮（元素批次同样过队列、同样涉及 payload 拷贝、同样可能被挂起的连接卡死）。

## 11. 风险与边界

| 风险 | 等级 | 缓解 |
|------|------|------|
| 拆分期间目标内存双倍（真实 key + 临时 key） | 中 | precheck 提示；阈值默认 64MB 起步 |
| **跳过策略导致目标静默缺数据** | 中 | 三件套兜底：WARN 日志 + `LARGE_KEY_FOUND` 告警 + 任务报告清单；FINISH 前核对清单（P3 报告展示） |
| 巨型 string 首版不拆：>阈值 ≤hard-cap 的 string 仍走单条 RESTORE，目标主线程阻塞与堆放大依旧 | 中 | 文档明示；P1.5 落地 SETRANGE 后消除；用户可用风险扫描提前发现 string 大 key |
| hard-cap ≥ 目标 `proto-max-bulk-len` 的误配 | 低 | precheck `CONFIG GET` 校验 + §7.2 元素级防御判定双重兜底 |
| 解码器 bug 导致数据不一致 | 高 | 解码失败一律回退 RESTORE；拆分完成后对抽样 key 做 `DEBUG DIGEST` 对比（仅测试环境启用） |
| hash tag 使临时 key 名最长约 2×key 长度 | 低 | 相对 payload 可忽略；key 名 > 16MB 直接 fail-closed |
| `allowSafeSplit` 关闭的存量任务行为变化 | 低 | 无变化：开关不满足时维持现状路径 |
| 目标为旧版本 Redis 不支持 ABSTTL 等 | 低 | 拆分命令集均为 Redis 2.6+ 命令，不引入新版本依赖 |
| 增量阶段边界：普通大 value 命令无界物化、MULTI 装配超 16MB fail-closed | 已知边界 | 非本方案范围（非目标 3）；大 key 在源端被改写引发的增量压力由租约/失败语义兜底，后续另立项 |

## 12. 测试要点

1. **单元**：`RdbValueDecoder` 对 ziplist/listpack/intset/zipmap 的往返解码；临时 key 命名与
   `RedisSlot` 一致性（原 key 自带/不自带 tag、二进制 key）；批次切分边界；`Double.toString` 分数往返；
   `FullRestoreQueueBudget` oversized 独占许可语义（补 P0 遗留）。
2. **集成**（真实 Redis，沿用现有 env-gated 测试模式：`ClusterRestoreNodeBatchRedisTest` 以
   `SYNC_BATCH_TEST_CLUSTER_SLOT0` 门控、`ClusterSyncTaskRunnerIntegrationTest` 以
   `REDIS_SYNC_CLUSTER_IT` 门控）：
   - 1 亿字段 hash、1GB list 的全量拆分同步，`DEBUG DIGEST` 比对；string 场景验证回退 RESTORE 行为
     （P1.5 前不覆盖 SETRANGE）；
   - 带 TTL / 无 TTL / 已过期 key 三种情况收尾正确性；
   - 超 hard-cap key → 跳过 + 清单记录 + 临时 key 无残留 + 任务不失败；
   - 元素超 bulk 上限（模拟误配）→ 终止拆分转跳过；
   - 目标 OOM 注入 → 不重试、错误原样透出、临时 key 已 UNLINK；
   - 拆分中途 kill worker → 重启后全量重跑 → 数据一致、无临时 key 残留；
   - list 拆分中注入"EXEC 已落但断连接"（写后杀连接）→ `LLEN` 对账后无重复元素；
   - fence 被抢占、lease 过期、目标主从切换三个故障注入；
   - stream / module / 字段级 TTL hash → 按路由表行为（回退或 fail-closed）且告警/清单正确。
3. **回归**：阈值 = 0 时全量同步行为与改动前逐字节一致（现有测试全绿）。
4. **覆盖**：新增类 80%+ 行覆盖（JaCoCo），`RdbValueDecoder` 与 `SplitKeyRestoreWriter` 优先。

## 13. 实施计划

| 阶段 | 内容 | 交付判据 |
|------|------|----------|
| P0 ✅（2026-11-09，`mvn verify` 全绿） | 前置修复剩余两项（clone 消除、SoTimeout）+ 背压遗留（配置键补录、`FullRestoreQueueBudget` 单测） | 现有测试全绿 + 新增背压/克隆单测 |
| P1 ✅（2026-11-09，`mvn clean verify` 全绿 196/196） | 解析器元素级路径（§5）+ `RdbValueDecoder` + Standalone 拆分链路（§6.1 Standalone 命名、§7）+ 跳过三件套（§5.3） | Standalone 集成测试通过（含超 hard-cap 跳过路径）——`StandaloneSyncTaskRunnerIntegrationTest#splitsOversizeKeysThroughTempKeysAndSkipsOverHardCap`：list/hash/zset/set 经临时 key 拆分 + RENAME/PEXPIREAT 收尾、string 回退 RESTORE、LZF 压缩 wire 路由（§5.2）、超 hard-cap 跳过 + 任务事件 + 无 `__ropstmppart__` 残留、拆分后增量继续；Redis 5.0.7 实例实测 |
| P1.5（可选） | string 的 SETRANGE 拆分路径（§14-3 决议推迟至此） | 500MB string 拆分 + `DEBUG DIGEST` 比对 |
| P2 ✅（2026-11-09，`mvn clean verify` 全绿 201/201（53 项环境门控跳过）） | Cluster 拆分链路（hash-tag 路由、`ClusterTargetRouter` 适配） | Cluster 集成测试通过——`ClusterSyncTaskRunnerIntegrationTest#splitsOversizeKeysThroughSlotSafeTempKeys`：三种临时 key 命名情形（有效 tag 包裹 / 整 key 包裹 / 含 `}` 碰撞 tag）逐一覆盖 slot 一致性与 RENAME 收尾、TTL 保真、超 hard-cap 跳过 + 任务事件、逐节点无 `__ropstmppart__` 残留、拆分后增量继续；本地 Redis 5.0.7 三主双集群实测。`ClusterSplitChannelTest` 另以 `RedisSlot` 断言 12 类病态 key（含 `user:{123}` 陷阱、空 tag、`}` 前置）的 slot 一致性。source-cluster→standalone 目标的通道复用 Standalone 命名与单会话通道 |
| P3 | 可观测性收尾（§9 指标/报告展示）+ precheck 采样扫描（大 key `MEMORY USAGE`、不支持类型 `SCAN ... TYPE`、`proto-max-bulk-len` 校验）+ 平台侧 `LARGE_KEY_FOUND` 告警接线。**采样可选**（`full-apply-precheck-sample-keys`，0=关闭；不变式校验与告警接线不受开关控制，见 §5.4 决议） | 平台侧可见拆分指标、跳过清单与类型风险提示。**worker 侧已完成（2026-11-09）**：`TARGET_BULK_LIMIT`（split 启用即校验、误配 fail precheck、CONFIG 读不到按 512MB）+ `SOURCE_KEY_SAMPLE`（SCAN+TYPE+MEMORY USAGE 采样、findings 仅 WARN 不翻转 passed、失败降级"样本不可用"）+ contract 白名单决议（§7.1：不登记）；**平台侧已完成（2026-11-09，P3 B）**：`SyncSkipAlertWorker` 告警接线 + TaskDetail `skippedKeys`（契约 8）；**前端已完成（2026-11-09，P3 C）**：任务详情「跳过清单」区（告警横幅 + 指纹/类型/字节/原因表格，随 5s 轮询实时更新）、FINISH 确认弹窗跳过提醒、precheck `SOURCE_KEY_SAMPLE` findings 标签、`SPLITTING_KEY` 阶段名 |

每阶段独立合入，P0 可先行发布（独立价值：单 key 堆占用从 ~9 份降到 ~2 份、消除连接挂起风险）。

## 14. 待决问题（2026-11-09 全部已决）

1. ~~超过 hard-cap 或其他无法处理的 key，是否允许配置为"跳过该 key + 告警"而非任务失败~~
   **已决：跳过 + 告警 + 报告清单**（§5.3 三件套）。理由：大 key 是个别数据的结构问题，
   不应拖死整库同步任务；缺数据风险由告警与 FINISH 前清单核对兜底。
2. ~~`full-apply-split-hard-cap-bytes` 是否需要小于 480MB~~
   **已决：维持 480MB 默认、可配置**；正确性由 precheck 校验 `hard-cap < 目标 proto-max-bulk-len`
   保证（目标若调小过 `proto-max-bulk-len`，用户须同步调小 hard-cap）。
3. ~~巨型 string 的 SETRANGE 路径是否首版就做~~
   **已决：首版不做**，string 超阈值回退 RESTORE（与现状一致），SETRANGE 落地排在 P1.5。
