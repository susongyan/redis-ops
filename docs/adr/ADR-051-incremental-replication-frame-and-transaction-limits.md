# ADR-051：增量复制帧、参数、事务与 Spool 限额解耦与链路加固

- 状态：Accepted
- 日期：2026-12-14
- 决策者：Redis Governance Platform
- 关联契约：ADR-040、ADR-041 §2、ADR-047、ADR-048、ADR-049、`ReplicationCommandReader`、
  `SourceTransactionAssembler`、`CommandPlanner`、`EncryptedSpool`、`IncrementalInbox`、
  `ApplyPacer`、`TargetCommandSession`、`StandaloneSyncTaskRunner`、`ClusterSyncTaskRunner`

## 背景

线上任务 81（`p2:6380` → `p1:6380`，Redis 5.0.4，`policy=v3`）在 RDB 下载完毕、进入 `RESTORING` 后，后台增量读线程 `readLoop`（全量与增量阶段复用同一读取路径，负责实时消费源端复制流并写入本地 spool）在已正常读取 130+ MiB 命令后，因单条增量命令触发裸异常 `RespProtocolException("REPLICATION_FRAME_LIMIT")` 进入终态 `FAILED`。

沿整条增量链路逐段核查后，确认四类相互叠加的结构性问题：

1. **四道硬编码且彼此耦合的尺寸关卡**：
   - **单帧字节上限 16 MiB**：`ReplicationCommandReader` 将单条 RESP 命令字节上限硬绑定在 `SourceTransactionAssembler.MAX_BYTES`（`16 MiB`），且仅在 `policy=v3`（`transactionBatcher != null`）时走 `readBounded()`，`v1/v2` 完全无界；
   - **单帧参数个数上限 65,536**：写死在 `ReplicationCommandReader`；而 `EncryptedSpool.decodeCommand()` 走 `RespCodec.array()` 硬编码 `1,000,000` 并直接 `new ArrayList<>(length)` 预分配，两侧限额失配且截断的大数组声明会直接触发 OOM；
   - **源端 `MULTI...EXEC` 事务上限 16 MiB / 10,000 条**：`SourceTransactionAssembler` 构造器禁止传更大值；Redis 5 的 Lua 效应复制（`EVALSHA`/`EVAL`）包装在 `MULTI...EXEC` 中，仅放宽单帧上限不放宽事务上限，大命令落入事务仍会立刻撞 `BLOCKED_TRANSACTION_LIMIT`；
   - **Spool 单条读上限 32 MiB**：`ClusterSyncTaskRunner` 与 `StandaloneSyncTaskRunner` 4 处硬编码 `32 MiB`（仅 `v3` 开启，`v1/v2` 无上限），成为放宽单帧上限后的隐形次级断点；同时 `EncryptedSpool.append()` 以 `segmentSize > 0` 决定切段，遇到大于 `segmentBytes` 的单条记录会对刚写入 4 字节魔数的空 `.pseg` 触发切段，留下 4 字节空段。
2. **报错缺乏诊断上下文**：`RespCodec` 抛裸 `"REPLICATION_FRAME_LIMIT"` / `"REPLICATION_ARGUMENT_LIMIT"`，`SourceTransactionAssembler` 抛裸 `"BLOCKED_TRANSACTION_LIMIT"`（runner 包装为泛化的 `"source transaction cannot be assembled"`），`EncryptedSpool.walk()` 将“盘上完整记录超出配置读上限”与“崩溃截断/损坏残尾”混为同一种 `RespProtocolException`，重启降配时 `truncateTornTail()` 甚至会误将已 ACK 的完整记录当残尾裁掉。
3. **大命令堆内存放大**：在默认 `-Xms1g -Xmx2g`、`max-concurrent-tasks=2` 的 worker 上：
   - 解码路径 `RespCodec` → `RespValue.Bulk`（双 clone）→ `ReplicationCommand`（再 clone）产生 **4× 瞬时堆**；
   - `EncryptedSpool.encode()` 调 `command.arguments()`（再 clone）+ 两个无初始容量 `ByteArrayOutputStream` 扩容 + 两次 `toByteArray()` + AES-GCM `doFinal` 产生 **7×–9× 瞬时堆**（单条 128 MiB 命令瞬时吃约 1 GiB）；
   - `TargetCommandSession.rejectDestructive()`、`applyMulti()`、`applyPipeline()` 每次都调 `planned.arguments()` 深拷贝整批字节数组。
4. **目标侧批量、TCP 管线死锁与限速器长阻塞隐患**：
   - `IncrementalInbox.takeLocked()` 在 `QUEUED` 态不按字节截批（与 `OVERFLOW` 的 1 MiB 批上限不一致）；
   - `CommandPlanner.splitKeys()` 把 `DEL`/`UNLINK` 展开为每 key 一条 `PlannedCommand`（20 万 key → 20 万条命令）；`TargetCommandSession.applyPipeline()` 与 `applyMulti()` 均写完全部命令才读回任何响应，大展开批或大事务写满两端 TCP 缓冲区后会双向死锁；
   - `ApplyPacer.acquire()` 持 `activeApplies` 单次 `parkNanos(wait)`，单条 128 MiB 命令在 1 MiB/s 限速下会把 `pause()`、优雅停机 10s `drain()`、动态 `RATE_LIMIT` 调参与租约检查卡死 128 秒。

## 决策

### 1. 五个独立可配参数与机械推导 Spool 读上限

新增 `ReplicationLimits` / `ReplicationLimitsConfig`，在 `application.yml` 暴露 5 个独立配置项（合法范围 fail-closed 校验），**对 `v1/v2/v3` 全策略统一生效**：

| Spring 属性 | 环境变量 | 默认值 | 合法范围 | 语义 |
|---|---|---|---|---|
| `sync.engine.replication-max-frame-bytes` | `SYNC_ENGINE_REPLICATION_MAX_FRAME_BYTES` | `134217728`（128 MiB） | `1024` .. `536870912`（512 MiB） | 单条增量 RESP 命令字节上限；硬上限对齐 Redis 默认 `proto-max-bulk-len` |
| `sync.engine.replication-max-arguments` | `SYNC_ENGINE_REPLICATION_MAX_ARGUMENTS` | `1048576`（1M） | `16` .. `10000000`（10M） | 单条命令参数个数上限；同步约束复制流读与 spool 回放解码 |
| `sync.engine.transaction-max-commands` | `SYNC_ENGINE_TRANSACTION_MAX_COMMANDS` | `100000`（10 万） | `1` .. `1000000`（100 万） | 源端 `MULTI...EXEC` 命令条数上限（与单帧解耦） |
| `sync.engine.transaction-max-bytes` | `SYNC_ENGINE_TRANSACTION_MAX_BYTES` | `134217728`（128 MiB） | `1024` .. `536870912`（512 MiB） | 源端 `MULTI...EXEC` 总字节上限，与单帧上限可独立配置 |
| `sync.engine.incremental-apply-batch-max-bytes` | `SYNC_ENGINE_INCREMENTAL_APPLY_BATCH_MAX_BYTES` | `4194304`（4 MiB） | `1024` .. `536870912`（512 MiB） | 普通增量批字节上限（对齐全量 `full-apply-transaction-max-bytes`），统一约束 `QUEUED`、`OVERFLOW`、`replaySpool` 与 `applyOrdinaryBatch`；单条超限命令始终单独成批不饿死 |

- **Spool 读上限不独立配置**：机械推导为 `replication-max-frame-bytes + 56`（`PLAIN_HEADER_BYTES 28 + IV_BYTES 12 + TAG_BYTES 16`，明文亦按最坏 56 字节推导以兼容跨加密切换的遗留 `.seg` 段），彻底杜绝配置漂移。若推导值大于 `segment-bytes`，启动时打 `WARN` 提示而不拒绝（兼容测试小段配置）。
- **零泄漏诊断（严守 ADR-041 §2）**：
  - `RespCodec` 报错附清洗后的 ASCII 命令名（`0x21..0x7E`、≤32 字符，否则 `?`）、参数下标/声明个数、触发块长度、已耗/剩余预算、配置上限与流偏移，**绝不输出任何 key 或 value 字节**；
  - `SourceTransactionAssembler.AssemblyException`（`extends IllegalStateException`）保持 `getMessage()` 严格等于既有机读码（如 `"BLOCKED_TRANSACTION_LIMIT"`），通过 `detail()` 传递条数、字节数、上限、触发命令名与偏移；
  - `EncryptedSpool` 拆分 `SpoolRecordLimitExceededException extends RespProtocolException`：真截断/损坏仍抛 `RespProtocolException` 由 `truncateTornTail()` 裁尾；盘上完整记录超出调低后的配置上限时抛 `SpoolRecordLimitExceededException`（含记录长度、当前上限、段名、偏移及调高参数指引），`truncateTornTail()` 显式重抛而绝不删数据。

### 2. 消除大命令堆内存放大（零磁盘格式变更）

- `ReplicationCommand` / `CommandPlan.PlannedCommand` 保持公开不可变克隆契约不变，同时提供包内只读 `rawArguments()`、`writeResp(OutputStream)`、`encodedBytes()`、`respCrc32()` 与 `commandName()`。
- `RespCodec.readCommandArguments*` 直接解码为 `List<byte[]>`，跳过 `RespValue.Bulk` 双克隆；`RespCodec.array()` 上限提升至 `HARD_MAX_ARGUMENTS` 且初始容量限制为 `Math.min(length, 64)`，防止截断声明 OOM。
- `EncryptedSpool.append()` 在锁外流式计算 CRC32 与帧长：
  - `NONE` 模式直接将 28 字节头部 + `command.writeResp(commandOutput)` 流式写入 64 KiB 缓冲；
  - `AES_GCM` 模式（SunJCE 加密模式逐块吐出密文）通过 `GcmEncryptingOutputStream` 以 64 KiB 复用块流式 `Cipher.update()` + `doFinal()` 写出认证标签，磁盘字节与既有 `.seg` 格式**逐位一致**，峰值瞬时缓冲仅 ~128 KiB；
  - 修复轮转条件 `segmentSize > 0` → `activeRecordBytes > 0`，避免大于 `segmentBytes` 的单条记录制造 4 字节空 `.pseg`。
- `EncryptedSpool.decodeCommand()` 明文走 `LimitedInputStream` + `CheckedInputStream` 直接流式送入 `RespCodec.readCommandArguments(length, commandMaxArguments)`（零整帧 `byte[]`），密文直接在 `plain` 切片偏移上校验 CRC 并解码。

### 3. `SAFE_SPLIT` 同槽分块、目标侧分块线 I/O 与可中止限速

- **`CommandPlanner` 同槽分块**：`DEL`/`UNLINK` 按 slot（单机 `-1`）每 512 个 key 聚为一条命令；`MSET` 按 slot 以 512 对 / 4 MiB 为阈值（每块至少 1 对）按扫描顺序刷出，严格保同 key 重复写时的因果顺序且 Cluster 无 `CROSSSLOT`。
- **`TargetCommandSession` 线级分块 I/O**：`PIPELINE_IO_CHUNK_COMMANDS = 1000`、`PIPELINE_IO_CHUNK_BYTES = 1 MiB`：
  - `applyPipeline()` 逐块验租、零拷贝写出、flush 并读回该块全部响应，跨块累计全局错误下标与拒绝数；
  - `applyMulti()` 单块内保持 1 flush / 1 RTT 快路径；超单块时仍维持单次原子 `MULTI ... EXEC`，按块分批发送并读回 `+QUEUED`，尾块发 `EXEC + WATCH + GET`，中途失租或协议异常立即关闭连接让 Redis 回滚未提交事务。
- **`applyOrdinaryBatch` 子切批与状态一致**：按展开后的 `PlannedCommand` 条数与字节数子切批，局部跟踪 `db` 并在真正提交前落回 `sourceDatabase`，避免中途切批或 `pausedTurn` 刷新 `deferredCursor` 时 `sourceDatabase` 漂移。
- **`ApplyPacer` 移出 `activeApplies` 且 200ms 分片可中止**：新增 5 参 `acquire(..., BooleanSupplier abortWait)` 以 ≤200ms 分片等待，中止时不透支新批次额度；新增 `limitsUpdated(rate, bw)` 在运行时调大/关闭限速时向下收敛 `nextFreeNanos`，200ms 内解除长阻塞；`updateLimits()` 立即通知 `applyPacer`。

## 后果

- **收益**：
  - 16–128 MiB（可配至 512 MiB）的增量大命令、超 65,536 参数的大集合/批量命令及大 Lua/事务流不再误撞硬编码上限，且 `v1/v2/v3` 全策略行为统一、读与回放零漂移；
  - 大命令在解码、落盘、回放与写目标全链路上的堆内存放大由 4×–9× 压低至 ~1×–2×，默认 `-Xmx2g` 可平稳承载单条 128 MiB 命令；
  - 报错直指命令名、参数位置、字节大小、上限与流偏移且零数据泄漏；
  - 彻底消除大展开批/大事务下的 TCP 双向死锁，以及大命令低限速下的 `pause()`/`drain()`/调参长卡顿。
- **升级与回滚注意（零 DDL、零契约破坏、零盘格式变更）**：
  - 新 worker 可直接读取旧 worker 写入的 `.pseg`/`.seg`；但若在 Apollo 上将 `replication-max-frame-bytes` 调高至 >16 MiB，**须先将所有 `redis-ops-sync` worker 实例全量升级至含 ADR-051 的版本**，避免故障切换回旧 worker 时撞上旧 16 MiB/32 MiB 硬限额。
  - 若降配调低 `replication-max-frame-bytes` 后重启遇到盘上既有更大记录，worker 会以 `SpoolRecordLimitExceededException` 快速 fail-closed 并提示调高参数，绝不误截尾丢数据。
  - 已知存量静态文案说明（不破坏契约、可后续随前端发版润色）：`SyncCommandCapabilities.java:65` 与 `SyncTasksPage.jsx:248` 的静态说明仍提及旧“10,000 条 / 16 MiB”示例值，运行时真实触发上限与诊断已完整展示于 `last_error` 与任务事件中。

## 替代方案与取舍

- **不对增量单 key 集合命令（`HSET`/`HMSET`/`HDEL`/`SADD`/`SREM`/`ZADD`/`ZREM`/`RPUSH`/`LPUSH`）做拆分**：
  1. 这些命令在 `SyncCommandCapabilities` 中归属 `SINGLE_KEY` 而非 `SAFE_SPLIT`，拆分会背离契约分类；
  2. Cluster 目标管线没有 `MULTI`，把单 key 写入拆成多条命令会破坏原命令的原子性，且 `LPUSH`/`RPUSH` 等非幂等命令在不确定重试时会产生重复或乱序元素；
  3. `ZADD`/`HSETEX` 等命令携带版本敏感的选项标志；
  4. 放宽单帧上限（默认 128 MiB，最高 512 MiB）与参数上限（默认 1M，最高 10M）后，源端合法的单 key 集合写命令可直接原样原子同步，与本身不可拆的 `SET`/`RESTORE` 保持一致。本次仅对契约已定义为 `SAFE_SPLIT` 的 `DEL`/`UNLINK`/`MSET` 做同槽分块。
- **不把 Spool 单条读上限暴露为独立配置项**：独立配置在运维调大 `replication-max-frame-bytes` 时极易漏改导致回放阶段才爆错；机械推导为 `maxFrameBytes + 56` 在架构上消灭了配置漂移。

## 落地与验证

- 协议层（`sync-protocol`）：`ReplicationCommand`、`CommandPlan`、`RespCodec`、`ReplicationCommandReader`、`SourceTransactionAssembler`、`SourceExecutionBatcher`、`CommandPlanner`、`SourceTransactionPlanner`、`TargetDialectRewriter`。
- 运行层（`sync-service`）：`ReplicationLimits`、`ReplicationLimitsConfig`、`SpoolRecordLimitExceededException`、`EncryptedSpool`、`SourceReplicationSession`、`IncrementalInbox`、`ApplyPacer`、`TargetCommandSession`、`StandaloneSyncTaskRunner`、`ClusterSyncTaskRunner`、`StandaloneSyncTaskRunnerFactory`。
- 配置示例：`sync-service/src/main/resources/application.yml`、`deploy/conf/redis-ops.env.example`、`deploy/config/application.yml.example`。
- 单元测试覆盖：`BoundedReplicationReaderTest`、`SourceTransactionAssemblerTest`、`CommandPlannerTest`、`EncryptedSpoolTest`、`IncrementalInboxTest`、`ApplyPacerTest`、`SourceReplicationSessionTest`、`StandaloneSyncTaskRunnerFactoryTest`、`StandaloneTransactionExecutionTest`、`ClusterTransactionExecutionTest`、`TargetCommandSessionChunkingTest`。
