# ADR-046：目标端 `FLUSH` 改用实时拓扑解析并禁止零节点静默成功

- 状态：Accepted
- 日期：2026-12-08
- 决策者：Redis Governance Platform
- 关联契约：`TargetResetter`、`NativeSyncCoordinator`、`RedisDataEndpointResolver`、ADR-040、
  ADR-042

## 背景

在 2026-12-08 的平台实跑验证中发现：一个刚通过平台注册、尚未执行过资产发现（`redis_node` 表
中无节点记录）的 Cluster 目标集群，在任务配置 `target_reset_mode = FLUSH` 并确认执行后，任务
顺利进入 `FULL_SYNCING` 并在事件流中没有任何 `TARGET_FLUSH` 记录，目标端既有数据也完全没有
被清空。

排查 `TargetResetter` 与 `NativeSyncCoordinator` 发现两处叠加缺陷：

1. **数据源陈旧且依赖离线资产表**：`TargetResetter.flush` 在 `CLUSTER` 和 `SENTINEL` 模式下
   调用 `WorkerTopologyPort.discover(cluster)`，其实现 `WorkerMyBatisAssetReader` 仅读取
   MySQL 的 `redis_node` 表，而非向目标 Redis 查询实时拓扑。
   - 若目标资产尚未跑过发现，`redis_node` 为空：`CLUSTER` 模式下循环体一次也不执行，直接返回
     空列表 `[]`；`SENTINEL` 模式下 `orElseThrow()` 抛出无说明的 `NoSuchElementException`。
   - 若目标集群发生过主从切换或扩缩容而资产表尚未刷新，`TargetResetter` 会漏清新增主节点，或向
     已降级为从节点的旧主发 `FLUSHDB` 导致 `READONLY` 失败。
   - 同期 Worker 内其他全部数据面组件（`SyncPrecheckExecutor`、`ClusterSyncTaskRunner`、
     `ClusterTargetRouter`、`SyncReservedKeyJanitor`、`TargetEncodingResolver`）均已统一改用
     `RedisDataEndpointResolver` 查询实时 `CLUSTER SLOTS` / `SENTINEL GET-MASTER-ADDR-BY-NAME`，
     仅剩 `TargetResetter` 仍依赖 `WorkerTopologyPort`。
2. **协调器对空结果静默放行**：`NativeSyncCoordinator.resetTarget` 将 `resetResults == null`
   归一化为空列表，随后仅检查 `!failed.isEmpty()`。当 `resetResults` 为空时，既不写入任何
   `TARGET_FLUSH` 事件，也不阻断启动，直接推进到 `FULL_SYNCING`，违背破坏性目标重置"必须明确
   验证每个主节点成功、否则失败关闭"的安全边界。

## 决策

1. **`TargetResetter` 改用实时拓扑解析**：
   - 将 `TargetResetter` 对 `WorkerTopologyPort` 的依赖替换为 `RedisDataEndpointResolver`。
   - `CLUSTER` 模式通过 `endpoints.resolveClusterMasters(profile)` 查询目标实时 `CLUSTER SLOTS`
     （内置 0–16383 全槽位覆盖校验），按主节点端点去重（同一主节点负责多个非连续槽段时只清空
     一次），对每个实时主节点执行 DB 0 的 `FLUSHDB`。
   - `SENTINEL` 与 `STANDALONE` 模式通过 `endpoints.resolvePrimary(profile)` 解析实时主节点（并
     校验 `seedEndpoints` 非空），对其执行目标 DB 的 `FLUSHDB`。
   - 实时拓扑解析抛出 `IOException` 或返回空主节点集合时，`TargetResetter.flush` 直接抛出带完整
     原因链的 `IllegalStateException`，不再返回空结果。
2. **`NativeSyncCoordinator.resetTarget` 强制非空防线**：
   - 当 `task.flushTarget()` 为真且 `resetter.flush(...)` 返回 `null` 或空列表时，立即抛出
     `IllegalStateException`，由协调器中止已准备的 runner 并将任务转为 `FAILED`（写入事件与
     `last_error`），绝不进入 `FULL_SYNCING`。
3. **不改变预检查 `SOURCE_CONNECTION` / `TARGET_CONNECTION` 语义**：
   - 预检查中 `WorkerTopologyPort` 仍保留用于展示平台资产台账节点数；数据面连接、版本校验、
     保留键检查、清空与同步均以实时拓扑为唯一事实源。

## 后果

### 正面后果

- 无论目标资产是否已跑过离线发现、是否刚经历主从切换或扩缩容，`FLUSH` 模式都能准确清空目标端
  每一个实时主节点并逐节点记录 `TARGET_FLUSH` 事件。
- 若目标 Cluster 槽位不完整、全部种子不可达、Sentinel 无法解析主节点、或任何原因产生零节点清空
  结果，任务在进入全量同步前失败关闭，杜绝"以为已清空实则保留脏数据"的静默错误。
- Worker 内全部数据面读写路径（预检探测、清空、全量恢复、增量路由、保留键清理）对拓扑来源达成
  一致：全部以实时 `RedisDataEndpointResolver` 为准。

### 负向影响与约束

- `TargetResetter` 的构造参数从 `WorkerTopologyPort` 变为 `RedisDataEndpointResolver`（均为
  Spring Bean，无外部配置变更）。
- 原先依赖未 stub 的 Mockito 空列表通过测试的 `NativeSyncCoordinatorTest` 用例需显式返回至少
  一条成功的 `ResetResult`。

## 替代方案与取舍

1. **在预检查中强制要求 `redis_node` 非空（拒绝未发现资产启动）**：即使强迫先跑发现，主从切换
   或扩缩容后的窗口期里 `redis_node` 仍然可能过期，无法根治拓扑陈旧问题。
2. **实时拓扑失败时回退到 `redis_node` 表**：回退到过期台账在主从切换后会误连旧主或漏掉新主，
   对破坏性 `FLUSH` 动作风险更高，因此明确不回退、直接失败关闭。

## 落地与验证

1. `TargetResetter` 改用 `RedisDataEndpointResolver`，增加单测覆盖 Cluster 多槽段去重、空结果与
   拓扑异常失败关闭、Sentinel 实时主解析及 Standalone 空种子拒绝。
2. `NativeSyncCoordinator.resetTarget` 增加零结果失败关闭校验及对应单测。
3. 一次性 Redis 集群集成测试：在目标集群写入预置数据、不依赖任何 DB `redis_node` 行，验证
   `TargetResetter.flush` 实际清空全部实时主节点并逐节点返回 `SUCCESS`。
