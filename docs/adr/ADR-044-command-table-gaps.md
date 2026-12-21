# ADR-044：补齐命令表缺口，并收口预检查的历史命令风险

- 状态：Accepted（2026-12-08 完成 5.0.7 – 8.4 源码核对后转入实施；2026-12-15 第 8 节补漏 `SCRIPT`）
- 日期：2026-12-08（2026-12-15 修订）
- 决策者：susongyan
- 关联契约：ADR-040（阻塞后不跳过，只能重新全量）、ADR-041（第 1 节末的命令表缺口）、
  ADR-042（第 2、5 节；`DOWNGRADE_RISK` 与本文联动）、ADR-039（事件与日志不带值）、
  ADR-045（降级增量 A 类改写）、`CONTRACT.md` 契约 1（平台先升、worker 后升）
- 涉及仓库：`redis-ops-sync-contract`（0.3.2 → 0.3.3；第 8 节 0.3.3 → 0.3.4）、
  `redis-ops-platform`、`redis-ops-sync`（前端不改）

## 背景

ADR-041 第 1 节末与 ADR-042 第 5 节列出了一批命令表缺口：这些命令不在契约 jar 的
`SyncCommandCapabilities` 里，worker 规划器按未知命令失败关闭，直接报
`BLOCKED_UNSUPPORTED_COMMAND`。问题与降级无关，同版本同步一样阻塞。

2026-12-08 对 Redis 5.0.7（87 条写标志命令）、6.0.20、6.2.24、7.0.10（99 条写标志命令）、
7.2.17、7.4.12、8.0、8.2.12 与 8.4 的源码命令表与传播实现逐条核对，并在一次性实例
（7.0.10 → 5.0.7）上抓流实测缺口命令的复制传播形式，结果分成两类问题：

1. **命令表本身的缺口**：
   - 5.0.7 上带写标志但不在 `SyncCommandCapabilities` 里的有 20 条：`BLPOP`、`BRPOP`、
     `BZPOPMAX`、`BZPOPMIN`、`GEOADD`、`GEORADIUS`、`GEORADIUSBYMEMBER`、`LPUSHX`、
     `MIGRATE`、`MOVE`、`PFDEBUG`、`RESTORE-ASKING`、`RPUSHX`、`SETRANGE`、`SPOP`、
     `SWAPDB`、`XCLAIM`、`XREADGROUP`、`ZPOPMAX`、`ZPOPMIN`。
   - 7.0.10 新增且不在表里的有 10 条：`BLMOVE`、`BLMPOP`、`BZMPOP`、`GEOSEARCHSTORE`、
     `GETDEL`、`GETEX`、`LMPOP`、`XAUTOCLAIM`、`ZMPOP`、`ZRANGESTORE`；另有不在上述写标志
     表里的 `PUBLISH`（单机源端会进复制流）、`SPUBLISH`（7.0+ 单机源端会进复制流）与
     `FUNCTION LOAD` / `DELETE` / `FLUSH` / `RESTORE`（7.0 起原样传播）。
   - 7.2 – 8.4 新增写命令经源码核对如下：
     - **7.2**：无新增写命令。
     - **7.4（+5）**：`HEXPIRE`、`HEXPIREAT`、`HPEXPIRE` 均在源端改写成 `HPEXPIREAT`（或
       `HDEL`）再传播；`HPEXPIREAT` 与 `HPERSIST` 原样传播（键均在 index 1）。
     - **8.0（+4）**：`HGETDEL` 改写成 `HDEL`；`HGETEX` 改写成 `HPEXPIREAT` / `HPERSIST` /
       `HDEL`；`HSETEX` 原样传播（键在 index 1，相对 TTL 改写成 `PXAT`）；`SFLUSH` 为破坏性
       槽清空（`flushCommandCommon(FLUSH_TYPE_SLOTS)`）。
     - **8.2（+2 + 选项）**：`XDELEX`、`XACKDEL` 原样传播（键在 index 1）；`XADD` / `XTRIM`
       新增 `KEEPREF` / `DELREF` / `ACKED`。
     - **8.4（+3 + 选项）**：`DELEX` 改写成 `DEL`；`MSETEX` 为原子多键写（带 `NX`/`XX`/TTL，
       不可安全拆分）；`TRIMSLOTS` 为集群槽迁移内部清理；`SET` 新增条件选项
       `IFEQ` / `IFNE` / `IFDEQ` / `IFDNE`（无 TTL 时原样传播）。
   - 其余源码核对结论：
     - **`XCLAIM` 5.0 / 6.0 / 6.2 / 7.0 一致性**：`streamPropagateXCLAIM` 在 5.0.7、6.0.20、
       6.2.24、7.0.10 完全一致，固定 14 参 `XCLAIM <key> <group> <consumer> 0 <id> TIME <ms>
       RETRYCOUNT <n> FORCE JUSTID LASTID <id>`，键固定在 index 1。当前 `XCLAIM` 不在
       `SINGLE_KEY` 里，导致任何不带 `NOACK` 的 `XREADGROUP` 与 `XAUTOCLAIM` 在第一条消费读
       即 `BLOCKED_UNSUPPORTED_COMMAND`。
     - **`MIGRATE` 传播形式**：5.0.7 – 8.2.12 的 `migrateCommand` 在带 `COPY` 时不传播，不带
       `COPY` 时对已确认迁移的键改写为 `DEL k1 k2 …` 传播；`MIGRATE` 本身永不进入复制流。
     - **`XSETID` 5.0 / 6.0 / 6.2 行为**：`xsetidCommand` 在 5.0.7、6.0.20、6.2.24 完全一致
       （严格 3 参 `XSETID key last-id`），只有 7.0 新增 `ENTRIESADDED` / `MAXDELETEDID`。
2. **既有预检查 `SOURCE_COMMAND_HISTORY` 误报严重**：
   - `SyncPrecheckExecutor.commandHistoryRisk` 对 `INFO commandstats` 里的每一条命令都按首词
     送 `SyncCommandCapabilities.classify`，不区分只读与写入，也不做"应用名 → 传播名"映射。
     在 ADR-042 经平台验证的任务 69 – 73 里，`TYPE`（209,936 次）、`PTTL`、`DUMP` 以及
     worker 预检查发出的 `INFO`、`CLUSTER SLOTS`、`FUNCTION LIST`、`SLOWLOG LEN`、`HELLO`
     全部被报成 `UNKNOWN_BLOCKED`，真正会阻塞同步的命令淹没在噪音里。
   - 同时，不会原样传播的写命令（如 `GEOADD` → `ZADD`、`SPOP` → `SREM`、`GETDEL` → `DEL`、
     `HEXPIRE` → `HPEXPIREAT`、`MIGRATE` → `DEL`）按应用名被报成未知命令。

## 决策

### 1. 补进 `SINGLE_KEY`（11 条）

以下 11 条均为单键写入，键位置固定（index 1），集群路由与 `CommandKeySemantics` 无需新概念：

- 5.0 – 7.0（6 条）：`SETRANGE`、`ZPOPMIN`、`ZPOPMAX`（带个数的 `ZPOPMIN z 2` 5.0.7 已有且
  实测通过，不是降级风险）、`LPUSHX`、`RPUSHX`、`XCLAIM`（补进后常规 `XREADGROUP` 与
  `XAUTOCLAIM` 链路打通）
- 7.4 – 8.2（5 条）：`HPEXPIREAT`、`HPERSIST`、`HSETEX`、`XDELEX`、`XACKDEL`

### 2. 补进 `CONDITIONAL_MULTI_KEY`（4 条，集群须同槽）

这 4 条在策略 `v2` / `v3` 下单机与集群同槽可安全转发，跨槽则按既有规则 `BLOCKED_CROSS_SLOT`；
在 `v1` 策略下归 `HARD_BLOCKED`（不再报 `UNKNOWN_BLOCKED`）：

- `ZRANGESTORE`（6.2 起；键位置：`dst` index 1 `WRITE`、`src` index 2 `READ`）
- `GEOSEARCHSTORE`（6.2 起；键位置：`dst` index 1 `WRITE`、`src` index 2 `READ`）
- `GEORADIUS`、`GEORADIUSBYMEMBER`（仅带 `STORE` 或 `STOREDIST` 时写，不带时为只读不进复制
  流；按 Redis `geo.c` 严格解析 `ASC` / `DESC` / `ANY` / `COUNT <n>` / 唯一 `STORE <dst>` 或
  `STOREDIST <dst>`，拒绝 `WITHDIST` / `WITHHASH` / `WITHCOORD` 及未知或重复选项；键顺序先
  发 `dst`（`WRITE`）再发 `src`（index 1 `READ`），确保拒绝事件报写入键）

`CommandKeySemantics` 补充这 4 条的键提取与读写角色，确保 key 过滤器、保留命名空间检查、
同槽校验都按真实键位置工作。

### 3. 新增"无键、原样转发"类 `KEYLESS_FORWARD`（2 条）

这类命令不带业务键，不属于 `SINGLE_KEY` 或 `CONDITIONAL_MULTI_KEY`，在
`SyncCommandCapabilities`（暴露 `keylessForward(String)`）与 `CommandPlanner` 里单独归类，
不经 key 过滤，受任务策略 `additionalBlockedCommands` 控制；不进入 `SourceTransactionPlanner`
的多命令事务（在 `MULTI` / `EXEC` 内遇到时仍失败关闭）：

- **`PUBLISH`**：仅单机源端会将其写入复制流（集群源端不复制 `PUBLISH`）。若任务策略显式屏蔽
  `PUBLISH` 则 `BLOCKED_COMMAND_POLICY`；目标为集群时在 planner 跳过并计过滤观测（`IGNORED`，
  不阻塞）；目标为单机时原样转发（校验恰好 3 参，异常参数 `BLOCKED_COMMAND_ARGUMENTS`）。
- **`FUNCTION LOAD`**：7.0 起原样传播（`FUNCTION LOAD [REPLACE] <payload>`）。若任务策略显式
  屏蔽 `FUNCTION` 则 `BLOCKED_COMMAND_POLICY`（因 `SyncCommandPolicy` 屏蔽列表不允许含空格，
  按主命令名 `FUNCTION` 匹配）；校验参数严格匹配 `FUNCTION LOAD [REPLACE] <payload>`，否则
  `BLOCKED_COMMAND_ARGUMENTS`；目标最低主节点版本低于 7.0 时在 planner 层直接返回
  `BLOCKED_UNSUPPORTED_REDIS_VERSION`；目标 ≥ 7.0 时统一改写为
  `FUNCTION LOAD REPLACE <payload>` 以满足 ADR-040 不确定批次重放幂等性。单机目标在常规
  `MULTI` / `EXEC` 批次内执行，Cluster 目标使用保留槽位 `CommandPlan.ALL_MASTERS_SLOT` 由
  `ClusterTargetRouter` 广播到当前拓扑的全部主节点（与 Redis 自身 `REQUEST_POLICY:ALL_SHARDS`
  一致，并按节点确认结果支持断连重试）。
- **脱敏约束（延续 ADR-039）**：`FUNCTION` 任何事件、日志与 `last_error` 绝不记录脚本源码、
  参数内容或 `key=` 字段（`TargetCommandRejectedException.keyOf` 对 `FUNCTION` 固定返回空串）；
  `PUBLISH` 只允许记录命令名、参数个数（拒绝事件 `key=` 仅取 channel 名且截断，绝不记录消息体）。

`SPUBLISH`（7.0+ 分片发布，仅单机传播）本轮暂不放行，保持未知命令失败关闭，避免跨版本与集群
分片语义混淆。

### 4. 明确拒绝，写入已知阻塞类别

以下 10 条明确记入 `HARD_BLOCKED`（不再算作"未知命令"）：

- `MOVE`、`SWAPDB`：跨库写入，破坏任务单 DB 映射边界。
- `PFDEBUG`：内部调试命令。
- `RESTORE-ASKING`、`TRIMSLOTS`：集群槽迁移内部命令，不应出现在业务同步回放中。
- `MIGRATE`：源端实际传播 `DEL`（或带 `COPY` 不传播），复制流里永不该出现 `MIGRATE`，防御性
  归 `HARD_BLOCKED`。
- `MSETEX`（8.4 起）：原子多键带条件/TTL 写入，不可安全拆分。
- `FUNCTION DELETE`、`FUNCTION FLUSH`、`FUNCTION RESTORE`：涉及未跟踪的库状态或破坏性清理。

以下 1 条记入 `DESTRUCTIVE`（与 `FLUSHDB` / `FLUSHALL` 同等处理，始终阻塞）：

- `SFLUSH`（8.0 起）：集群槽级清空，会清除同步控制状态。

### 5. 收口预检查 `SOURCE_COMMAND_HISTORY`

`SyncPrecheckExecutor.commandHistoryRisk` 做两处收口：

1. **只评估写与可能复制的命令**：预检查读取源端 `COMMAND`（7.0+ 递归解析第 10 项子命令数组，
   将 `|` 归一化为空格并大写，与 `INFO commandstats` 键名一致），只保留带 `write` 标志、或带
   `may_replicate` 且不带 `readonly` 标志（从而排除 `PFCOUNT`）的命令，并始终纳入
   `PUBLISH`、`EVAL`、`EVALSHA`、`FCALL`、`MULTI`、`EXEC`、`DISCARD`（覆盖 5.0 / 6.x 无
   `may_replicate` 标志以及事务控制命令）。由此 `TYPE`、`PTTL`、`DUMP`、`INFO`、
   `CLUSTER SLOTS`、`CLUSTER NODES`、`FUNCTION LIST`、`SLOWLOG LEN`、`HELLO`、
   `CONFIG RESETSTAT`、`SCAN`、`EVAL_RO`、`FCALL_RO`、`PFCOUNT` 等不再进入
   `SOURCE_COMMAND_HISTORY` 的 `risks`，同时模块写命令（带 `write` 标志）仍会自动被检出。
   若 `COMMAND` 因 ACL 或改名不可用，退回覆盖 Redis 5.0 – 8.4 全部写与复制命令的静态清单，并在
   检查文案中注明已退回静态清单、未覆盖第三方模块写命令。
2. **按完整键名做"应用名 → 传播名"映射后再分类**：先匹配完整键名（避免 7.0+ `FUNCTION LOAD` /
   `FUNCTION DELETE` 被拆成 `FUNCTION` 误判），再做静态映射：

| `INFO commandstats` 里的命令 | 映射后的分类命令 | 分类说明 |
|---|---|---|
| `BLPOP` / `BRPOP` | `LPOP` / `RPOP` | 按单键放行 |
| `BZPOPMIN` / `BZPOPMAX` | `ZPOPMIN` / `ZPOPMAX` | 补表后按单键放行 |
| `ZMPOP` / `BZMPOP` | `ZPOPMIN` / `ZPOPMAX` | 补表后按单键放行（含带个数形式） |
| `LMPOP` / `BLMPOP` | `LPOP` / `RPOP` | 按单键放行（降级风险见 `DOWNGRADE_RISK`） |
| `BLMOVE` | `LMOVE` | 按条件多键评估（降级风险见 `DOWNGRADE_RISK`） |
| `BRPOPLPUSH` | `RPOPLPUSH` | 按条件多键评估（`v2`/`v3` 放行，`v1` 阻塞） |
| `GEOADD` | `ZADD` | 按 `ZADD` 评估 |
| `GETSET` / `SETEX` / `PSETEX` / `INCRBYFLOAT` | `SET` | 降级风险仍由 `DOWNGRADE_RISK` 报告 |
| `GETDEL` / `DELEX` / `MIGRATE` | `DEL` | 按 `DEL` 评估（受 `allowSafeSplit` 约束） |
| `GETEX` | `PEXPIREAT` | 按单键放行 |
| `HINCRBYFLOAT` | `HSET` | 按 `HSET` 评估 |
| `SPOP` | `SREM` | 按 `SREM` 评估 |
| `HGETDEL` | `HDEL` | 按 `HDEL` 评估 |
| `HEXPIRE` / `HEXPIREAT` / `HPEXPIRE` / `HGETEX` | `HPEXPIREAT` | 补表后按单键放行（降级风险见 `DOWNGRADE_RISK`） |
| `XREADGROUP` / `XAUTOCLAIM` | `XCLAIM` | 补表后不因未知命令误报；`NOACK` 降级走 `DOWNGRADE_RISK` |
| `XGROUP CREATE` / `SETID` / `DESTROY` / `CREATECONSUMER` / `DELCONSUMER` | `XGROUP` | 按单键放行（降级风险见 `DOWNGRADE_RISK`） |
| `FCALL` | `FCALL` | 保留风险提示："仅传播函数内写入效果，按内部命令校验"；`FCALL_RO` 只读过滤 |
| `FUNCTION LOAD` | `FUNCTION LOAD` | 7.0+ 放行，低于 7.0 目标阻塞（降级风险见 `DOWNGRADE_RISK`） |

### 6. 与 `DOWNGRADE_RISK`（ADR-042）的联动

新放行的版本相关写入同步补入 `DowngradeRefusals` 与 `TargetCommandRejectedException` 参数版本
提示：

- `ZRANGESTORE`、`GEOSEARCHSTORE`（源端 ≥ 6.2、目标端 < 6.2）
- `FUNCTION LOAD`（源端 ≥ 7.0、目标端 < 7.0）
- `HPEXPIREAT`、`HPERSIST`（以及传播为它们的 `HEXPIRE` / `HEXPIREAT` / `HPEXPIRE` / `HGETEX`；
  源端 ≥ 7.4、目标端 < 7.4）
- `HSETEX`（源端 ≥ 8.0、目标端 < 8.0）
- `XDELEX`、`XACKDEL`，以及 `XADD` / `XTRIM` 的 `KEEPREF` / `DELREF` / `ACKED`（源端 ≥ 8.2、
  目标端 < 8.2）
- `SET` 的 `IFEQ` / `IFNE` / `IFDEQ` / `IFDNE`（源端 ≥ 8.4、目标端 < 8.4）

### 7. 契约版本与部署顺序

- 命令表位于 `redis-ops-sync-contract` 的 `SyncCommandCapabilities`，升级契约版本
  `0.3.2 → 0.3.3`；不改变任务的 `policyVersion`（仍为 `v3`），也不改 `CONTRACT.md` 契约 10
  （契约 10 为增量批大小，与命令表无关）。
- 按 `CONTRACT.md` 契约 1，部署顺序为：先升级并重启平台（读新契约、展示新命令分类），再升级
  worker；前端沿用既有分类枚举，无需改动。

### 8. 修订（2026-12-15）：补漏 `SCRIPT`（契约 0.3.3 → 0.3.4）

测试环境任务 82（源端 Redis 5.0.7）在增量阶段 `BLOCKED`，事件记录是
`SCRIPT at offset 761006728831 (2 arguments)`，即应用发出的 `SCRIPT FLUSH`。第 1 – 4 节的清点
只看带写标志的命令；`SCRIPT` 不带写标志却会进复制流，于是既不在 `SINGLE_KEY` 等集合里，也不在
`HARD_BLOCKED` / `SKIPPED` 里：事务外落到 `CommandPlanner.plan` 的最后一行按未知命令报
`BLOCKED_UNSUPPORTED_COMMAND`，事务内被 `SourceTransactionPlanner` 的第一轮校验同样拒绝。

2026-12-15 在一次性 Redis 5.0.7 实例上以 replica 协议抓流实测：

- `SCRIPT LOAD <脚本体>`（3 参，脚本体原样）与 `SCRIPT FLUSH`（2 参）原样进入复制流；
  `SCRIPT EXISTS` 不进流。
- 带写入的 `EVAL` 以效果传播（`MULTI / SET … / EXEC`），复制流里不出现 `EVAL` / `EVALSHA`
  （`lua-replicate-commands` 默认 `yes`；只有显式配成 `no` 的源端才原样复制脚本，那仍是
  `HARD_BLOCKED`，见 `redis5VerbatimScriptsRemainBlockedWithoutTargetEffects` 的专用夹具）。
- 结论：目标端不依赖脚本缓存。`SCRIPT LOAD` / `FLUSH` 对目标数据没有任何效果，原样转发反而
  有害——源端一次 `SCRIPT FLUSH` 会把目标端自己预加载的脚本清掉。

决策：

- `SCRIPT` 记入 `SKIPPED`（与 `SELECT` / `PING` / `REPLCONF` 同列）：规划器跳过，不受任务策略
  `additionalBlockedCommands` 影响（与同列命令一致，`skipped` 判定先于策略屏蔽）。
- `classify` 对 `SCRIPT` 本身与任何 `SCRIPT <子命令>` 的历史键名（`SCRIPT LOAD` /
  `SCRIPT FLUSH`）归 `IGNORED`（不可配置、不阻塞），判定由 `SyncCommandCapabilities.script(String)`
  暴露；`SCRIPT KILL` / `SCRIPT DEBUG` 不进复制流，即使将来进入，整名跳过同样正确（只影响脚本
  缓存与调试，不带数据）。
- `SourceTransactionPlanner` 在两轮循环里把 `SyncCommandCapabilities.skipped(命令名)` 的命令与
  `SELECT` 同样跳过：`MULTI; SET …; SCRIPT LOAD …; EXEC` 只把 `SET` 发往目标，只含 `SCRIPT`
  的事务整组跳过（此前 `PING` / `REPLCONF` 在事务内同样会 `BLOCKED_UNSUPPORTED_COMMAND`，一并收口）。
- `EVAL` / `EVALSHA` 的 `HARD_BLOCKED` 不动；预检查 `SOURCE_COMMAND_HISTORY` 的代码不动：
  `COMMAND` 若不带写标志则 `script|load` 不进评估集合，带标志的版本经 `classify` 得 `IGNORED`，
  两种情况都不再列为风险（静态回退清单与 `ALWAYS_EVALUATED_HISTORY_COMMANDS` 本就不含 `SCRIPT`）。
- 契约版本 0.3.3 → 0.3.4；不改 `policyVersion`（仍为 `v3`）；`CONTRACT.md` 不动（能力表接口的
  形状不变，只多一行 `IGNORED`）；部署顺序同第 7 节：先发布契约、升级平台，再升级 worker。

后果：

- 停在 `SCRIPT FLUSH` 偏移上的 `BLOCKED` 任务（如任务 82）升级后 RESUME：ADR-052 先探测续传，
  源端 backlog 仍覆盖该偏移则越过它继续，否则 `BLOCKED_REQUIRES_FULL_RESYNC` → 重新全量。
- 目标端的脚本缓存从此与源端无关（worker 从不向目标加载源端脚本，写入只以效果落地）；迁移
  后若应用要靠 `EVALSHA` 读目标端，须由应用自己 `SCRIPT LOAD`，这与升级前一致。

取舍：不选"原样转发 `SCRIPT LOAD`（比照 `FUNCTION LOAD`）"——要让缓存一致就得连 `SCRIPT FLUSH`
一起转发，而转发 FLUSH 会清掉目标端自己预加载的脚本，脚本体还得进 ADR-039 的脱敏体系，换来
的却是一个复制流里永远不会用到的缓存（没有 `EVALSHA` 会被转发）；也不选"记入 `HARD_BLOCKED`"，
那等于维持今天的阻塞。

落地与验证：

1. `redis-ops-sync-contract` 0.3.4：`SyncCommandCapabilities`（`SKIPPED`、`script`、`classify`）与单测。
2. `redis-ops-sync`：`SourceTransactionPlanner` 两处循环；单测（`CommandPlannerTest`、
   `SourceTransactionPlannerTest`、`SyncPrecheckCommandHistoryTest`）；一次性实例集成测试（单机与
   集群：CAUGHT_UP 后源端 `SCRIPT LOAD` + 带写入的 `EVAL` + `SCRIPT FLUSH`，任务保持 CAUGHT_UP、
   Lua 写入落地、目标端预加载的脚本仍在、源端的脚本不在目标端）。
3. `redis-ops-platform`：契约属性升至 0.3.4，无代码改动。

## 后果

- 升级后，新建与运行中的同步任务不再因为 `SETRANGE`、`ZPOPMIN` / `ZPOPMAX`、`LPUSHX` /
  `RPUSHX`、`XCLAIM`（含常规 `XREADGROUP` / `XAUTOCLAIM`）、`HPEXPIREAT` / `HPERSIST` /
  `HSETEX` / `XDELEX` / `XACKDEL`、`ZRANGESTORE`、`GEOSEARCHSTORE`、`GEORADIUS … STORE`、
  `PUBLISH`（单机）或 `FUNCTION LOAD`（7.0+ 目标）而 `BLOCKED`。
- **升级前已经进入 `BLOCKED` 的任务**仍停留在原偏移且处于阻塞态；按 ADR-040 阻塞任务不直接
  跳过，仍需重新全量。
- `SOURCE_COMMAND_HISTORY` 的告警数量大幅下降，不再把平台采样、预检查探针和只读业务命令列
  成阻塞风险。
- `FUNCTION LOAD` 改为带 `REPLACE` 转发后，若目标端预先存在同名但不同内容的库会被源端覆盖；
  这与迁移任务"目标以源为准"的语义一致。

## 替代方案与取舍

1. **逐条按需补，不做整体清点**：每次生产遇到一条再发版一次，平台与 worker 都要跟一次契约
   升级，成本高；本次已完成 5.0.7 – 8.4 全量写命令的源码核对，一次收口更划算。
2. **仅改 `SOURCE_COMMAND_HISTORY` 过滤，不补命令表**：能去掉预检查噪音，但 `XREADGROUP` 常规
   消费、`ZPOPMIN`、`SETRANGE` 依然会在运行期阻塞。
3. **不转发 `PUBLISH` 与 `FUNCTION LOAD`，继续保持阻塞**：更简单，但单机 Pub/Sub 与 7.x
   Redis Functions 迁移永远跑不过；把它们单独设为无键类、并严守 ADR-039 脱敏规则，复杂度可控。
4. **给本次补表升 `policyVersion`（v3 → v4）**：需要平台、前端和既有任务配置一起联动；本次
   新增的全是常规写命令与明确只读过滤，不改变多键或事务的安全模型，无需引入 v4。

## 落地与验证

按"先契约（0.3.3）、再平台、后 worker"分步提交：

1. `redis-ops-sync-contract` 0.3.3：`SyncCommandCapabilities` 与单测。
2. `redis-ops-platform`：升级契约至 0.3.3，补齐能力查询 HTTP 测试。
3. `redis-ops-sync`：`CommandKeySemantics`、`CommandPlan`（`ALL_MASTERS_SLOT`）、
   `CommandPlanner`、`DowngradeRefusals`、`ClusterTargetRouter`、`TargetCommandRejectedException`
   脱敏与 `SyncPrecheckExecutor.commandHistoryRisk` 过滤映射，以及单测与一次性实例真实 Redis
   集成测试（覆盖 `XREADGROUP` 常规消费、`ZPOPMIN`、`SETRANGE`、`ZRANGESTORE`、
   `GEORADIUS … STORE`、`PUBLISH`、`FUNCTION LOAD` 以及只读命令不再进入
   `SOURCE_COMMAND_HISTORY`）。
