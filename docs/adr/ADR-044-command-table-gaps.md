# ADR-044：补齐命令表缺口，并收口预检查的历史命令风险

- 状态：Proposed（草案，未实施，待决策）
- 日期：2026-12-08
- 决策者：susongyan
- 关联契约：ADR-040（阻塞后不跳过，只能重新全量）、ADR-041（第 1 节末的命令表缺口）、
  ADR-042（第 2、5 节；`DOWNGRADE_RISK` 与本文联动）、ADR-039（事件与日志不带值）、
  `CONTRACT.md` 契约 1（平台先升、worker 后升）
- 涉及仓库：`redis-ops-sync-contract`（0.3.2 → 0.3.3）、`redis-ops-platform`、
  `redis-ops-sync`（前端不改）

## 背景

ADR-041 第 1 节末与 ADR-042 第 5 节列出了一批命令表缺口：这些命令不在契约 jar 的
`SyncCommandCapabilities` 里，worker 规划器按未知命令失败关闭，直接报
`BLOCKED_UNSUPPORTED_COMMAND`。问题与降级无关，同版本同步一样阻塞。

2026-12-08 对 Redis 5.0.7（87 条写标志命令）与 7.0.10（99 条写标志命令）的命令表逐条清点，
并在一次性实例（7.0.10 → 5.0.7）上抓流实测每条缺口命令的复制传播形式，结果分成两类问题：

1. **命令表本身的缺口**：
   - 5.0.7 上带写标志但不在 `SyncCommandCapabilities` 里的有 20 条：`BLPOP`、`BRPOP`、
     `BZPOPMAX`、`BZPOPMIN`、`GEOADD`、`GEORADIUS`、`GEORADIUSBYMEMBER`、`LPUSHX`、
     `MIGRATE`、`MOVE`、`PFDEBUG`、`RESTORE-ASKING`、`RPUSHX`、`SETRANGE`、`SPOP`、
     `SWAPDB`、`XCLAIM`、`XREADGROUP`、`ZPOPMAX`、`ZPOPMIN`。
   - 7.0.10 新增且不在表里的有 10 条：`BLMOVE`、`BLMPOP`、`BZMPOP`、`GEOSEARCHSTORE`、
     `GETDEL`、`GETEX`、`LMPOP`、`XAUTOCLAIM`、`ZMPOP`、`ZRANGESTORE`；另有不在上述写标志
     表里的 `PUBLISH`（单机源端会进复制流）与 `FUNCTION LOAD`（7.0 起原样传播）。
   - 这些命令里不少并不以原名进入复制流：例如 `BLPOP` 传播成 `LPOP`、`GEOADD` 传播成
     `zadd`、`SPOP` 传播成 `SREM`、`GETDEL` 传播成 `DEL`、`GETEX` 传播成 `PEXPIREAT` /
     `PERSIST`、`BZPOPMIN` 传播成 `ZPOPMIN`、`ZMPOP` 传播成 `ZPOPMIN k n`、`LMPOP` /
     `BLMPOP` 传播成 `LPOP k n`、`BLMOVE` 传播成 `LMOVE`、`FCALL` 传播脚本内部写入。
   - **最隐蔽的一条是 `XCLAIM`**：不带 `NOACK` 的 `XREADGROUP`、以及 `XAUTOCLAIM`、
     `XCLAIM` 本身在复制流里都传播成 `XCLAIM key group consumer … FORCE JUSTID LASTID <id>`
     （多条时包在 `MULTI` / `EXEC` 里）。当前 `XCLAIM` 不在 `SINGLE_KEY` 里，所以任何使用
     stream 消费组常规读取的同步任务——哪怕两端都是 7.0 或都是 5.0——都会在第一条消费读时
     `BLOCKED_UNSUPPORTED_COMMAND`。
2. **既有预检查 `SOURCE_COMMAND_HISTORY` 误报严重**：
   - `SyncPrecheckExecutor.commandHistoryRisk` 对 `INFO commandstats` 里的每一条命令都按
     `SyncCommandCapabilities.classify` 分类，不区分只读与写入，也不做"应用名 → 传播名"
     映射。在 ADR-042 经平台验证的任务 69 – 73 里，`TYPE`（209,936 次）、`PTTL`、`DUMP`
     以及 worker 自己预检查发出的 `INFO`、`CLUSTER SLOTS`、`FUNCTION LIST`、`SLOWLOG LEN`、
     `HELLO` 全部被报成 `UNKNOWN_BLOCKED`（"未知命令采用失败关闭策略"），真正会阻塞同步的
     命令反而淹没在噪音里。
   - 同时，一些不会原样传播的写命令（如 `GEOADD` → `ZADD`、`SPOP` → `SREM`、`GETDEL` →
     `DEL`）按应用名被报成未知命令，而 `FCALL` 实际只传播其内部写入。

## 决策（提案）

### 1. 补进 `SINGLE_KEY`（6 条）

以下 6 条均为单键写入，键位置固定（index 1），集群路由与 `CommandKeySemantics` 无需新概念：

- `SETRANGE`（5.0 起）
- `ZPOPMIN`、`ZPOPMAX`（5.0 起；带个数的 `ZPOPMIN z 2` 5.0.7 已有且实测通过，不是降级风险）
- `LPUSHX`、`RPUSHX`（5.0 起）
- `XCLAIM`（5.0 起；7.0.10 传播的 `XCLAIM … FORCE JUSTID LASTID <id>` 经 5.0.7 实测通过；
  补进之后，不带 `NOACK` 的 `XREADGROUP` 与 `XAUTOCLAIM` 同步链路即打通）

### 2. 补进 `CONDITIONAL_MULTI_KEY`（4 条，集群须同槽）

这 4 条在单机与集群同槽（策略 v2 / v3，且目标为集群时同槽检查通过）下可安全转发，跨槽则按
既有规则 `BLOCKED_CROSS_SLOT`：

- `ZRANGESTORE`（6.2 起；键位置：`dst` index 1、`src` index 2）
- `GEOSEARCHSTORE`（6.2 起；键位置：`dst` index 1、`src` index 2）
- `GEORADIUS`、`GEORADIUSBYMEMBER`（仅带 `STORE` 或 `STOREDIST` 时写，不带时为只读不进复制
  流；键位置：`src` index 1、`dst` 在 `STORE` / `STOREDIST` 关键字之后）

`CommandKeySemantics` 补充这 4 条的键提取与读写角色，确保 key 过滤器、保留命名空间检查、
同槽校验都按真实键位置工作。

### 3. 新增"无键、原样转发"类（2 条）

这类命令不带业务键，不属于 `SINGLE_KEY` 或 `CONDITIONAL_MULTI_KEY`，在
`SyncCommandCapabilities` 与 `CommandPlanner` 里单独归为一类，不经 key 过滤（或只由任务策略
开关控制）：

- **`PUBLISH`**：只有单机源端会将其写入复制流（7.0.10 集群源端实测不复制 `PUBLISH`）。目标
  为单机时原样转发；目标为集群时跳过并计观测指标（不阻塞）。不记录 channel 名以外的内容。
- **`FUNCTION LOAD`**：7.0 起原样传播（`FUNCTION LOAD [REPLACE] <payload>`）。目标不低于
  7.0 时转发为 `FUNCTION LOAD REPLACE <payload>`（带 `REPLACE` 以满足 ADR-040 不确定批次重放
  的幂等性，避免重放报库已存在）；目标低于 7.0 时在 planner 层直接 `BLOCKED`，明确给出版本
  原因而非交由目标端返回 `ERR unknown command`。`FUNCTION DELETE`、`FUNCTION FLUSH` 保持明确
  阻塞（涉及未跟踪的库状态与破坏性删除）。
- **脱敏约束（延续 ADR-039）**：`FUNCTION LOAD` 与 `PUBLISH` 的任何事件、日志与
  `last_error` 只允许记录命令名、参数个数（`FUNCTION LOAD` 可记库名），绝不记录脚本源码、
  发布消息体或任意参数值。

### 4. 明确拒绝，不补进放行表

以下 4 条保持阻塞，并写入已知阻塞类别（不再算作"未知命令"）：

- `MOVE`、`SWAPDB`：跨库写入，破坏任务单 DB 映射边界。
- `PFDEBUG`：内部调试命令。
- `RESTORE-ASKING`：集群槽迁移内部命令，不应出现在业务同步回放中。

`MIGRATE` 是否进入复制流、以及单键 / `KEYS` 形式的键提取规则尚未核对，在核对前继续保持
阻塞。

### 5. 收口预检查 `SOURCE_COMMAND_HISTORY`

`SyncPrecheckExecutor.commandHistoryRisk` 做两处收口：

1. **只评估写命令**：预检查读取源端 `COMMAND`（或在受限时退回静态写命令清单），过滤掉只读
   命令与管理/探针命令。`TYPE`、`PTTL`、`DUMP`、`INFO`、`CLUSTER SLOTS`、`CLUSTER NODES`、
   `FUNCTION LIST`、`SLOWLOG LEN`、`HELLO`、`CONFIG RESETSTAT`、`SCAN` 等不再进入
   `SOURCE_COMMAND_HISTORY` 的 `risks`。注意 7.0 起容器命令在 `INFO commandstats` 里按子命令
   报告（`FUNCTION LOAD` 与 `FUNCTION LIST` 各自独立），过滤应按完整键名区分，不能只看首词
   `FUNCTION`。
2. **按传播出的命令名分类**：在分类前对"应用写出的命令名 → 源端实际传播出的命令名"做静态
   映射（7.0.10 实测核对过）：

| `INFO commandstats` 里的命令 | 实际传播出的命令 | 分类说明 |
|---|---|---|
| `BLPOP` / `BRPOP` | `LPOP` / `RPOP` | 按 `LPOP` / `RPOP` 评估（单键放行） |
| `BZPOPMIN` / `BZPOPMAX` | `ZPOPMIN` / `ZPOPMAX` | 补表后按单键放行 |
| `ZMPOP` / `BZMPOP` | `ZPOPMIN` / `ZPOPMAX` | 补表后按单键放行（含带个数形式） |
| `LMPOP` / `BLMPOP` | `LPOP` / `RPOP` | 按单键放行（降级风险见 `DOWNGRADE_RISK`） |
| `BLMOVE` | `LMOVE` | 按 `LMOVE` 评估（降级风险见 `DOWNGRADE_RISK`） |
| `GEOADD` | `ZADD` | 按 `ZADD` 评估 |
| `GETSET` | `SET` | 按 `SET` 评估 |
| `GETDEL` | `DEL` | 按 `DEL` 评估 |
| `GETEX` | `PEXPIREAT` / `PERSIST` | 按单键放行 |
| `HINCRBYFLOAT` | `HSET` | 按 `HSET` 评估 |
| `SPOP` | `SREM` | 按 `SREM` 评估 |
| `SETEX` / `PSETEX` / `INCRBYFLOAT` | `SET` | 降级风险仍由 `DOWNGRADE_RISK` 报告 |
| `XREADGROUP` / `XAUTOCLAIM` | `XCLAIM`（`NOACK` 另走 `XGROUP`） | 补表后不因未知命令误报；降级仍走 `DOWNGRADE_RISK` |
| `FCALL` / `FCALL_RO` | 函数内部写入（无 `FCALL` 本身） | 提示"仅传播函数内写入效果，按内部命令校验" |
| `FUNCTION LOAD` | `FUNCTION LOAD` | 7.0+ 放行，低于 7.0 目标阻塞 |

### 6. 与 `DOWNGRADE_RISK`（ADR-042）的联动

一旦第 2、3 节的新命令进入 `SyncCommandCapabilities`，同步链路开始转发它们，再把以下三项
补入 `DowngradeRefusals`（当前它们本来就因未知命令阻塞，不重复记入降级表）：

- `ZRANGESTORE`（源端 ≥ 6.2、目标端 < 6.2）
- `GEOSEARCHSTORE`（源端 ≥ 6.2、目标端 < 6.2）
- `FUNCTION LOAD`（源端 ≥ 7.0、目标端 < 7.0）

### 7. 契约版本与部署顺序

- 命令表位于 `redis-ops-sync-contract` 的 `SyncCommandCapabilities`，升级契约版本
  `0.3.2 → 0.3.3`；不改变任务的 `policyVersion`（仍为 `v3`），也不改 `CONTRACT.md` 契约 10
  （契约 10 为增量批大小，与命令表无关）。
- 按 `CONTRACT.md` 契约 1，部署顺序为：先升级并重启平台（读新契约、展示新命令分类），再升级
  worker；前端无需改动。

## 后果

- 升级后，新建与运行中的同步任务不再因为 `SETRANGE`、`ZPOPMIN`/`ZPOPMAX`、`LPUSHX`/
  `RPUSHX`、`XCLAIM`（含常规 `XREADGROUP` / `XAUTOCLAIM`）、`ZRANGESTORE`、`GEOSEARCHSTORE`、
  `GEORADIUS … STORE`、`PUBLISH`（单机）或 `FUNCTION LOAD`（7.0+ 目标）而 `BLOCKED`。
- **升级前已经进入 `BLOCKED` 的任务**仍停留在原偏移且处于阻塞态；按 ADR-040 阻塞任务不直接
  跳过，仍需重新全量（是否在升级后允许对仅因新放行命令阻塞的任务做人工确认恢复，另行评估，
  本文默认不放开）。
- `SOURCE_COMMAND_HISTORY` 的告警数量大幅下降，不再把平台采样、预检查探针和只读业务命令列
  成阻塞风险。
- `FUNCTION LOAD` 改为带 `REPLACE` 转发后，若目标端预先存在同名但不同内容的库会被源端覆盖；
  这与迁移任务"目标以源为准"的语义一致。

## 替代方案与取舍

1. **逐条按需补，不做整体清点**：每次生产遇到一条再发版一次，平台与 worker 都要跟一次契约
   升级，成本高；本次已经完成 5.0.7 与 7.0.10 全量写命令的清点，一次收口更划算。
2. **仅改 `SOURCE_COMMAND_HISTORY` 过滤，不补命令表**：能去掉预检查噪音，但 `XREADGROUP` 常规
   消费、`ZPOPMIN`、`SETRANGE` 依然会在运行期阻塞。
3. **不转发 `PUBLISH` 与 `FUNCTION LOAD`，继续保持阻塞**：更简单，但单机 Pub/Sub 与 7.x
   Redis Functions 迁移永远跑不过；把它们单独设为无键类、并严守 ADR-039 脱敏规则，复杂度可控。
4. **给本次补表升 `policyVersion`（v3 → v4）**：需要平台、前端和既有任务配置一起联动；本次
   新增的全是常规写命令与明确只读过滤，不改变多键或事务的安全模型，无需引入 v4。

## 待核对事项（转为 Accepted 前必须完成）

1. **7.4 / 8.x 新增写命令清点**：目前只清点了 5.0.7 与 7.0.10；需要核对 7.2、7.4、8.0、8.2、
   8.4 新增的写标志命令（如 hash 字段过期 `HEXPIRE` / `HPEXPIRE` / `HPERSIST`、8.x 新增
   `SET` / `HSETEX` 选项等）及其复制传播形式。
2. **5.0 / 6.0 / 6.2 源端的 `XCLAIM` 传播形式**：确认旧版源端发出的 `XCLAIM` 参数位置与
   7.0.10 一致，且能被更高版本目标端接受。
3. **`MIGRATE` 的传播形式**：核对 `MIGRATE` 在单键与 `KEYS` 模式下是否进入复制流，决定明确
   拒绝还是归入条件多键。
4. **`XSETID` 在 6.0 / 6.2 的实际行为**：确认除 7.0 选项外没有其它跨版本参数差异。

## 落地与验证

草案，尚未实施。转为 Accepted 后，在契约仓、平台仓与 worker 仓按"先契约、再平台、后 worker"
分步提交，并补齐单测与一次性实例真实 Redis 用例（涵盖 `XREADGROUP` 常规消费、`ZPOPMIN`、
`SETRANGE`、`ZRANGESTORE`、`PUBLISH`、`FUNCTION LOAD` 以及只读命令不再出现在
`SOURCE_COMMAND_HISTORY`）。
