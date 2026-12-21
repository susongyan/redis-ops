# ADR-045：降级迁移增量阶段按目标端版本改写业务命令（分层提案）

- 状态：Proposed（草案，未实施，待决策）
- 日期：2026-12-08
- 决策者：susongyan
- 关联契约：ADR-040（目标侧两键模型、不确定批次重放幂等性）、ADR-041（全量按目标端版本
  重编码；增量不改写业务命令的既有边界）、ADR-042（降级预检查与 `DOWNGRADE_RISK` 表）、
  ADR-044（命令表缺口草案）
- 涉及仓库：`redis-ops-sync`（仅 worker；平台与前端不改）

## 背景

ADR-041 与 ADR-042 完成后，高版本向低版本迁移（如 7.x → 5.x / 6.x）的全量链路和预检查门禁
已经闭环：string、list、hash、zset、set 全量按目标端 RDB 版本重编码，5.0 目标端可完整落盘
（61,791 键实测 0 差异）。

但增量阶段 worker 仍原样转发源端复制流里的业务命令。2026-12-07 / 12-08 在一次性实例
7.0.10 → 5.0.7 上实测：27 种常见写入有 20 种直接 `BLOCKED`，而且最致命的是 7.0 源端自己会把
应用发出的常规命令改写成旧目标端不认识的新语法再传播——例如 `SETEX`、`PSETEX`、
`SET … EX / PX` 全部被 7.0 改写成 `SET k v PXAT <毫秒>`，目标低于 6.2 就直接报
`ERR syntax error`；`INCRBYFLOAT` 被 6.0+ 改写成 `SET k <新值> KEEPTTL`，目标低于 6.0 也报
错；带 `NOACK` 的 `XREADGROUP` 会被 7.x 传播成 `XGROUP CREATECONSUMER` 与
`XGROUP SETID … ENTRIESREAD`。结果是：**当前降级迁移实际上只能在源端停写（只读窗口）后跑
全量追平并直接切换**，无法承载带过期写入的在线业务双写/灰度迁移。

本文不预设必须全部改写，而是把增量改写按语义等价性和实现风险分为 A、B、C 三类，供决策者
拍板：维持现状（停写窗口）、只做 A 类，还是继续做 B 类。

## 决策（提案）

### 1. 位置与边界：`TargetDialectRewriter`

在 `CommandPlanner` 规划完成之后、发往 `TargetCommandSession` 之前增加一层
`TargetDialectRewriter`，仅在**源端版本高于目标端版本**（基于已有的 `RdbTarget`）时启用；
同版本或升级方向零开销、零改写。

基本安全不变量（沿用 ADR-040）：

- **原子性与重放幂等**：一条源命令改写成多条目标命令时，必须作为同一目标事务 / 同一批次
  提交，并满足 ADR-040 的"不确定批次重放安全"——同一条源命令若因网络抖动被重放一次，不能把
  目标端状态推偏（例如不能二次自减、二次弹出）。
- **失败关闭**：凡是无法在目标端构造确定等价语义的命令或参数组合，一律原样拒绝或由
  rewriter 显式 `BLOCKED`，绝不静默丢弃业务写入或参数。
- **是否加配置开关**：默认跟随 `sync.engine.precheck-downgrade-migration` 或单独开关，待决策。

### 2. 分层分类

#### A 类：纯语法 / 负载等价改写（不读目标端，优先推荐）

只看命令本身的参数即可改写，不依赖目标端当前状态，天然满足重放幂等，收益/风险比最高：

| 传播出的命令 | 触发条件（目标低于） | 改写结果 | 备注 |
|---|---|---|---|
| `SET k v PXAT <ms>` | < 6.2 | `SET k v` + `PEXPIREAT k <ms>`（同批） | 解决 `SETEX`、`PSETEX`、`SET … EX/PX/EXAT/PXAT` 最大痛点；也覆盖 `SET k v EXAT <s>`（换算毫秒） |
| `XADD k NOMKSTREAM <id> …` | < 6.2 | 去掉 `NOMKSTREAM` | 源端传播该条说明源端流已存在；仅当目标端该键被外部删掉时才会多建一条 |
| `LMOVE src dst RIGHT LEFT` | < 6.2 | `RPOPLPUSH src dst` | 仅 `RIGHT LEFT` 方向；其它三种方向归入 B 类 |
| `RESTORE k ttl <payload> …` | 目标 RDB 版本低于源端 | 复用 ADR-041 `RdbLegacyEncoder.convert` 重编码负载后再转发 | stream 等不支持重编码的类型照旧失败关闭 |

**A 类候选（有可观测元数据损失，需显式拍板）**：

- `XGROUP SETID k g id ENTRIESREAD n` / `XGROUP CREATE k g id [MKSTREAM] ENTRIESREAD n`
  （目标 < 7.0）→ 去掉 `ENTRIESREAD n`。5.0 / 6.2 本来就没有 `entries-read` 字段，丢失的是
  `XINFO GROUPS` 里的 lag 统计，不影响消费位点 `last-delivered-id` 和 PEL。若不放行，任何带
  `NOACK` 的 `XREADGROUP` 读到新条目都会在 7.x → 5.x/6.x 上阻塞。

#### B 类：需读目标端当前状态，或由 worker 下发脚本执行（复杂度与风险高一档）

这类命令无法仅靠参数改写，要么需要先读目标端、要么要由 worker 在目标端执行 Lua 脚本，在
集群跨槽、网络不确定重放（ADR-040）和性能上都要付出明显代价：

- `LPOP k n` / `RPOP k n`（目标 < 6.2，含 7.0 源端 `LMPOP` / `BLMPOP` 传播出的形式）：展开为
  `n` 次 `LPOP` / `RPOP` 或脚本。需限制单次 `n` 上限防撑爆批次；最关键的是**非幂等**：若批次
  不确定重放，必须保证不重复弹出（靠 ADR-040 的 cursor 围栏或在单 `MULTI` 内与 cursor 同提交，
  但集群模式 `MULTI` 不能跨槽，且节点管道模式下需额外设计）。
- `ZADD … GT / LT`（目标 < 6.2）、`PEXPIREAT k ms NX / XX / GT / LT`（目标 < 7.0）：条件已在
  源端成立才被传播；若源目标一致，直接去掉条件重放似乎等价，但在"目标与源短暂不一致"或
  `PRESERVE` 模式下目标留有旧键时语义会偏，改用脚本先读后写则要验证重放安全。
- `SET k v KEEPTTL`（目标 < 6.0，含 6.0+ 源端 `INCRBYFLOAT` 传播出的形式）：需先读目标键当前
  `PTTL`，再 `SET` 加 `PEXPIRE`；目标键不存在、刚过期或不确定重放时 TTL 会有毫秒级漂移。
- `COPY src dst [REPLACE]`（目标 < 6.2）：目标端先 `DUMP src` + `PTTL src` 再 `RESTORE dst`，
  跨槽无法原子，且受 `proto-max-bulk-len` 限制。
- `LMOVE` 其余三个方向（`LEFT RIGHT`、`LEFT LEFT`、`RIGHT RIGHT`，目标 < 6.2）、`XADD … MINID`
  / `XTRIM … MINID`（目标 < 6.2）、`ZRANGESTORE`（目标 < 6.2，若 ADR-044 放行）：均需目标端读
  改写或 Lua 脚本，且集群同槽校验必须与 `CommandPlanner` 保持一致。

#### C 类：无目标端语义等价物，继续保持阻塞

- `XADD` / `XTRIM` 带 `LIMIT`（目标 < 6.2，需核对近似裁剪以外的使用情形）
- `GEOSEARCHSTORE`（目标 < 6.2）
- `FUNCTION LOAD`（目标 < 7.0；5.x / 6.x 无 Redis Functions 运行时）
- 高版本 stream RDB 负载（7.0+ → 5.x/6.x，7.2+ → 7.0/7.1）
- `XGROUP CREATECONSUMER`（目标 < 6.2；5.0 不存在空消费者概念；是否提供显式配置允许忽略空
  消费者创建需决策者定，默认不静默丢弃）

#### 无需改写（2026-12-08 在 7.0.10 → 5.0.7 实测目标端直接接受）

以下新语法或高版本命令经实测 5.0.7 原样接受，不必写改写规则：

- `XCLAIM … FORCE JUSTID LASTID <id>`（不带 `NOACK` 的 `XREADGROUP` 与 `XAUTOCLAIM` 传播形式；
  前提是 ADR-044 把 `XCLAIM` 补进 `SINGLE_KEY`）
- `ZPOPMIN k n` / `ZPOPMAX k n`（含 `ZMPOP` / `BZPOPMIN` 传播形式；前提同上）
- `GETEX`（传播成 `PEXPIREAT` / `PERSIST`）、`GETDEL`（传播成 `DEL`）
- `SPOP k n`（传播成 `SREM`）、`GEOADD`（传播成 `zadd`）、`HINCRBYFLOAT`（传播成 `HSET`）

### 3. 与预检查 `DOWNGRADE_RISK`（ADR-042）的联动

若批准实施 A 类（或 A + B 类），`DowngradeRefusals` 同步收窄：已被透明改写的行（例如做完 A
类后，`SETEX`、`PSETEX` 与 `SET … PXAT`）从 `DOWNGRADE_RISK` 移除或在说明里标明"已由 worker
自动改写"；仍未改写的行继续在预检查中告警，保持"预检查说的风险 == 增量阶段真正会阻塞的
命令"。

## 后果

- 若只做 **A 类**：
  - 改动局限在 `sync-protocol` 与两个 runner 的命令提交前一步，不碰 Lua 脚本、不增目标端读
    RTT；却能把降级增量里占比最高的带过期写入（`SETEX`、`PSETEX`、`SET … EX/PX`）和
    `RESTORE` 全部打通。
  - `INCRBYFLOAT`（→ 5.x）、`LPOP k n`、`ZADD GT/LT`、`EXPIRE NX` 等仍按 ADR-042 告警并在
    遇到时 `BLOCKED`。
- 若继续做 **B 类**：
  - 需引入 worker 侧脚本或"读后写"步骤，目标端账号权限要覆盖 `EVAL`（或拆成多轮往返），且
    每一条都要单独证明在 ADR-040 不确定批次重放和集群节点管道模式下的正确性，维护面显著
    扩大。

## 替代方案与取舍

1. **不做改写，维持 ADR-042 现状**：降级迁移只适用于源端停写后的冷窗口；零改写风险、零
   语义偏差，但不能支撑在线降级迁移。
2. **仅做 A 类（推荐首选）**：纯语法与 RDB 负载等价转换，复用 ADR-041 已有重编码器，不引入
   目标端读依赖和重放语义风险，即可覆盖大多数以字符串和过期时间为主的在线业务。
3. **A + B 类全做**：覆盖面最广，但 B 类每一条的集群原子性与重放幂等证明成本高；建议在 A
   类落地后，按真实业务日志里命中的 B 类命令再逐条评估。

## 落地与验证

草案，尚未实施。若转为 Accepted 并实施，验证前提除现有 5.0.7 与 7.0.10 一次性实例外，还需
补充 6.0 与 6.2 一次性实例以覆盖全部版本门槛（6.0 `KEEPTTL`、6.2 `PXAT` / `LMOVE` /
`NOMKSTREAM`、7.0 `ENTRIESREAD` / 条件 `PEXPIREAT`），且每条改写规则都必须配不确定批次重放
的幂等性测试。
