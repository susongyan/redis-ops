# ADR-045：降级迁移增量阶段按目标端版本改写业务命令

- 状态：Accepted（2026-12-08 决策者批准 A 类实施：降级自动启用；候选 `XGROUP … ENTRIESREAD`
  暂不纳入、保持阻塞；B / C 类不实施，仅作后续参考）
- 日期：2026-12-08
- 决策者：susongyan
- 关联契约：ADR-040（目标侧两键模型、不确定批次重放幂等性）、ADR-041（全量按目标端版本
  重编码；增量不改写业务命令的既有边界，A 类规则在本文修订）、ADR-042（降级预检查与
  `DOWNGRADE_RISK` 表）、ADR-044（命令表缺口草案）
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

本文把增量改写按语义等价性和实现风险分为 A、B、C 三类，2026-12-08 决策者拍板实施 **A 类**
（四条纯语法与负载等价规则），保持 B / C 类与候选 `XGROUP … ENTRIESREAD` 阻塞不动。

## 决策

### 1. 位置与边界：`TargetDialectRewriter`

在 `CommandPlanner` / `SourceTransactionPlanner` 规划完成之后、发往 `TargetCommandSession` /
`ClusterTargetRouter` 之前增加一层 `TargetDialectRewriter`。两个 runner 在 `prepare()` 阶段通过
`RedisDataEndpointResolver.readServerVersion` 探测源端最高主节点版本与目标端最低主节点版本
（基于 `RdbTarget`）：

- **降级自动启用，不加额外开关**：仅当源端高于目标端且命中 A 类门槛（源端 ≥ 6.2 且目标端
  < 6.2，或源端 RDB 版本高于目标端 RDB 版本）时启用；同版本、升级方向或无需 A 类改写的版本对
  直接返回 `NOOP`，零开销、零改写。
- **原子性与重放幂等（沿用 ADR-040）**：一条源命令改写成多条目标命令时保持同一槽位、落在
  同一目标批次（单机同一 `MULTI` / `EXEC`、集群同一节点顺序管道）；重放同一条源命令时，
  `SET` + `PEXPIREAT` / `EXPIREAT` 以绝对时间戳幂等覆盖，`RESTORE` 原样携带选项，不会把目标
  端状态推偏。
- **失败关闭**：凡是不符合确定等价形态的参数组合一律原样保留由目标端拒绝；`RESTORE` 负载
  截断、CRC64 不匹配按 `BLOCKED_COMMAND_ARGUMENTS` 阻塞，不支持重编码的 RDB 类型（高版本
  stream、带字段过期的 hash 等）沿用 `UnsupportedTargetEncodingException` 按
  `BLOCKED_UNSUPPORTED_TARGET_ENCODING` 阻塞（仅记键名，不记值，符合 ADR-039）。

### 2. 分层分类

#### A 类：纯语法 / 负载等价改写（已批准，本期实施）

只看命令本身的参数即可改写，不依赖目标端当前状态，满足重放幂等，收益/风险比最高：

| 传播出的命令 | 触发条件 | 改写结果 | 备注 |
|---|---|---|---|
| `SET k v PXAT <ms>` / `SET k v EXAT <s>` | 源端 ≥ 6.2 且目标端 < 6.2 | `SET k v` + `PEXPIREAT k <ms>` / `EXPIREAT k <s>`（同批同槽） | 仅精确匹配 5 参数且时间戳为合法 64 位整数；`EXAT` 直接改用 `EXPIREAT` 避免毫秒乘法溢出；覆盖 7.0+ 源端的 `SETEX`、`PSETEX`、`SET … EX/PX/EXAT/PXAT` 与 6.2 源端的 `EXAT/PXAT`；其它参数组合原样透传 |
| `XADD k [options] <id> …` 含 `NOMKSTREAM` | 源端 ≥ 6.2 且目标端 < 6.2 | 仅去掉 `<id>` 之前的 `NOMKSTREAM` | 扫描 `MAXLEN [~\|=] <count>` 与 `NOMKSTREAM`，遇 `*` 或合法流 ID 即止，绝不改写字段名/值里的 `NOMKSTREAM`；若同时带 `MINID`、`LIMIT` 或未知选项则原样透传失败关闭 |
| `LMOVE src dst RIGHT LEFT` | 源端 ≥ 6.2 且目标端 < 6.2 | `RPOPLPUSH src dst` | 仅精确匹配 5 参数的 `RIGHT LEFT`（含 `BLMOVE … RIGHT LEFT` 传播形式）；其余三种方向归入 B 类原样透传 |
| `RESTORE k ttl <payload> [opts…]` | 源端 RDB 版本 > 目标端 RDB 版本 | 校验输入 CRC64，复用 ADR-041 `RdbLegacyEncoder.convert` 重编码不兼容类型并重写尾部 2 字节 RDB 版本与 8 字节 CRC64 | 若负载尾部版本 ≤ 目标端 RDB 版本且目标端能读该类型则零拷贝透传；末尾 `REPLACE`/`ABSTTL`/`IDLETIME`/`FREQ` 原样保留；高版本 stream、带字段过期的 hash、截断或损坏负载失败关闭 |

**不纳入本期（决策者 2026-12-08 确认保持阻塞）**：

- `XGROUP SETID k g id ENTRIESREAD n` / `XGROUP CREATE k g id [MKSTREAM] ENTRIESREAD n`
  （目标 < 7.0）：去掉 `ENTRIESREAD n` 会丢弃 `XINFO GROUPS` 里的 lag 统计；决策者决定**暂不
  纳入，保持阻塞**，继续在 `DOWNGRADE_RISK` 提示。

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

`DowngradeRefusals` 与 `SyncPrecheckExecutor.downgradeRisk` 同步收窄，保持"预检查说的风险
== 增量阶段真正会阻塞的命令"：

- 移除 `SETEX`、`PSETEX` 与 `SET … PXAT`（< 6.2）行；保留 `SET … KEEPTTL`（< 6.0）行。
- `LMOVE` / `BLMOVE` 与 `COPY` 拆分：`LMOVE` / `BLMOVE` 注明"仅 `RIGHT LEFT` 自动改写成
  `RPOPLPUSH`，其余三种方向仍原样传播"；`COPY` 单独保留。
- `XADD` / `XTRIM` 去掉 `NOMKSTREAM`，仅保留 `MINID / LIMIT`。
- `RESTORE` 注明"已按目标端 RDB 版本自动重编码兼容类型；高版本 stream、带字段过期的 hash
  等不支持重编码的类型仍会阻塞"。
- `XGROUP … ENTRIESREAD`、`EXPIRE … NX/XX/GT/LT`、`INCRBYFLOAT` 等保留不动。
- `PARAMETER_VERSIONS` 同步更新 `SET`、`LMOVE`、`XADD`、`RESTORE` 文案。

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
