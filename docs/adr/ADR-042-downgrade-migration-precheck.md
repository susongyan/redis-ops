# ADR-042：迁移任务可从高版本迁到低版本，预检查改为列明风险

- 状态：Accepted（2026-12-08 决策者同意全部五点；第 1 – 4 节已实现，落地记录见文末；第 5 节
  见 ADR-044 草案）
- 日期：2026-12-08
- 决策者：susongyan
- 关联契约：ADR-041（全量按目标端版本编码；增量阶段与版本有关的表）、ADR-040（阻塞后不跳过，
  只能重新全量）、ADR-039（任务事件与日志可带键名，不带值）、`CONTRACT.md` 契约 10（不变）
- 实施位置：拆分仓 `redis-ops-sync`（预检查与 runner）；平台与前端不改

## 背景

worker 预检查的 `VERSION_COMPATIBILITY` 一项（`SyncPrecheckExecutor.compatibleVersions`）拦两种
情况：容灾任务（带 `relationId`）两端大版本或小版本不同；迁移任务源端高于目标端，回
`migration from newer Redis to older Redis is not certified: 7.0.10 -> 5.0.7`。平台
`SyncService.requestStart` 要求十分钟内通过（`PASSED`）的预检查报告，所以经平台的 7.x → 5.x
迁移任务启动不了。ADR-041 之后 worker 已经能做：全量按目标端版本重编码，string、list、hash、
zset、set 都能落到 5.0。卡住的只剩预检查这一道门。

但增量阶段有前提。worker 不改写业务命令，新版本源端会先把一些命令改写成旧版本不认识的形式再
传播，目标端拒绝后任务 `BLOCKED`，不能跳过，恢复时从同一条重放、再次阻塞，只能重新全量
（ADR-040、ADR-041 第 1 节）。2026-12-07 用打包后的 jar 在一次性集群 7.0.10 三主 → 5.0.7 三主
上直驱 runner：全量 61,791 个键 6.0 s 追平、逐键比对 0 差异；随后 27 种写入各试一次，20 种
`BLOCKED`，其中 `SETEX`、`SET … EX/PX`、`INCRBYFLOAT`、`EXPIRE … NX`、`LPOP k 2`、`COPY` 都是
业务里常见的写法，一写就阻塞。也就是全量过得去，增量只在业务写入避开这些形式时走得通。

所以放宽预检查不能只是去掉一条判断：报告必须把这件事写给操作的人，由他决定停写、换目标端，
还是不做。

## 决策

### 1. `VERSION_COMPATIBILITY`：迁移任务不再因版本高低失败

1. 由 worker 配置 `sync.engine.precheck-downgrade-migration`（环境变量
   `SYNC_ENGINE_PRECHECK_DOWNGRADE_MIGRATION`，默认 `false`）控制。关闭时与现在完全一样；开启后
   迁移任务（`relationId == null`）源端高于目标端时通过，消息写明是降级：
   `INFO server: source=[7.0.10] -> target=[5.0.7]（降级迁移：全量按目标端版本重编码，增量阶段的
   风险见 DOWNGRADE_RISK）`。
2. 容灾任务不变：两端大版本或小版本不同仍然失败。认证范围 5.0 – 8.4、命令策略的多 key 版本
   范围都不变。
3. 开启且降级到 7.0 以下时多查一项：源端每个 master 的 `FUNCTION LIST`（源端不低于 7.0 才有这个
   命令，没有就当没有库）。任一 master 有库，这一项失败：
   `source carries a Redis Function library (mylib), which target Redis 5.0 does not support:
   Functions need Redis 7.0`。理由是确定性的：7.x 的 RDB 把 Function 库写在键之前（7.0.10 `rdb.c`
   的 `rdbSaveFunctions` 在库的循环之前），全量一个键都拷不到就失败，而 `FLUSH` 重置模式下目标端
   在这之前已经被清空（`NativeSyncCoordinator` 先清库、再进 `FULL_SYNCING`、再起 runner）。拦在
   预检查，比清空之后失败好。`FUNCTION LIST` 读失败时同样失败并写明端点与原因
   （`source node <host:port> Function library cannot be read: <原因>`），不猜；源端账号因此需要
   `FUNCTION LIST`（只读）的权限。
4. 测试（`LiveVersionPrecheckTest`）：`clusterChecksAllDistinctMastersWithoutReadingAssetVersion`
   里断言 `newer Redis` 的那段改为"开关关闭时失败、开启时通过且带降级字样"；容灾任务的那一条
   不变；新增源端有 Function 库而目标端低于 7.0 时失败、目标端不低于 7.0 时不查、源端低于 7.0
   不查、`FUNCTION LIST` 读失败时失败。

### 2. 新增 `DOWNGRADE_RISK`：只在开关开启、源端高于目标端时出现

不影响通过与否（与 `SOURCE_COMMAND_HISTORY` 同一类），带一份 `risks`，沿用现有的形状
`{command, calls, category, reason}`；前端 `PrecheckCheckNote` 不用改，会按警告标签逐条列出。

内容是增量阶段的表：读源端各 master 的 `INFO commandstats`（与 `SOURCE_COMMAND_HISTORY` 共用
同一次读取，按命令累加），按下表取目标端拒绝的命令，`calls` 大于 0 的各记一条，按 `calls`
降序，最多 50 条。表只列 worker 认识、会原样发给目标端的命令；worker 不认识的（`SETRANGE`、
`ZPOPMIN`、`XREADGROUP` 等）已经在 `SOURCE_COMMAND_HISTORY` 里，与版本无关。

| 源端不低于 | `INFO commandstats` 里的命令 | 目标端低于 | 目标端拒绝的形式 |
|---|---|---|---|
| 7.0 | `SETEX`、`PSETEX` | 6.2 | `SET k v PXAT <毫秒>` |
| 6.2 | `SET` | 6.2 | `SET k v PXAT <毫秒>`（6.2 源端只有应用直接写 `EXAT` / `PXAT` 才这样，7.0 起 `EX` / `PX` 也改写成它） |
| 6.0 | `INCRBYFLOAT` | 6.0 | `SET k <新值> KEEPTTL` |
| 6.0 | `SET` | 6.0 | `SET k v KEEPTTL` 原样 |
| 6.2 | `ZADD` | 6.2 | `GT` / `LT` 原样 |
| 6.2 | `LPOP`、`RPOP` | 6.2 | `LPOP k n` |
| 7.0 | `LMPOP`、`BLMPOP` | 6.2 | 传播成 `LPOP k n`，参数个数错误 |
| 6.2 | `LMOVE`、`BLMOVE`、`COPY` | 6.2 | `LMOVE`（`BLMOVE` 传播成它）与 `COPY` 原样，unknown command |
| 6.2 | `XADD`、`XTRIM` | 6.2 | `MINID` / `LIMIT` 原样；`XADD` 还会带 `NOMKSTREAM` |
| 7.0 | `EXPIRE`、`PEXPIRE`、`EXPIREAT`、`PEXPIREAT` | 7.0 | `PEXPIREAT k <毫秒> NX / XX / GT / LT`（条件 7.0 起），参数个数错误 |
| 6.2 | `XGROUP`、`XREADGROUP` | 6.2 | `XGROUP CREATECONSUMER` 原样，unknown subcommand |
| 7.0 | `XGROUP`、`XREADGROUP`、`XCLAIM` | 7.0 | `CREATE` / `SETID … ENTRIESREAD` 原样（见下） |
| 7.0 | `XSETID` | 7.0 | `ENTRIESADDED` / `MAXDELETEDID` 原样，参数个数错误 |
| — | `RESTORE` | 目标端 RDB 版本低于源端 | 负载尾部版本或类型 |

- 一行只在"源端不低于左列、目标端低于右列"时适用：源端取各 master 里最高的版本、目标端取最低
  的查表，宁多勿漏。各行的起点读自源码（2026-12-08 核对 5.0.7、6.0.20、6.2.24、7.0.10、7.2.17、
  8.2.12 的 `t_string.c`、`t_list.c`、`t_stream.c`、`expire.c`、`cluster.c`）：把 `SETEX`、
  `SET … EX/PX` 改写成 `SET … PXAT` 再传播是 7.0 起，6.2 只有应用直接写 `EXAT` / `PXAT` 时才传播
  `PXAT`，`EX` / `PX` 传播的是 `SET k v PX <毫秒>`，6.0 及更早原样传播 `SETEX`，旧目标端都认；
  `INCRBYFLOAT` 从 6.0 起传播成 `SET k <新值> KEEPTTL`（5.0 传播成不带过期的 `SET k <新值>`）；
  `LMPOP`、`BLMPOP` 传播成 `LPOP k n`，拒绝它的是低于 6.2 的目标端，6.2 及以上认；`MINID`、
  `NOMKSTREAM` 在 6.2.24 的 `t_stream.c` 里已有，5.0.7 没有。
- **`EXPIRE … NX / XX / GT / LT`（7.0 起）在表里（2026-12-08 更正）**：7.0.10、7.2.17、7.4.12、
  8.2.12 的 `expire.c` 在条件判断通过之后只把命令名换成 `PEXPIREAT`、把时间参数换成绝对毫秒，条件
  参数原样留在后面，传播出去的是 `PEXPIREAT key <毫秒> NX`；5.0.7、6.0.20、6.2.24 的 `PEXPIREAT`
  参数个数固定是 3，回 `ERR wrong number of arguments for 'pexpireat' command`。条件不成立时
  （键不存在、`NX` 而键已有过期时间等）命令不传播；时间已过的传播成 `DEL` / `UNLINK`；两种都
  不涉及版本。实施第 2 步时误读了源码（以为条件也一起去掉了），把初稿里的这一行和第 4 节的
  `PEXPIREAT` 一组删掉了；当天用 7.0.10 的一次性实例实测（`EXPIRE px 100 NX` 成功后流里是
  `PEXPIREAT px <毫秒> NX`，5.0.7 回上面那个错误）后加回（见文末落地记录）。
- **`XGROUP`、`XSETID` 三行在表里（2026-12-08 补）**：初稿漏了 stream 的消费组，为命令表草案
  （ADR-044）核对每条命令的传播形式时，在 7.0.10 → 5.0.7 的一次性实例上实测补上的。`XGROUP
  CREATECONSUMER` 6.2 起（`DELCONSUMER` 5.0 就有，照常认）；`CREATE` / `SETID` 的 `ENTRIESREAD`
  与 `XSETID` 的 `ENTRIESADDED` / `MAXDELETEDID` 7.0 起。后两种不只是应用自己写了才出现，7.x
  源端自己也会传播：带 `NOACK` 的 `XREADGROUP` 遇到新消费者时传播 `XGROUP CREATECONSUMER`
  （6.2 起就这样），读到新条目时传播 `XGROUP SETID <键> <组> <条目号> ENTRIESREAD <已读条数>`，
  新消费者时两条包在一个 `MULTI` / `EXEC` 里；`XCLAIM … LASTID <更大的号>` 一条也没认领到时传播
  同样的 `XGROUP SETID`（7.0.10 `t_stream.c` 的 `streamPropagateConsumerCreation`、
  `streamPropagateGroupID` 与 `xclaimCommand`）。6.2.24 的 `streamPropagateGroupID` 不带
  `ENTRIESREAD`，5.0.7 认。不带 `NOACK` 的 `XREADGROUP`（每投递一条传播一条 `XCLAIM`，多条时包在
  `MULTI` / `EXEC` 里）、不带 `LASTID` 的 `XCLAIM`、`XAUTOCLAIM` 传播的是
  `XCLAIM … FORCE JUSTID LASTID <已投递到的号>`，`XACK` 原样，5.0.7 都认，实测过。所以
  `XREADGROUP`、`XCLAIM` 也记在这两行的命令列里：历史统计分不出带不带 `NOACK` / `LASTID`，与
  `SET` 分不出 `EX` 一样。5.0.7、6.0 的 `XSETID` 参数个数固定是 3；`XGROUP` 的 `CREATE` 只认 5 个
  参数（带 `MKSTREAM` 是 6 个）、`SETID` 只认 5 个，多出来的是 unknown subcommand；键在目标端不
  存在时先回 `The XGROUP subcommand requires the key to exist`，也是 `ERR`。另外，7.0 起
  `INFO commandstats` 把容器命令按子命令拆开报告（7.0.10 `server.c:5187`
  `genRedisInfoStringCommandStats`，`cmdstat_xgroup|create` 等，读入后是 `XGROUP CREATE`、
  `XGROUP SETID`、`XGROUP CREATECONSUMER`，父命令 `xgroup` 的 `calls` 为 0），6.2 才报光秃的
  `XGROUP`（6.2.24 `server.c:5337`）；表实现里同时列子命令键与 `XGROUP`，7.0 起
  `XGROUP DELCONSUMER` / `DESTROY` / `HELP` 不再误报。
- 同一命令命中多行时（目标端低于 6.0 时 `SET` 同时命中 `PXAT` 与 `KEEPTTL`）只记一条，`reason`
  把几种形式都写上。
- worker 读 `INFO commandstats` 时按命令名合并计数（`TargetCommandSession.commandStats`），分不出
  带不带某个参数，所以 `SET`、`ZADD`、`LPOP`、`XADD` 只要出现在历史里就列出。
  `category` 为 `DOWNGRADE_TARGET_REFUSES`，`reason` 写明传播的形式与参数自哪个版本起。
- 有风险项时这一项是 `WARNING`，消息：`源端历史统计里的 N 种写入，目标端 5.0.7 不认识 7.0.10
  传播出来的形式（见下）；同步期间再来一条，任务就 BLOCKED，不能跳过，只能停写后重新全量。降级
  迁移建议在源端停写（只读窗口）之后做，全量追平后直接切换`。没有风险项时是 `PASSED`，消息
  `源端历史统计里没有目标端 5.0.7 不认识的写入（按命令名看，分不出参数）；增量阶段出现
  SET … EX/PX 这类写入仍会阻塞`。两条消息结尾都带 `SOURCE_COMMAND_HISTORY` 的那句"历史调用不
  代表同步期间一定发生"（历史统计是自源端启动或上次 `CONFIG RESETSTAT` 以来的累计）。读不到
  `INFO commandstats` 时是 `WARNING`"无法读取"，与 `SOURCE_COMMAND_HISTORY` 的降级一致。

### 3. 采到的 stream 键按"全量会失败"报告

`SOURCE_KEY_SAMPLE` 已有的采样（`SCAN` 加 `TYPE`、`MEMORY USAGE`）在降级且目标端读不了源端写出的
stream 时，把 `stream` 类型的键记进 `findings`（`kind` 仍是 `UNSUPPORTED_TYPE`，前端显示
"不支持类型 · stream"），消息写明这种键不是跳过而是全量失败（ADR-041 第 1 节：worker 不重编码
stream）：`；其中 N 个 stream 不是跳过而是全量失败：源端 7.0.10 写出的 stream 目标端 5.0.7
读不了，worker 不重编码（ADR-041），全量失败时的记录带键名`。

条件按 RDB 类型定，与全量时的判断（`RdbTarget.loads`）同源：源端 5.0 – 6.2 把 stream 存成类型
15，7.0 – 7.1 存成 19，7.2 起存成 21（各版本 `src/rdb.c` 的 `rdbSaveObject`，2026-12-08 核对）；
目标端按自己的 RDB 版本认类型（低于 7.0 到 15，7.0 – 7.1 到 19，7.2 起到 21）。所以 7.0 – 7.1 →
6.2 及以下、7.2 及以上 → 7.1 及以下成立；7.4 → 7.2 两边都是 21，6.2 → 5.0 两边都是 15，都不
成立。初稿写的是"降级到 7.0 以下"，漏了 7.2 → 7.0、多了 7.4 → 7.2，实施时按实际改了（见文末落地
记录）。

预算内没有采到 stream 时这一项仍是 `PASSED`，但消息照写一句：`；源端 7.0.10 写出的 stream 目标端
5.0.7 读不了，worker 不重编码（ADR-041）：这种键全量必失败，预算内没有采到，没采到不代表没有`。
采样只在拆分开启且预算大于 0 时进行，只能发现预算内的键；全量失败时的记录带键名（ADR-041），仍是
兜底。带字段 TTL 的 hash（7.4 起）与模块类型从 `TYPE` 上看不出来，同样靠全量时的记录。

### 4. 被拒与不认识的命令：记录再补一句

- 业务命令被目标拒绝（`BLOCKED_TARGET_COMMAND_REJECTED`）：错误类是 `ERR` 时，事件、`last_error`
  与日志在现有内容后带一句该命令参数的版本，如 `command=SET` 之后是 `参数版本：KEEPTTL 6.0 起；
  PXAT / EXAT 6.2 起（7.0 起的源端把 SETEX、SET … EX/PX 改写成 PXAT 再传播）`，读到的人不必去查
  应用写的是 `SETEX` 还是 `SET … EX`。只有 `SET`、`ZADD`、`LPOP` / `RPOP`、`LMOVE` / `COPY`、
  `XADD` / `XTRIM`、`PEXPIREAT`、`XGROUP`、`XSETID`、`RESTORE` 九组有这句，是一张静态小表（第 2
  节那张表，按目标端看到的名字，即源端传播出来的名字，不是应用写的名字）；其它错误类（`OOM`、
  `LOADING` 等）不带，免得误导。`PEXPIREAT` 一组是 2026-12-08 更正时补回的（第 2 节）：
  `EXPIRE … NX` 传播成带条件的 `PEXPIREAT`，低于 7.0 的目标端不认；`XGROUP`、`XSETID` 两组是
  同日补的（第 2 节）。
- worker 不认识的命令（`BLOCKED_UNSUPPORTED_COMMAND`）：事件与日志带参数个数（`SETRANGE at
  offset 49391419 (3 arguments)`），不带参数内容——没有 key 表就分不清哪个是键、哪个是值。个数
  不含命令名；两个 runner 里凡是单条命令被 planner 拒绝的都带（不认识的、被策略屏蔽的、跨槽
  的、落在保留命名空间里的等），事务整体拒绝的那条不带（它没有单条命令）。

### 5. 不在本文范围：补命令表

ADR-041 第 1 节末列的缺口与降级无关，同版本同步一样阻塞，补法各不相同：单键的 `SETRANGE`、
`ZPOPMIN` / `ZPOPMAX`、`XCLAIM` 进 `SINGLE_KEY`；两个键的 `ZRANGESTORE`、`GEORADIUS … STORE` /
`STOREDIST`、`GEOSEARCHSTORE` 进 `CONDITIONAL_MULTI_KEY`（集群须同槽）；`PUBLISH`（单机源端）与
`FUNCTION LOAD` 没有键，要新增一类"无键、原样转发"并保证内容不进记录。这是命令策略的改动：
命令表在契约 jar 的 `SyncCommandCapabilities` 里，`CONTRACT.md` 的契约 10 是增量批大小，与它
无关；平台先升、worker 后升（契约 1）。另起 ADR。

2026-12-08 更正本节两处。初稿写 `ZPOPMIN` / `ZPOPMAX`"带个数，6.2 起"：带个数的形式 5.0 就有，
7.0.10 源端原样传播 `ZPOPMIN z 2`，5.0.7 认，实测过。初稿写"命令策略的改动（契约 10）"：契约 10
与命令策略无关，如上。

## 后果

- 开关开启后，经平台可以建 7.x → 5.x / 6.x 的迁移任务并通过预检查；报告是 `PASSED` 加若干项
  风险提示，平台与前端不改。任务能不能走完增量取决于业务写入；阻塞后不能跳过、不能恢复，只能
  停写后重新全量，`FLUSH` 模式下重新全量会再清一次目标端。
- 源端带 Function 库、目标端低于 7.0 的迁移任务在预检查就失败，消息里写出库名，不再先清空
  目标端再失败。
- 开关关闭时一切不变。开关开启后，容灾任务、同版本与升级方向的迁移也不变；降级到 7.0 以下
  时每个源端 master 多一次 `FUNCTION LIST`。
- `DOWNGRADE_RISK` 的 `SET` 一行几乎每个应用都会命中（带 `EX` / `PX` 的 `SET` 与普通 `SET`
  分不开），对 7.x → 5.x / 6.0 / 6.1 的迁移这一项基本总是 `WARNING`。这是实情：这些目标端上
  任何一条带过期的写入都会让任务阻塞。
- 报告里多出一行只在降级时出现的检查项；降级时被拒的事件与日志多一句参数版本。
- `application.yml` 多一项开关；`docs/` 里的预检查说明随之更新。

## 替代方案与取舍

1. **保持拦截（现状）**：最稳，但经平台永远做不了 7.0 → 5.0，只能绕过平台直驱 runner，反而没有
   预检查的风险提示。
2. **放宽并在 worker 里改写新语法的业务命令**（`SET … PXAT` 拆成 `SET` 加 `PEXPIREAT`，
   `EXPIRE … NX`、`COPY`、`LMOVE`、`RESTORE` 各写各的）：增量阶段能走通的写入多得多，但每一条
   都是语义决定，涉及命令策略，需要单独的 ADR 与测试。可以作为后续，不在本文。
3. **放宽但启动时二次确认**（前端加"我已了解降级风险"的勾选，平台 `requestStart` 带确认
   标记）：更稳妥，要改前端与平台。报告里的 `WARNING` 已经把风险逐条列出，先用现有的。
4. **风险项也做成失败**（有 `SETEX` 历史就不许启动）：历史统计不等于同步期间的写入，会把
   停写之后本来走得通的任务也拦住。只拦确定性的 Function 库。
5. **不加开关，直接放宽**：少一项配置，但每个环境的预检查同时放宽，生产上没人预期 7.x → 5.x
   能通过预检查。默认关闭，需要的地方显式打开。

## 落地与验证

拆分仓 `redis-ops-sync` 的 `feature/develop`（2026-12-08）：决策者同意全部五点之后按下面的顺序
实施，每步一个提交。

- `887223f`：本文。
- `889f408`：第 1 节。开关、`VERSION_COMPATIBILITY` 放宽迁移任务、`FUNCTION LIST`；
  `LiveVersionPrecheckTest` 11 个（改一段、加四条）。新加的"源端低于 7.0 不查"一条在提交前抓到
  一个错：头一版只看目标端低于 7.0 就去读 `FUNCTION LIST`，6.x → 5.x 的降级迁移会因为源端没有
  这个命令而一律失败；改成同时要求源端不低于 7.0。
- `c2c2e40`：第 2 节。`DowngradeRefusals`（那张表）与 `DOWNGRADE_RISK`；`DowngradeRefusalsTest`
  7 个、`SyncPrecheckDowngradeRiskTest` 6 个。对照 6.2.24 的 `t_stream.c` 把初稿里 `XADD` /
  `XTRIM` 一行的起点从 7.0 改成 6.2，补上 `BLMPOP`、`BLMOVE`，`SET … PXAT` 一行写明 6.2 的情形。
  同一步里把 `EXPIRE` 一行读错了、删掉了（见 `7c837ff`）。
- `cb8230c`：第 3 节。`RdbTarget.streamRdbType()`，`streamUnsupported` 与全量时的判断同源
  （`RdbTarget.loads`）；`SyncPrecheckSamplingRedisTest` 在一次性实例 7.0.10 → 5.0.7 上 2 个
  通过。条件按实际改了：初稿写"降级到 7.0 以下"，实际是源端写出的 stream 类型目标端读不了（第 3
  节里的三个类型号）。
- `b9a6074`：第 4 节。`parameterVersions` 与 `argumentCountLabel`；既有降级 IT 的断言更新，新加
  一条 `SETRANGE` 被拒、记录带参数个数的真实 Redis 用例。这时参数版本只有六组。
- `7c837ff`、`ad87be3`：第 2、4 节的更正。`c2c2e40` 里把 `EXPIRE … NX` 的传播形式读错了，以为
  条件一起去掉、成了不带条件的 `PEXPIREAT`，所以把这一行和 `PEXPIREAT` 一组删掉。用 7.0.10 的
  一次性实例实测，并对照 5.0.7、6.0.20、6.2.24、7.0.10、7.2.17、7.4.12、8.2.12 的 `expire.c`：
  条件原样保留，低于 7.0 的目标端按参数个数拒绝。先更正本文，再补回代码：
  `DowngradeRefusalsTest` 8 个、`SyncPrecheckDowngradeRiskTest` 7 个、
  `TargetCommandRejectedExceptionTest` 7 个；新加一条真实 Redis 用例（7.0.10 单机 → 5.0.7 单机：
  源端 `EXPIRE dg:nx 600 NX` 之后任务 `BLOCKED`，事件行与失败原因带参数版本，目标端的键还在、
  没有过期时间）。
- `680ad4f`：第 2、4、5 节修订。表补 `XGROUP`、`XSETID` 三行，第 4 节参数版本扩到九组，更正
  第 5 节两处说法（`ZPOPMIN` / `ZPOPMAX` 带个数 5.0 就有；命令表在契约 jar 里，与契约 10
  无关）。
- `bf8e61b`：补上述三行与 `XGROUP`、`XSETID` 两组参数版本。`DowngradeRefusalsTest` 9 个、
  `SyncPrecheckDowngradeRiskTest` 8 个、`TargetCommandRejectedExceptionTest` 7 个；新增三条真实
  Redis 用例（一次性实例 7.0.10:6390 → 5.0.7:6391）：
  1. v3 策略（支持重放源端事务）下，源端 `XREADGROUP … NOACK`（新消费者）传播的事务两条
     `XGROUP` 到目标端均被 `EXEC` 拒绝，任务 `BLOCKED`（`BLOCKED_TARGET_COMMAND_REJECTED`），
     事件行 `rejected=2` 并带 `XGROUP` 参数版本，消费者名不进记录，消费者只在源端存在；
  2. v1 策略（不支持事务）下，同一条读被规划器拦在 `MULTI` 上
     （`BLOCKED_UNSUPPORTED_COMMAND`，`command MULTI at offset … (0 arguments) cannot be
     applied`），两条 `XGROUP` 还没到目标端；
  3. 源端 `XSETID … ENTRIESADDED 1`，目标端拒绝并带 `XSETID` 参数版本。
  顺带验证：`FLUSHALL` 不清 Redis Function 库，6390 上前一次探针遗留的库在全量阶段被
  `TargetEncodingResolver` 直接挡在键之前，`FUNCTION FLUSH` 才清。
- `b34937a`：经平台实跑任务 72 发现 7.0 起 `INFO commandstats` 把 `XGROUP` 按子命令拆开报告
  （`cmdstat_xgroup|create` → `XGROUP CREATE`，父命令 `xgroup` 计数为 0），`bf8e61b` 里只按
  `XGROUP` 匹配在真实 7.0+ 源端上会漏掉应用直接写的 `XGROUP`。`DowngradeRefusals.ROWS` 补按
  `XGROUP CREATECONSUMER`、`XGROUP CREATE`、`XGROUP SETID` 匹配，保留光秃的 `XGROUP` 给 6.2，
  7.0+ 的 `XGROUP DELCONSUMER` / `DESTROY` / `HELP` 不再误报；单测同步补齐。
- 本提交：本节。第 5 节的命令表另起 [ADR-044](ADR-044-command-table-gaps.md)，增量阶段改写
  新语法的业务命令另起 [ADR-045](ADR-045-downgrade-incremental-rewriting.md)，都是草案。

不开 IT 环境的单测（`b34937a`）：`sync-protocol` 160 个、`sync-service` 404 个（其中 113 个 IT
按前置条件跳过），没有失败与错误；前一次带全部一次性实例 IT 的 `verify` 跑在 `01aaf2a`，见
[ADR-043](ADR-043-source-offset-watermark.md) 的落地记录，之后新增的三条 stream 真实 Redis
用例单独在 6390 → 6391 跑过（3/3 通过）。

经平台的验证（本机 platform、worker 与 dev 库；一次性集群 7.0.10 三主 → 5.0.7 三主，worker 以
`SYNC_ENGINE_PRECHECK_DOWNGRADE_MIGRATION=true` 启动）：

- 任务 69：预检查 `PASSED`。`VERSION_COMPATIBILITY` 带降级字样；`DOWNGRADE_RISK` 是
  `WARNING`，11 条：`SET` 39311、`ZADD` 2001、`RESTORE` 208，`COPY`、`INCRBYFLOAT`、`LMOVE`、
  `LPOP`、`PSETEX`、`RPOP`、`SETEX`、`XADD` 各 1；`SOURCE_KEY_SAMPLE` 报出采到的 stream 键。
  启动后约 7 秒追平，42,209 个 `e2e:*` 键逐键 `DUMP` 加 `PTTL` 比对 0 差异。源端写一条 `SETEX`
  之后任务 `BLOCKED`，事件 `TARGET_COMMAND_REJECTED key=… command=SET error=ERR index=0
  rejected=1 node=… 参数版本：KEEPTTL 6.0 起；PXAT / EXAT 6.2 起（…）`。阻塞之后经平台"重新
  全量"（`FLUSH`）：三条 `TARGET_FLUSH … result=SUCCESS` 事件，7 秒重新追平，取消时
  `TARGET_RESERVED_KEYS_PURGED count=6`。
- 任务 70（`5404ea1`）：同样的报告；追平约 7 秒，42,205 个键 0 差异。暂停与恢复见 ADR-043。
- 任务 71（`ad87be3`、`01aaf2a`）：预检查 `PASSED`，`DOWNGRADE_RISK` 12 条，多了 `EXPIRE` 113
  （源端历史里有调用），理由是更正后的那一句。追平约 8 秒，42,211 个键 0 差异。源端
  `EXPIRE e2e:s:1 600 NX` 之后任务 `BLOCKED`，`blockedReason=BLOCKED_TARGET_COMMAND_REJECTED`，
  事件 `TARGET_COMMAND_REJECTED key=e2e:s:1 command=PEXPIREAT error=ERR index=0 rejected=1
  node=127.0.0.1:7512 参数版本：条件参数 NX / XX / GT / LT 7.0 起（…）`；目标端的键还在、没有
  过期时间，源端 600 秒。
- 任务 72（`bf8e61b`，仅预检查后取消）：源端清统计后执行 `XADD`、`XGROUP CREATE`、
  `XREADGROUP … NOACK`、`XSETID`，预检查 `PASSED`，`DOWNGRADE_RISK` 报了 `XADD`、`XREADGROUP`、
  `XSETID` 但漏了 `XGROUP CREATE`，由此抓出 7.0 子命令键问题（`b34937a`）。
- 任务 73（`b34937a`，仅预检查后取消）：源端清统计后执行 `XADD`、`XGROUP CREATE`、
  `XGROUP CREATECONSUMER`、`XGROUP DELCONSUMER`、`XREADGROUP … NOACK`、`XSETID`，预检查
  `PASSED`，`DOWNGRADE_RISK` 5 条精确报出 `XGROUP CREATE`（仅 `ENTRIESREAD`）、
  `XGROUP CREATECONSUMER`（仅 `CREATECONSUMER`）、`XREADGROUP`、`XSETID`、`XADD`，
  `XGROUP DELCONSUMER` 未误报。

计划里的"完成"（`FINISH`）这一步本轮没有重跑：降级不改完成路径，ADR-040 的落地记录里验证过。
源端有 Function 库时预检查失败这一条只有单测，一次性集群上没有加载过库。

验证中发现、与本文无关的五件事，都没有改，等决策：

- **`SOURCE_COMMAND_HISTORY` 把只读命令和自身探针也报成阻塞**（既有缺陷）。它对 `INFO
  commandstats` 里的每一条命令做分类，不区分读写，也不按传播出的命令名映射；任务 69 – 73 里
  `TYPE`（209,936 次）、`PTTL`、`DUMP` 以及 worker 自己预检查发出的 `INFO`、`CLUSTER SLOTS`、
  `FUNCTION LIST`、`SLOWLOG LEN`、`HELLO` 都被报成 `UNKNOWN_BLOCKED`（"未知命令采用失败关闭
  策略"）。收口方案写入 [ADR-044](ADR-044-command-table-gaps.md) 草案。

- **`FLUSH` 重置对没有 `redis_node` 行的资产是空操作**（既有缺陷）。`TargetResetter.flush` 对
  CLUSTER 按 `topology.discover(cluster)` 取节点，读的是平台的资产表 `redis_node`；通过 API
  注册的集群在提交一次发现之前没有行，于是什么都没清，也不写 `TARGET_FLUSH` 事件，
  `NativeSyncCoordinator.resetTarget` 仍报 "target reset completed"。任务 66、67、68、69 都没有
  `TARGET_FLUSH` 事件，前一轮留下的键活过了 `FLUSH` 启动。预检查用的是活体拓扑，不受影响。任务
  69 之后给两个集群补了一次发现，才有上面那三条事件。修法要动 worker 的重置（改用活体拓扑，
  主节点列表为空时失败关闭），涉及"先清库再失败"的边界，按约定先补 ADR。
- **本机时钟比 dev 库快约 36 秒**，默认 30 秒的租约到了 worker 这里已经过期，任务 68 一起步就
  `FAILED`（`lease duration must exceed the safety margin`）。worker 以
  `SYNC_ENGINE_LEASE_SECONDS=120` 启动绕过去；按数据库时钟算剩余租约更稳。
- **主树里的构建结果不可信**：VS Code 的 Java 语言服务（JDT.LS）在 `sync-service/target/` 下写
  它自己编译的类（带 "Unresolved compilation problem"），maven 报 "Nothing to compile" 照用。
  本轮的构建与测试都在 rsync 出来的副本树里做，jar 从那里拷回主树。
- **失败原因前面带着 runner 当时的阶段**（`CAUGHT_UP: the target kept refusing …`）：阻塞发生在
  `CAUGHT_UP` 阶段，前缀是集群通道当时的阶段名，读起来像自相矛盾。既有的拼法，没有改。
