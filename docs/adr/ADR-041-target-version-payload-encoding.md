# ADR-041：全量负载按目标端版本编码，失败原因完整记录

- 状态：Accepted（已实施，落地记录见文末）
- 日期：2026-12-07
- 决策者：susongyan
- 关联契约：ADR-040（全量应用路径；本文扩展其第 6 节对失败的记录规则）、ADR-039（任务事件与
  运维日志可携带 Redis Key 名）、ADR-004（失败关闭）、`CONTRACT.md` 契约 10（不变）
- 实施位置：拆分仓 `redis-ops-sync` 先行落地；回归 monorepo 时本文搬到根 `docs/adr/`

## 背景

worker 的全量同步把源端 RDB 里的每个值原样交给目标端的 `RESTORE`：`RdbStreamParser` 记下
值的线上字节（`[类型][内容]`），`toDumpPayload` 在尾部写上**源端**的 RDB 版本号并算 CRC64。
目标端（5.0.7 `cluster.c` 的 `verifyDumpPayload`）先看尾部版本，高于自己的 `RDB_VERSION` 就
拒绝，回 `ERR DUMP payload version or checksum are wrong`；版本过了再由 `rdbLoadObject` 按类型
读内容，不认识的编码回 `ERR Bad data format`。

各版本的 RDB 版本号与值类型（读自各发布版本的 `src/rdb.h`）：

| Redis 版本 | RDB 版本 | 相对上一行新增的值类型 |
|---|---|---|
| 5.0 – 6.2 | 9 | 0–15：五种基本类型、module、zipmap、ziplist 系列、intset、quicklist、stream |
| 7.0 – 7.1 | 10 | 16 hash-listpack、17 zset-listpack、18 quicklist2、19 stream-listpacks2 |
| 7.2 – 7.3 | 11 | 20 set-listpack、21 stream-listpacks3 |
| 7.4 – 8.4 | 12 | 22–25（带字段 TTL 的 hash） |

8.x 后续版本的 RDB 版本号更高（8.12 是 17），但 8.4 之后不在认证范围内，与本文无关。

所以源端不低于 7.0 时，负载尾部是 10 以上，低于 7.0 的目标端对每个值都拒绝；7.0 起的小集合
又以 listpack（16 / 17 / 18 / 20）保存，即使把尾部改写成 9，目标端也不认识。2026-12-07 在
一次性实例上实测 7.0.10 → 5.0.7（ADR-040 落地记录）：runner IT 执行的 9 个用例全部 `FAILED`。

失败的原因同时被埋掉了。`FullRestorePool.restoreBatch` 对 `IOException` 和
`RespProtocolException` 一律重试 3 次，再包成
`IOException("target master remained unavailable during full restore")`：目标端的回复只留在
cause 里，没有任何日志打出。`TargetCommandSession.assertTransaction` 抛出的
`RedisErrorException` 不带键名和批内位置；单机 runner 的 `fail()` 不写日志，任务事件只有一句
`sync runner failed`，`last_error` 只有最外层异常的消息；拆分大值路径
（`SplitKeyRestoreWriter`）的失败只给键的指纹。从任务、事件、日志三处都看不出是哪个键、什么
类型、目标端说了什么。

**更正一处此前的说法**。ADR-040 落地记录里写的"预检查不比对版本"不对：worker 预检查的
`VERSION_COMPATIBILITY` 一项（`SyncPrecheckExecutor.compatibleVersions`）本来就拦——迁移任务
的源端高于目标端时回 `migration from newer Redis to older Redis is not certified`，容灾任务
两端大版本或小版本不同也回失败；平台 `SyncService.requestStart` 还要求十分钟内通过了预检查，
否则不许启动。经平台下发的任务因此到不了 runner，上面的 9 个失败是 IT 直接驱动 runner 跑
出来的。ADR-040 该段已按此更正。是否放宽预检查是另一个决定，本文不改。

## 决策

### 1. 全量负载按目标端编码

`RdbStreamParser` 在读完 RDB 头之后决定"编码目标"（`RdbTarget`）：

1. 源端 RDB 版本不高于 9 时不探测目标端，行为与原来逐字节相同。5.x / 6.x 源端没有变化。
2. 源端 RDB 版本不低于 10 时，读目标端每个 master 的 `INFO server` 里的 `redis_version`：
   单机和哨兵形态读主节点，集群读全部 master 并取最低版本。读不到，或版本不在认证范围
   5.0 – 8.4 内，全量失败并写明端点与原因；不猜。
3. 负载尾部的版本取源端与目标端 RDB 版本中较低的一个，CRC 重算。
4. 目标端认识的类型原样透传，只换尾部；不认识的按下表重编码。

| 源端类型 | 目标端 RDB 版本 | 转成 | 做法 |
|---|---|---|---|
| 16 hash-listpack | 9 | 4 hash | 展开成"字段、值"字符串对 |
| 17 zset-listpack | 9 | 5 zset_2 | 展开成"成员、二进制小端 double" |
| 18 quicklist2 | 9 | 1 list | 逐节点展开成元素 |
| 20 set-listpack | 9 | 2 set | 展开成成员 |
| 0 – 15 | 任意 | 原样 | 只换尾部版本与 CRC |
| 19 / 21 stream、24 / 25 带字段 TTL 的 hash、22 / 23 pre-GA 类型 | 低于自身 | 不转，失败 | 见下 |

其中 zset 的分数在 listpack 里是文本，按 `Double.parseDouble` 解析（`inf`、`-inf` 都认）；
quicklist2 的 listpack 节点解包，plain 节点本身就是单个元素，LZF 压缩的节点先解压，元素顺序
不变。

quicklist2（18）的线上布局是 `[节点数]`，每个节点 `[容器][字符串]`。容器是 Redis 自己的常量
（7.0.10 `src/quicklist.h`）：`QUICKLIST_NODE_CONTAINER_PLAIN = 1`，节点内容就是一个元素；
`QUICKLIST_NODE_CONTAINER_PACKED = 2`，节点内容是一个 listpack，RDB 里以 LZF 保存。7.0 以前的
quicklist（14）没有容器字节，每个节点都是 ziplist。

**顺带修掉一个既有的缺陷。** 拆分大值路径自 `a191dc7` 起把这两个容器常量写反了：1 当作
listpack 节点，2 当作单元素节点；单测的测试数据也是按反的写法构造的，所以一直是绿的。真实的
7.x 源端只会写 2，于是每个 listpack 节点被当成一个元素，拆分重建出来的 list 里每个元素是一个
listpack 的原始字节——不报错，也不回退 `RESTORE`，目标端的数据是坏的。影响范围：拆分开启
（阈值大于 0），源端不低于 7.0，list 的线上大小超过拆分阈值。7.0 以前的源端和阈值以内的
list 不受影响。2026-12-07 一次性实例 7.0.10 上的 IT 暴露了它，随本记录一并改正：单测改按真实
布局，并用真实 `DUMP` 的字节做回归。此前在 7.x 源端上做过的拆分同步，其 list 需要重新核对。

全部转成逐元素的普通编码，不替目标端写 ziplist 或 listpack：目标端加载时按自己的配置重建
紧凑编码（5.0.7 `rdbLoadObject`：list 逐个 `quicklistPushTail`；set 按
`set-max-intset-entries` 选 intset 或 hashtable；zset 落成 skiplist 后按阈值转 ziplist；hash
从 ziplist 起步，条数或长度超阈值再转 hashtable）。这样不必为每个目标版本实现并维护它自己的
紧凑编码，也不必对齐目标的阈值配置。

重编码器必须保证输出合法，因为目标端对畸形负载不是回错误，而是进程崩溃或带着损坏的结构继续
运行：5.0.7 的 hash 路径遇到重复字段调 `rdbExitReportCorruptRDB`（进程 `exit(1)`）；zset
路径不检查 `dictAdd` 的返回值，重复成员会留下 skiplist 与 dict 元素数不一致的对象。所以解码
出重复的 hash 字段、zset 成员或 set 成员，一律按源端数据损坏失败，不输出；list 允许重复。

无法重编码的值不跳过，任务直接 `FAILED`，与既有的"模块类型不支持"同一处理；事件、
`last_error` 与日志写明键名、RDB 类型、目标端版本：

- **stream（19 / 21，RDB 10 起才有）：不转码，未实现。** 重写 stream 需要实现 5.x / 6.x 的
  `STREAM_LISTPACKS` 序列化（消费组、PEL、删除标记都要换格式），写错就是目标端进程崩溃，
  而受益的场景只有"降到 7.0 以下且带 stream 的迁移"。需要时另起 ADR。
- 带字段 TTL 的 hash（24 / 25）：目标端没有对应的概念。pre-GA 的 22 / 23 解析器本来就拒绝。
- Redis Function 库（`FUNCTION2`，RDB 10 起）：目标端 RDB 版本低于 10 就是低于 7.0，没有
  `FUNCTION` 命令。解析到即失败并写明原因，不再带着负载去试。

拆分模式（`SplitOptions`）的规则不变：超过阈值的大值本来就按命令逐个元素重建，与版本无关；
阈值以内的值走 `RESTORE`，按上表重编码；"解码器与线上字节不一致、回退 `RESTORE`"的值同样
要过重编码器，解不开就带键名失败，不再交给目标端碰运气。`skipUnsupportedTypes` 仍只管模块
类型。

目标端版本只在全量开始时读一次，留在 runner 的这次全量里。

**增量阶段与版本有关（2026-12-07 修正；此前这里写的是"增量阶段走命令，与版本无关"，不对）。**
增量阶段 worker 不改写业务命令（只按槽拆 `MSET` / `DEL`、去掉 `COPY` 的 db 参数），源端传播什么就
往目标端发什么；而新版本源端会先把一些命令改写成旧版本目标端不认识的形式再传播。2026-12-07 在
一次性实例上把 7.0.10 的真实复制流逐条回放到 5.0.7，再用一次性集群逐项复核。5.0.7 拒绝的：

| 源端上的写入 | 7.0.10 传播的形式 | 5.0.7 目标端的回复 |
|---|---|---|
| `SET … EX/PX`、`SETEX`、`PSETEX` | `SET k v PXAT <毫秒>`（`PXAT` 6.2 起） | `ERR syntax error` |
| `INCRBYFLOAT`（有没有 TTL 都一样） | `SET k <新值> KEEPTTL` | `ERR syntax error` |
| `SET k v KEEPTTL`（6.0 起） | 原样 | `ERR syntax error` |
| `EXPIRE k n NX/XX/GT/LT`（7.0 起） | `PEXPIREAT k <毫秒> NX` 等 | 参数个数错误 |
| `ZADD k GT/LT …`（6.2 起） | 原样 | `ERR syntax error` |
| `LPOP/RPOP k n`（6.2 起）、`LMPOP`（7.0 起） | `LPOP k n`、`LPOP a 1` | 参数个数错误 |
| `LMOVE`、`COPY`（6.2 起） | 原样 | unknown command |
| `RESTORE k 0 <DUMP>` | 原样 | `ERR DUMP payload version or checksum are wrong` |
| `XADD k NOMKSTREAM * f v`（7.0 起） | 原样（5.0 把它当成 ID） | `ERR Invalid stream ID …` |

5.0.7 接受的：`SET … GET`、`GETSET` 传成 `SET k v`；`GETDEL`（6.2 起）传成 `DEL k`；
`GETEX k EX n`、`GETEX k PERSIST`（6.2 起）传成 `PEXPIREAT k <毫秒>`、`PERSIST k`；`EXPIRE`、
`PEXPIRE`、`EXPIREAT` 传成 `PEXPIREAT k <毫秒>`；`HINCRBYFLOAT` 传成 `HSET h f <新值>`；`SPOP s`、
`SPOP s n`（n 6.2 起）传成若干 `SREM`（带个数时包在 `MULTI` / `EXEC` 里）；`GEOADD` 传成小写的
`zadd`；`RPOPLPUSH` 原样。什么也不传播的写入（目标端不变）：键已存在时的 `SET … NX`、`SETNX`、
`HSETNX`、`ZADD … NX`，位没有变化的 `SETBIT`，不带选项的 `GETEX`，删一个不存在的 ID 的 `XDEL`。
集群模式的源端不传播 `PUBLISH`（单机源端传播 `[PUBLISH, 频道, 消息]`）。

`MULTI` / `EXEC` 与 `EVAL` 传播的是效果：`MULTI`、每条语句各自的传播形式、`EXEC`。其中一条被拒时，
5.0.7 在 `EXEC` 的回复里对那一项回错误，其余各项照常生效：`MULTI { SETEX k 600 v; SET k2 v2 } EXEC`
与一段只有 `SETEX` 加 `SET` 的脚本，目标端都落下 `k2` 而没有 `k`。

各选项自哪个版本起，读自 6.0.20 / 6.2.24 / 7.0.10 的 RELEASENOTES。worker 认识的命令（`SET`、
`ZADD`、`LPOP`、`RESTORE`、`XADD`、`LMOVE`、`COPY`）原样发出后被目标端拒绝，按
ADR-040 第 6 节转 `BLOCKED_TARGET_COMMAND_REJECTED`，事件带键名、命令名、错误类与节点。worker
不认识的命令更早一步按命令策略 `BLOCKED_UNSUPPORTED_COMMAND`，事件只有命令名与偏移
（`Cluster channel blocked: … (CAUGHT_UP): SETRANGE at offset 49391419: unsupported replication
command: SETRANGE`），没有键名。（2026-12-08，[ADR-042](ADR-042-downgrade-migration-precheck.md)
第 4 节：后一种记录在偏移之后带参数个数，`SETRANGE at offset 49391419 (3 arguments)`；前一种
的错误类是 `ERR` 时在末尾带一句参数自哪个版本起，`PEXPIREAT` 也在其中——上表这一行是对的：
7.0 的 `EXPIRE … NX` 传播成**带条件**的 `PEXPIREAT k <毫秒> NX`。同日实施 ADR-042 时曾误读源码，
把 `PEXPIREAT` 从那张表里去掉，当天用 7.0.10 的一次性实例实测后更正，见 ADR-042 第 2 节。）
两者都阻塞并保留键，不丢数据，也不跳过：阻塞后 cursor 不前进，恢复时从同一条重放、再次阻塞，
只能重新全量。
所以 7.x 源端到更低版本的目标端，只在业务写入本身不涉及这些命令与参数时走得通；目标端不低于
6.2 时认 `PXAT`、`KEEPTTL`、`ZADD GT/LT`、`LPOP k n`、`LMOVE`、`COPY`，只有 7.0 起的命令与参数会
阻塞。在 worker 里改写业务命令（如把 `SET … PXAT` 拆成
`SET` 加 `PEXPIREAT`；`EXPIRE … NX`、`COPY` 各有自己的改写）是另一个决定，涉及命令策略与语义，
本文不做。worker 自己的心跳原本是一条 `SET hb … PX`，已按 ADR-040 第 6 节改成 `SET` 加
`PEXPIRE`——它每秒一次、每个任务都有，不改的话 7.x 源端到 6.2 以下的目标端在全量之后的第一批
增量上必然阻塞，与业务写入无关。（2026-12-08 起心跳整个去掉，见
[ADR-043](ADR-043-source-offset-watermark.md)。）

**与源端版本无关的命令表缺口。** 另一些写入与降级无关：worker 的命令表
（`SyncCommandCapabilities`）里没有它传播的动词，同版本同步一样阻塞。2026-12-07 逐个实测，都是
`BLOCKED_UNSUPPORTED_COMMAND`：`SETRANGE`；`ZPOPMIN` / `ZPOPMAX`（5.0 起）；`ZMPOP`（7.0 起，传播
`ZPOPMIN k n`）；`ZRANGESTORE`（6.2 起）；`GEORADIUS … STORE`、`GEOSEARCHSTORE`（6.2 起）；`XCLAIM`
——`XREADGROUP … >` 读到新消息时就会传播它，5.0.7 源端也一样；`FUNCTION LOAD`（7.0 起，原样传播）；
单机源端的 `PUBLISH`。是否补命令表另行决定。

### 2. 失败原因完整记录

原则：同步任务的每次失败或阻塞，任务事件、`last_error`、worker 日志三处都写明阶段与原因
链；worker 自己发起的全量命令被目标拒绝时，记下目标端的回复原文。`FAILED` 与 `BLOCKED` 的
判定、清键行为都不变，只改记录。

| 失败点 | 记录的内容 |
|---|---|
| 目标拒绝 `RESTORE` | 键名、RDB 类型、负载字节数与尾部版本、批内序号与批大小、错误类、目标端回复 |
| 无法重编码的值 | 键名、RDB 类型及名称、目标端版本与 RDB 版本 |
| 重编码时解码失败 | 键名、RDB 类型、解码错误 |
| 目标端版本读不到或不在认证范围 | 端点、读到的版本或异常 |
| Redis Function 库 | 目标端版本 |
| 目标端连不上、超时 | 每次尝试的端点与异常，共尝试了几次 |
| 拆分大值失败 | 键名加原因链（原来只有指纹） |
| runner 失败或阻塞 | `ERROR` 日志带堆栈：任务、通道、阶段、已收与已应用偏移、原因链 |
| 增量批次里业务命令被目标拒绝 | 键名、命令名、错误类、批内序号、节点（ADR-040 第 6 节） |
| 增量批次目标会话丢失 | 每次丢失与重建打 `WARN`；预算用尽打 `ERROR` 并阻塞，原因链带最后一次丢失 |
| fence 发布、会话重开失败 | 阻塞异常保留原因，事件与 `last_error` 是原因链（原来只有一句结论） |
| 控制动作失败 | `ERROR` 日志带堆栈；事件与 `last_error` 都带状态与原因链 |
| 接管（recover）失败 | 状态不变，等下次扫描（ADR-040）；日志与事件照记，带状态与原因链 |
| 清库（flush）失败 | `last_error` 列出每个失败端点、db 与原因；`TARGET_FLUSH` 事件的错误为原因链 |

- 原因链的格式是最外层消息在前，cause 依次跟在 `<-` 后面，每段压成单行，整段截到 1000 字符
  （`last_error` 与事件 `message` 列的长度）；目标端回复原文截到 200 字符并压成单行。任务
  事件形如 `sync runner failed (FULL_SYNCING): <原因链>`，`last_error` 形如
  `FULL_SYNCING: <原因链>`。
- 原因链里本代码库的异常只写消息（它们本就是为记录写的）；其它异常（JDK、Netty 等）类名在
  前，如 `IOException: Connection reset <- SocketException: Broken pipe`，因为 JVM 的消息随
  语言环境本地化（`ConnectException: 拒绝连接`），单看消息认不出是什么失败了。被截断的记录
  以 `...` 结尾，读的人知道后面还有。
- 状态机不允许迁到 `FAILED` / `BLOCKED` 时（任务在此期间被暂停、取消、完成，或已经失败），
  状态保持不动，失败仍以事件追加（`from` 与 `to` 都是当前状态），worker 日志说明状态未变。
  状态归控制面，原因归任务历史，两者分开记。
- 键名按 ADR-039 的约定放在行尾（`key=<键名>`），要截断只截到键名，不截原因。值永远不进
  记录。
- 回复原文只记目标端对 worker 自己发起的 `RESTORE` 的拒绝：它是目标端对负载的判词，不含
  业务数据。业务命令的毒丸事件仍按 ADR-040 第 6 节，记键名、命令名与错误类，不记原文，不记参数。
- `FullRestorePool` 对每个失败的尝试打一条 `WARN`（任务、lane、批内首个键、第几次尝试、
  原因）。永久类拒绝（`TargetErrorClass.PERMANENT`，如负载版本或格式错误）不再重试 3 次，
  第一次就失败；瞬时类拒绝与 IO 异常照旧 3 次，最终的消息列出每一次尝试的端点与原因。
- 控制动作指 start、resume、restart-full、finish，事件是 `sync runner failed (<状态>): <原因链>` 或
  `final offset drain failed (<状态>): <原因链>`；接管失败的事件是 `sync recovery failed (<状态>):
  <原因链>`。`async_job.last_error` 同样写原因链：它是作业的错误记录，不是异步 payload，不含
  键值。

## 后果

- 经平台下发的任务本来就被预检查拦住，这次改动不改变平台日常可见的行为；受益的是不经平台
  直接驱动 runner 的场景（IT、初始化 harness，以及以后若放宽预检查）。
- 7.x 源端到 5.x / 6.x 目标端：全量的 string 与 set 原样落地；list、hash、zset 以普通编码落地，
  目标端按自己的配置重建紧凑编码，`OBJECT ENCODING` 可能与源端不同，语义相同。带 stream 的键和
  Function 库仍然失败，但原因明确。增量阶段是否走得通取决于业务写入（第 1 节末的表）：只写
  5.x 就有的命令与参数时正常；用到 `SET … EX/PX`、`SETEX`、`INCRBYFLOAT` 等时任务 `BLOCKED`，事件
  与日志写明命令名，目标端拒绝的还带键名与错误类。7.x 源端到 7.x 及以上的目标端没有变化。
- worker 发往源端的心跳改为 `SET` 加 `PEXPIRE` 两条命令（所有任务，所有源端版本）：复制流、
  spool 与目标端每秒每通道多一条命令，目标端上的心跳键与过期时间不变。两条先后到达时可能
  落成两批，各写一次 cursor。
- 源端 RDB 版本不低于 10 时多一次目标端 `INFO server`；此刻读不到目标端版本，全量失败。
- 拆分路径在 7.x 源端上重建的 list 不再是坏的（第 1 节的既有缺陷）；5.x / 6.x 源端逐字节不变。
- 任务事件、`last_error` 和 worker 日志里会出现键名（ADR-039 的范围）与目标端对 worker
  自己命令的回复原文；不会出现值。指标、审计与异步 payload 不变。
- 永久类拒绝不再重试，失败来得更快，目标端日志里同一个坏负载只出现一次。

## 替代方案与取舍

1. **只加预检查门禁，或只写文档**：预检查已经拦住了，解决不了直接驱动 runner 的场景。用户
   选的是转码。
2. **全量一律按命令重建（`SADD` / `ZADD` / `HSET` / `RPUSH`）代替 `RESTORE`**：慢，大值下每个
   键多次往返。拆分模式只对超过阈值的值这样做，阈值以内的值继续走 `RESTORE`。
3. **在 worker 里写目标端的紧凑编码（ziplist / listpack）**：每个目标版本一套编码器，还要
   对齐目标的阈值配置，否则目标加载后还得再转一次。普通编码把这件事交还给目标端。
4. **stream 也转码**：未实现，理由见上。
5. **无法转码的键跳过去**：数据静默缺失，违反"不得静默删除"的约束。

## 落地与验证

拆分仓 `redis-ops-sync` 的 `feature/develop`（2026-12-07）：先有本文，再逐步落地，每步一个提交。

- `616c130`：本文；更正 ADR-040 落地记录里"预检查不比对版本"的说法。
- `14cc0d8`：`RdbTarget`、`RdbLegacyEncoder`、`RdbPrefixReader`——尾部版本取较低者，四种
  listpack / quicklist2 编码重编码。
- `9696159`：拆分路径的紧凑 hash / zset 按成对元素下发（`big-key-split-design.md` 同步）。
- `59499c0`：`RdbTypes`——记录里可读的类型名、尾部版本与键名标签。
- `885628b`：`TargetEncodingResolver`（读目标端 `INFO server`，取最低版本）与 `FailureDetail`。
- `d6094dc`：第 2 节，失败原因完整记录。
- `88a2d1f`：quicklist2 容器常量写反的既有缺陷（第 1 节）。
- `eca02e6`：毒丸记录带命令名、心跳改写与"增量阶段与版本有关"的更正。
- `87076c1`：毒丸事件带命令名（ADR-040 第 6 节）。
- `1ed7225`：源端心跳改为 `SET` 加 `PEXPIRE`；集群 runner 的降级 IT。
- `36051f5`：单机 runner 的降级 IT；真实目标端拒绝 `RESTORE` 的记录。
- `5366bc2`：心跳用例按会话取键，集群槽位会话下也能跑。
- `5e3cdc1`：被拒记录按批内实际生效的命令说明其余命令是否生效；7.x 源端到旧目标端的 IT。
- `3850f8d`：本节，连同 ADR-040 落地记录里的心跳一段。
- 本提交：增量阶段的表按实测补全与更正（第 1 节），打包后 jar 的端到端验证记录（下文）。

单测（不开 IT 环境）：`sync-protocol` 148 个、`sync-service` 368 个（其中 102 个 IT 按前置条件
跳过），没有失败与错误；`spotless:check` 通过。`5e3cdc1` 时 `mvn verify` 没有在 `sync-service`
上跑（本机联调的 worker 正运行在它的 `target/` 里，只跑了 `mvn -o test -pl sync-service -am`，
格式检查单独跑过）。2026-12-07 傍晚停掉它之后在仓根跑了 `mvn -o clean verify`，数字同上，打出的
jar 就是下面端到端验证用的那一个。

一次性实例上的 IT（本机，跑完即停；细节与用例名记在 ADR-040 落地记录）：

- 7.0.10 集群加 7.0.10 单机 → 5.0.7 集群加 5.0.7 单机：`ClusterSyncTaskRunnerIntegrationTest`
  12 个全绿，`ClusterSourceFailureIntegrationTest` 5 个、`ClusterBatchRecoveryRedisTest`
  9 个全绿。
- 5.0.7 集群加 7.0.10 单机 → 5.0.7 集群加 5.0.7 单机：同上三个类，12 个、5 个、9 个全绿。
- 7.0.10 单机 → 5.0.7 单机：`StandaloneSyncTaskRunnerIntegrationTest` 14 个（11 个全绿，
  3 个跳过）；`TargetBatchRedisTest` 与 `ClusterTargetBatchRedisTest` 各 20 个（18 个全绿，
  2 个跳过）；`FullRestoreRejectionRedisTest` 1 个全绿。
- 7.0.10 单机 → 7.0.10 单机：单机 runner IT、`FencePublicationRedisTest`、
  `SourceReplicationSessionDisklessTest`、`SyncPrecheckSamplingRedisTest`、`TargetBatchRedisTest`、
  `FullRestoreRejectionRedisTest` 共 40 个，34 个全绿、6 个跳过。

单机 runner 跳过的三个：Lua 与 ACL 各需要一个专用实例，流一个——7.0.10 → 5.0.7 遇到 stream
按第 1 节失败，由 `aStreamFailsADowngradeWithItsKeyAndTypeInTheRecord` 覆盖。降级 IT
（`reEncodesTheFullRdbForATargetOlderThan7` 及集群版）断言五种类型的值与 TTL 相同，旧语法的
增量命令继续落地，并断言目标端按自己的配置重建了紧凑编码：list 是 quicklist，小 hash 与小
zset 是 ziplist，大的是 hashtable 与 skiplist，整数 set 是 intset。

实测到的事实（一次性实例）：

- 5.0.7 拒绝尾部版本 10 的字符串负载（14 字节），记录为
  `target rejected RESTORE with "ERR DUMP payload version or checksum are wrong" (PERMANENT):
  RDB type 0 (string), 14 payload bytes, footer RDB version 10, batch item 1 of 1`。
- 重编码后 string、list、hash、zset、set 在 5.0.7 上落地；带 stream 的键全量失败，记录为
  `cannot deliver RDB type 19 (stream) to target Redis 5.0 (RDB version 9): the worker cannot
  re-encode it`，事件带键名。
- 7.0.10 源端的 `SETEX` 传播成 `SET … PXAT`，5.0.7 目标端在 `EXEC` 里回 `ERR syntax error`，
  记录为 `the target kept refusing a command of the batch: target rejected SET at index 0 (ERR,
  nothing applied)`，阻塞原因码 `BLOCKED_TARGET_COMMAND_REJECTED`，目标端没有这个键。
- worker 自己的心跳原先是 `SET … PX`，7.0.10 源端把它改写成 `SET … PXAT` 再传播，低于 6.2 的
  目标端拒绝，任务在全量之后的第一批增量上阻塞；改成 `SET` 加 `PEXPIRE` 之后单机与集群的
  降级 IT 都走完了增量。

打包后的 jar 直驱 runner 的端到端验证（2026-12-07 晚；一次性集群 7.0.10 三主 → 5.0.7 三主，
不经平台与 MySQL：runner 用打包后的类，平台端口用桩代替，清库的 janitor 不在其中）：

- 全量：61,791 个 `e2e` 键 6.0 s 追平，负载按 RDB 9 重编码；随后 4 万条命令的突发、暂停与恢复、
  64 个 Lua 脚本的效果，逐键 `DUMP` 加 `PTTL` 比对都是 0 差异；`FINISH` 后 `FINISHED`。全程没有
  `WARN` / `ERROR`。
- 拆分阈值 256 KiB：6 个大值（7,190,721 字节，list、hash、zset、set 各有）逐元素重建，
  63,526 个键 0 差异。
- 27 种写入各起一个任务，每种在全量追平之后写一次：20 种 `BLOCKED`、7 种追平，与第 1 节的表逐项
  一致；阻塞在写入后的第一次轮询（600 ms）时就已落地，之后的写入不再到达目标端。
  - 13 种 `BLOCKED_TARGET_COMMAND_REJECTED`（`SETEX`、`INCRBYFLOAT`、`SET … KEEPTTL`、
    `EXPIRE … NX`、`ZADD … GT`、`LPOP k 2`、`LMPOP`、`LMOVE`、`COPY`、带 `SETEX` 的事务与脚本、
    `XADD … NOMKSTREAM`），各有 `TARGET_COMMAND_REJECTED` 事件，带键名、命令名、错误类与节点。
  - 7 种 `BLOCKED_UNSUPPORTED_COMMAND`（`SETRANGE`、`ZPOPMIN`、`ZRANGESTORE`、`ZMPOP`、
    `GEORADIUS … STORE`、`FUNCTION LOAD`、`XREADGROUP … >`），只有状态迁移事件。
  - 7 种追平：`SPOP s 2`、`GEOADD`、`RPOPLPUSH`、`HINCRBYFLOAT`、`GETDEL`、`GETEX k EX 600`，以及
    集群源端的 `PUBLISH`（不传播）。
  - 事务与脚本在目标端部分生效：`k2` 落地、`k` 没有，事件写明 `after other commands took effect`。
- 源端留有 stream 键或 Function 库时，下一次全量 `FAILED`：前者记录带键名与 RDB 类型，后者记录
  `the source carries a Redis Function library, which target Redis 5.0 (RDB version 9) does not
  support: Functions need Redis 7.0`。

未做与遗留：

- 增量阶段的业务命令不改写（第 1 节末）。放宽预检查之前，经平台的任务到不了这里。
- worker 不认识的命令阻塞时，事件不带键名；命令表的缺口（第 1 节末）没有补。
- stream 与带字段 TTL 的 hash 不转码。
- 单机 runner 的心跳键常量与会话写的不一致（ADR-040 落地记录的遗留），本次没改。2026-12-08
  起心跳按 [ADR-043](ADR-043-source-offset-watermark.md) 去掉，这一项不再存在。
