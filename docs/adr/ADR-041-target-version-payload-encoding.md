# ADR-041：全量负载按目标端版本编码，失败原因完整记录

- 状态：Accepted（实施中：本记录先于代码提交，落地记录见文末）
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

目标端版本只在全量开始时读一次，留在 runner 的这次全量里；增量阶段走命令，与版本无关。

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
  业务数据。业务命令的毒丸事件仍按 ADR-040 第 6 节，只记错误类，不记原文，不记键值。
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
- 7.x 源端到 5.x / 6.x 目标端：string 与 set 原样落地；list、hash、zset 以普通编码落地，目标
  端按自己的配置重建紧凑编码，`OBJECT ENCODING` 可能与源端不同，语义相同。带 stream 的键和
  Function 库仍然失败，但原因明确。7.x 源端到 7.x 及以上的目标端没有变化。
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

（实施中，完成后补：提交、单测、一次性实例 7.0.10 → 5.0.7 的 IT 结果。）
