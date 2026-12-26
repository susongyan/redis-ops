# Redis Ops 可靠性实验与工程不变量

适用范围为当前仓库的 Platform、Sync Worker、Sync Contract 与前端操作入口。2026-12-23 在本地工作树核对，基线 `d9e1916`，包括本轮尚未发布的改动。以[架构契约](architecture-contract.md)和 [ADR](adr/README.md) 为判定依据。下文区分代码现状、实测结果、要求和待决策项。

## 复现实验

当前分支见[第三阶段清理验收记录](cleanup-mode-lab.md)和 [ADR-085](adr/ADR-085-cleanup-mode.md)。[第二阶段](governance-dispatch-lab.md)的互斥与影响账本继续生效。以下表格给出当前脚本的执行范围。

第一阶段的[TTL 与清理并发实验](governance-concurrency-lab.md)记录同键并发、扫描后业务变更、重复请求、清理重放和第二次真实切换。下方历史记录保留当时的版本与执行数。

从仓库根执行。使用非 root 的隔离开发机或一次性 runner，准备 Python 3.9+、JDK 21、Maven、配套的 `redis-server` 和 `redis-cli`，完整模式还需要 MySQL 8.4 的 `mysqld` 及其配套库和 share 目录。只需要二进制文件，无需启动任何已有服务。实验运行期 Maven 离线，预先在构建环境准备依赖和当前仓库的 contract。

```bash
(cd redis-ops-sync-contract && mvn -B install)
(cd redis-ops-platform && mvn -B -s .mvn/settings.xml -DskipTests package)
python3 scripts/check-architecture.py
python3 scripts/reliability.py --redis-only
python3 scripts/reliability.py
python3 scripts/reliability.py --clusters
```

| 模式 | 本次启动的资源 | 通过条件 |
| --- | --- | --- |
| `--redis-only` | 1 个 Standalone | 4 个 Redis 测试执行且无跳过，含合成业务代际对照 |
| 默认 | Standalone 和新 MySQL | 另加 29 个治理服务和控制器测试，含独立治理 JVM、回包丢失和失联巡检 |
| `--clusters` | 默认环境，另加 A 的 3 主 3 从、B 的 3 主 | 另加 3 个双集群测试，含两次切换、迁槽、ASK 和 MOVED |
| `--redis-only --clusters` | 以上 Redis 进程，无 MySQL | 只测适配器和集群 |

- 用 PATH 选择 Redis 6.2 或 7 的二进制，每次重新创建数据。两个版本顺序执行。同一 checkout 不并跑 Maven，避免覆盖同名 Surefire 报告。
- [启动器](../scripts/reliability.py) 不接受连接地址，不启动 Spring Boot、配置中心、调度巡检、通知或生产资产发现。子进程只继承基础构建环境。Redis 只监听回环地址，使用临时认证、独立目录、内存限制和 noeviction，写前比对进程 ID。MySQL 使用 `--no-defaults`、空 datadir、临时库和只授权该库的账号，锁定初始化 root。夹具拒绝非空库，以 Flyway 从 V1 迁移到 V56 并校验。历史数据另用独立脚本分段注入。
- 输入是固定的合成数据。无外部目标、无全库清空、无系统级网络修改。只在夹具内触发 SQL 错误、回环 TCP 重置、节点切换。进程退出、超时、常规中断由上下文管理器逆序回收。宿主强杀或掉电后不能依赖 finally，销毁专用 runner，禁止按名称批量杀进程或清理其他实例。
- 用例报告在 `redis-ops-platform/bootstrap/target/surefire-reports/`，后续 Maven 运行会覆盖。启动器要求本轮实际产生报告且没有跳过。只保存非敏感摘要。Standalone 的 INFO 峰值内存、累计命令、CPU、淘汰与拒连计数用于检查实验条件，包含夹具命令，不代表集群吞吐或 Worker 性能。
- 架构检查已接入 [.github/workflows/ci.yml](../.github/workflows/ci.yml)。检查生产 Java import 和 POM 直接非测试依赖，覆盖 Platform 六层、协议、服务和共享契约。能拦截 Domain 引入框架、Application 引入 Redis/SQL 客户端、Worker 依赖 Platform、协议依赖 Spring 等。反射、全限定内联引用、传递依赖、拼接 SQL 和运行时语义仍需审查。隔离故障实验需显式启动，常规 verify 的条件跳过不能代替实验。

### 本轮工具链复现

在本机 macOS 15 x86_64 使用了下列发布包。Redis 源码用 `make -j 2 redis-server redis-cli` 编译，MySQL 解压后保持 bin、lib、share 的相对目录。用 `PATH="$redis_dir/src:$mysql_dir/bin:$PATH" python3 scripts/reliability.py --clusters` 指定工具路径。无需安装或启动系统服务。SHA-256 是本次包的复核值，下载时仍应核验发行方来源。不同架构使用匹配平台的官方包。

| 包 | SHA-256 |
| --- | --- |
| [Redis 6.2.14](https://download.redis.io/releases/redis-6.2.14.tar.gz) | `34e74856cbd66fdb3a684fb349d93961d8c7aa668b06f81fd93ff267d09bc277` |
| [Redis 7.0.15](https://download.redis.io/releases/redis-7.0.15.tar.gz) | `98066f5363504b26c34dd20fbcc3c957990d764cdf42576c836fc021073f4341` |
| [MySQL 8.4.11](https://cdn.mysql.com/Downloads/MySQL-8.4/mysql-8.4.11-macos15-x86_64.tar.gz) | `90e8aea10698d01b978f0179e72e8d5e2cbe9f9bd5771e88b0b75d7c82244d3f` |

## 领域评估与不变量

下表的约束是验收标准。证据列只表示仓库存在相关实现或测试，未声称所有故障都经过验证。Java 类名可直接在各模块搜索。

| 编号与领域 | 当前实现与检查入口 | 必须保持的行为 | 主要风险和验证缺口 |
| --- | --- | --- | --- |
| I01 资产与身份 | `ClusterService`、`AssetService`、`DefaultRedisConnectionProfileProvider`、`ClusterServiceAuthenticationTest` | 按资产 ID 获取连接资料，版本冲突拒绝更新，凭证解密失败停止。审计不含 Redis 凭证 | 资产 ID 不证明端点仍指向审批时的数据集。治理执行阶段没有完整的集群身份冻结证据 |
| I02 拓扑 | `LettuceTopologyDiscoveryAdapter`、`ReplicaScanSelection`、`BoundedDistributionRedis`、`ReplicaScanSmokeTest` | 只读分析优先健康副本，无可用副本才回主。已绑定的扫描游标不能套到另一个节点。Cluster 只用 DB 0 | 预检指纹检测存在时间窗口，正式 TTL 写入按主节点和槽表定位。已测单槽迁移中的重定向，未证明拓扑身份和扫描完整性 |
| I03 同步 | `SyncService`、`ClusterSyncTaskRunner`、`ClusterTargetChannels`、`TargetCheckpointTest` | 按目标槽表分组，按源提交连续成功前缀。接收、刷盘、复制 ACK、目标 checkpoint 和 MySQL 摘要不可混用。FINISH 排空已接收部分，CANCEL 不保证排空 | 旧进程在途写无法撤回。未知结果重放可能重复非幂等命令。不能自动清库重做或自动切流 |
| I04 大 Key | `RiskScanService`、`RiskScanMapper`、`RiskReplicaScanTest` | 只读 SCAN 与元数据检查，限制持久化发现数量，超限不转为全量读取。发现风险不自动触发治理 | 大 Key 记录写入 key_name 和 hash，无 TTL 分组保存 sample_key。架构契约第 7 节仅写 hash，与实现有偏差。ADR-039 允许内部排障展示，不授权外发 |
| I05 分布分析 | `DistributionService`、`DistributionCoreTest`、`DistributionSocketTest` | 观测次数可重复，受部署预算和拓扑指纹约束。游标与聚合一起推进，预算中止保留不完整语义 | 预估数量、扫描观测、唯一 Key 数不可互换。跨进程中断和延迟落库需要独立实验 |
| I06 TTL | `TtlGovernanceService`、`LettuceRedisValidationAdapter`、[ADR-083](adr/ADR-083-ttl-conditional-write.md) | 只对匹配资产、DB、规则且写入时仍无 TTL 的键设置有效期。缺失或已有 TTL 均跳过。maxKeys 约束匹配检查数 | 同名重建无版本身份。阈值结束的 COMPLETED 不表示全库扫描完成。Redis 生效与 MySQL 记账可能分离 |
| I07 清理 | `CleanupGovernanceService`、`CleanupGovernanceMapper`、`GovernanceExecutionTest` | 默认 STRICT 只读预检。仅显式选择并授权 KEY_NAME 后允许 UNLINK，受 impactLimit 约束。暂停和取消不回滚 | 存在性无法区分同名重建。同任务的确认和未知影响均占用预算，结果以清理详情 impact 为准；不同任务不共用预算 |
| I08 Console | `RedisOperationService`、`LettuceRedisOperationAdapter`、`ConsoleConfirmationTest` | 检查登录身份、操作归属、命令定义、DB、类型、状态与版本。危险确认检查目标和原因，未确认不可执行 | 预览到执行之间资产或拓扑可能变化。目录可见不代表命令已放行 |
| I09 调度恢复 | `SyncDispatchService`、`LeaseGuard`、`LocalJobRunner`、`LocalRunRecoveryWorker` | Platform 定向派单，Worker 按指派领取并续租，过期后才接管。失租停止新写，checkpoint 比较 fence。治理走本机提交后执行，失联标失败，不自动接续写入 | 本地任务提交到线程池之间有窗口。两类治理经同一数据库登记互斥，异常遗留的登记需人工核查。Key 分布另有租约和执行器 |
| I10 监控、告警与审计 | `RedisCollectorWorker`、`SyncProgressWatchdog`、`AlertService`、`MyBatisAuditRepository` | 采集只读。采样缺失不能证明零延迟。按规则和资源收敛，投递失败不能抹去告警。审计记录动作、版本、身份与范围摘要 | `trigger` 与 `triggerIfUnresolved` 的投递语义不同。未实测 Webhook。Key 禁入指标、审计、异步载荷和外部通知 |
| I11 权限与幂等 | `IdentitySecurity`、`IdempotencyService`、`TtlGovernanceController`、`GovernanceSkipApiTest` | 同操作人同幂等键的完成请求重放结果，摘要冲突拒绝。版本保护状态迁移。预检无写，正式运行不能继承预检游标。现有 ADR-027 显式跳过路径要求原因、确认和审计 | ADMIN/OPERATOR 不提供逐集群授权。HTTP 请求幂等不能推导出跨 Redis 和 MySQL 的精确一次。第二阶段仅对合成数据验证显式跳过入口 |
| I12 资源边界 | [ADR-081](adr/ADR-081-sync-memory-stream.md)、[ADR-082](adr/ADR-082-sync-target-rate.md)、两类治理服务的 Pacer | 按配置解释目标 Master 级速率、待发送和在途容量。治理按扫描页节流、按任务预算约束匹配。资源不足须明确失败、暂停或反压 | Pipeline 条数不等同于字节上限。页后节流允许页内突发。SPOOL、MEMORY 和源 backlog 的耗尽后果不同 |

## 历史故障矩阵及第一阶段之前的实验证据

正常路径从服务请求事务开始，经提交后本地执行、实际 SCAN、候选统计、审批、条件写、MyBatis checkpoint 和审计查询结束。资产查询、外部告警用替身，操作人是合成身份。未启动 HTTP 服务，未验证浏览器、会话、生产配置、真实通知和整进程宕机。代码入口为 [治理服务测试](../redis-ops-platform/bootstrap/src/test/java/io/github/susongyan/redisops/platform/bootstrap/TtlGovernanceLabTest.java)、[适配器测试](../redis-ops-platform/bootstrap/src/test/java/io/github/susongyan/redisops/platform/bootstrap/TtlRedisLabTest.java)、[双集群测试](../redis-ops-platform/bootstrap/src/test/java/io/github/susongyan/redisops/platform/bootstrap/TtlClusterLabTest.java)。

| 场景与风险 | 操作及判断依据 | 结果 |
| --- | --- | --- |
| 常规执行和越界写，高 | 预检后业务设置 TTL，跨 DB 设置同名夹具，另设不匹配数据。验证未审批和旧版本均拒绝，2 个候选最终写 1、跳 1，审计动作有序且不含夹具名 | 两版通过 |
| 数量边界和重复投递，高 | 5 个匹配，预算 2，直接查 Redis 恰好修改 2 个。重放旧执行版本，仍只有预检和执行两条运行 | 两版通过 |
| TTL 竞态，高 | 同一批传入重复项，第二项必须跳过。另测缺失、已有业务 TTL、DB 隔离 | 修复前在 7.0.15 失败，修复后两版通过 |
| 权限不足，高 | 夹具禁用 EVAL 和 EVALSHA。7 走原生条件写，6 返回 NOPERM 且仍无 TTL | 两版通过 |
| TCP 重置，高 | 在预检建立连接时用回环 socket 发 RST，无 Redis 修改。失败后重新走预检和审批才能执行 | 两版通过 |
| 排队后取消，高 | 占用本地执行线程，提交后取消，再释放队列。旧执行不能写，状态保持 CANCELLED | 两版通过 |
| 暂停与恢复，高 | 2,400 个键，首个非零游标落库后暂停。队列屏障确认旧线程退出，近期心跳拒绝立即恢复。仅调整测试行的心跳时间并重建服务，原 run 续扫，最终记录应用 2,400、跳过 0 | 两版通过 |
| 执行器失联，高 | 注入心跳过期 11 分钟的运行和未完成分片，重建服务，巡检两次并投递旧版本。任务和游标均 FAILED，错误 GOVERNANCE_EXECUTOR_LOST，没有再写 | 两版通过，属于状态注入 |
| Redis 成功、MySQL 失败，高 | 测试库临时触发器拒绝游标 INSERT。Redis 已有 TTL，运行应用数为 0，游标为空、任务 FAILED。移除故障，重建服务后无自动重放。人工重新预检审批，业务更新的 TTL 保留，仅补 1 个新增候选 | 两版通过 |
| 提升副本和停止原主，高 | A 提升并终止旧主后才开始写入，64 个合成键覆盖 3 个 Master。A 全部有 TTL，B 同名键均无 TTL | 两版通过，适配器级，未覆盖在途 MOVED/ASK |
| 过载、磁盘满、身份替换、真实 JVM 强杀，高 | 需在独立实验中控制故障时机并核实实际写集、恢复基准和告警 | 待验证，不能用上表替代 |

### 缺陷 TTL-01

旧版 `LettuceRedisValidationAdapter.endpointApplyBatch` 先整页读取 TTL，再无条件 EXPIRE。用确定性重复项重现两次候选读取均为无 TTL、第二次仍返回成功。旧代码在 Redis 7.0.15 上运行两项适配器测试，1 项失败。该用例证明写入时没有复查，未声称实验捕获了真实业务并发覆盖事故。

修复后单项与批量共用同一路径。第一个合格项直接尝试 EXPIRE NX，后续按节点 Pipeline。旧语法错误才改用参数化单键条件脚本，权限错误不放宽。取舍是多候选页增加一次首项往返，旧版每节点每页可能出现一次不支持 NX 的错误响应。没有新增表、状态、后台重试或权限授予。上线前核实目标版本和 ACL，禁止因实验结果自动放权。已设置的 TTL 不能通过回滚程序恢复。

### 可重现实验记录

| 环境和命令 | 实际结果 |
| --- | --- |
| Redis 7.0.15、MySQL 8.4.11，`python3 scripts/reliability.py --clusters` | 11 通过、0 跳过。Standalone 峰值 1,841,120 字节，7,530 条命令 |
| Redis 6.2.14、MySQL 8.4.11，同一命令 | 11 通过、0 跳过。Standalone 峰值 1,581,344 字节，12,344 条命令 |
| 两次独立初始化 | 退出码均为 0，Standalone 淘汰、拒绝连接均为 0。两个版本的命令计数含脚本内部调用，不能直接比较性能 |
| Platform，`mvn -o -s .mvn/settings.xml verify` | 332 通过、28 条件跳过。包括本轮 11 项实验和既有 Console、Replica、Sync MySQL 环境用例。其余 17 项未用该实验替代 |
| Worker 定向测试 | 105 通过、0 跳过，仅覆盖下列套件 |
| `python3 scripts/check-architecture.py` | 9 模块、429 个生产源文件，0 命中。另用内存构造 Domain→Spring、Worker→Platform、Protocol→Spring、Application→Lettuce、Common→Domain，5 项均拒绝 |

```bash
cd redis-ops-sync-worker
mvn -o -s .mvn/settings.xml -pl sync-service -am \
  -Dtest=LeaseGuardTest,TargetCheckpointTest,CursorDecisionTest,ClusterTargetChannelsTest,ClusterWriteWindowTest,EncryptedSpoolTest,NativeSyncRecoveryWorkerTest \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

## 后续自主实验任务池

每次只改变一个故障变量。记录版本、配置、注入时刻、实际写集计数、状态和恢复依据。先在旧代码捕获失败，再最小修复并复跑相同断言。未知语义只做刻画，不将现状写成永久契约。任何非实验端点、身份不符、越界写、敏感输出或不受控资源消耗均应停止实验、回收自有资源并记录。不得通过扩大 ACL、放松断言或跳过失败用例获得通过。

| 优先级 | 可独立执行的下一项 | 实验验收证据 |
| --- | --- | --- |
| P0 | 完整部署的两台 Platform 同时提交写请求 | 已验证独立 JVM 的服务层冲突；后续验证真实鉴权、跨实例入口、网络故障和发布排空 |
| P0 | 清理在 UNLINK 回包丢失、同名重建、游标写失败后手工重试 | 合成数据与旁路对照 DB，核对实际删除数、未确认数、impactLimit 和保护范围。禁止自动重复清理 |
| P0 | 预检后更换端点、迁槽、切换主节点、修改 ACL | 对两个隔离集群分别采样，断言未授权目标零写。记录 MOVED、ASK、旧游标和审批有效性，参照 D2 |
| P1 | 扫描规则边界和并行预检中途失败 | 输入正则元字符、二进制名称、重复页和多分片错序，核对真实命中范围与游标计数，参照 D3 |
| P1 | 将执行器放入单独 JVM，分别在 Redis 回复前后、游标提交前后终止并重启 | 核对 Redis 实际变化、库内运行和巡检；同步另核对租约代次、fence、连续确认与 Spool 恢复 |
| P1 | 复用既有 Worker 测试，按节点注入慢回包、刷盘失败和 backlog 不足 | 分别记录接收、持久化、应用、checkpoint、堆峰值和限速等待。未确认位置不得前移，不允许自动清库 |
| P1 | 启动隔离的 HTTP 入口和本地通知接收器，模拟身份过期、同幂等键并发、通知超时 | 校验操作归属、状态变化次数、告警去重与通知重试。自动检查指标、审计和载荷无夹具名、秘密或完整值 |

## 已确认规则与待决策边界

- **D1 并发范围**。已实施资产和 DB 级 TTL/清理写互斥，Cluster 固定 DB 0。预检只读，不占用写权限。Console 和同步不加入此互斥，跨领域规则待定。
- **D2 身份变更**。审批绑定资产 ID、节点集合、槽归属还是业务数据集；合法切换与替换集群如何区分，何时重做审批。未自行加入身份推断。
- **D3 规则语义**。页面称 Glob，治理的 matcher 只转义点和替换星号，其余正则元字符仍可能生效。需确定兼容语法、非 UTF-8 键范围和存量迁移，尤其在清理前。
- **D4 部分成功**。TTL 允许对同名重建且仍无有效期的匹配键填充。清理同任务跨运行累计确认和未知影响，未知先阻断；默认严格保护，缺可信业务身份或受控停写时拒绝写入。仅显式按名模式支持 ADR-027 跳过，需接受同名重建和扫描后修改风险。
- **D5 数据保留**。确认风险样本明文名称的保留期、可见角色、导出范围与历史处理。未经决策不删除历史记录，不扩大展示和通知范围。
- **D6 旧版权限与授权路径**。确定旧版拒绝脚本时可用的版本升级或受控授权方案，以及生产是否保留 ADR-027 的显式跳过入口。实验未修改任何生产策略。

## Codex Cloud 和 GitHub Actions 使用入口

[Redis Ops Reliability](https://github.com/susongyan/redis-ops/actions/workflows/reliability.yml) 的手动入口使用 main 上的工作流。运行时保持工作流分支为 main，lab_ref 填含有实验代码的分支或完整 SHA，默认 codex/redis-ops-reliability。结果以摘要的 Tested commit 为准。推送到默认实验分支会自动运行 clusters。仓库公开，禁止在参数、日志或附件中填写敏感数据。

| suite | 范围 |
| --- | --- |
| architecture | 只检查架构 |
| redis | 单机 Redis 适配器测试 |
| ttl | 增加 MySQL 治理实验 |
| clusters | 增加双集群切换后路由和隔离验证 |
| worker | 7 个 Worker 定向测试套件 |
| all | clusters 和 worker |

所有套件先做架构检查。Redis 版本选择适用于前四个涉及 Redis 夹具的套件（redis、ttl、clusters、all）。MySQL 版本取 GitHub 托管的 Ubuntu 24.04 runner 上的服务端二进制并记录在摘要。每次用新数据目录，不连接系统服务。首次云端实测 [51508998342](https://github.com/susongyan/redis-ops/actions/runs/51508998342) 使用 Redis 7.0.15、MySQL 8.0.46，11 项实验全部通过。

Codex Cloud 选择 susongyan/redis-ops 和 codex/redis-ops-reliability，预备 JDK 21、Maven、Python 3 和 Node.js 20.19+ 或 22.12+。启用初始化时的依赖下载，任务阶段无需外网。不要配置任何生产连接或密钥。在检出该分支的仓库根运行以下命令。

```bash
bash scripts/setup-agent-environment.sh cloud
python3 scripts/check-architecture.py
```

初始化只安装合约、预热 Maven 依赖、执行基础冒烟和安装前端依赖，不启动 Redis、MySQL 或应用。如果环境先用 main 建缓存，必须在包含脚本的分支重新预热，不能把旧版合约当成当前版本。Cloud 的初始化脚本和云端账户保存的环境是两个独立配置。通过 Dot 派任务时写明仓库、分支、验收套件和允许改动的范围，报告包含提交 SHA、运行链接、跳过项与未验证边界。
