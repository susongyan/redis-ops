# Hybrid M1 整合候选 · 2026-12-29 隔离验收

**可评审，未批准发布。** 单机实验和 GitHub 临时运行器均仅使用合成数据。未连接生产，未发版。下述 SHA 指实际被测代码，后加的测试夹具、文档与数据不追溯计入已测归档。操作先读 [ADR-091](../adr/ADR-091-sync-three-modes.md)、[接口](../sync-buffer-api.md)、[接管](../sync-worker-failure-takeover.md)和[升级条件](../sync-operations-runbook.md)。

## 来源、影响与回归边界

- governance-concurrency-lab `da4d69de02a1cbd097cab727b13a0bfabfc08575` 与 m1-validation-d9e1916 `b6cdd0dec33ad8d539c4799f485eb02ddfa30319` 的共同祖先为 `4075fb11d39b53e3a4d6637a59267a1c2793b704`。两侧各独有 14 和 10 个提交，端点差 175 文件。独立分支合入 M1，未合入 main `95f6ddec035afddc8dcac2a37ec864e756d4012e`。核对主线独有的 workflow 内容，保留四份一致文件、根 CI 边界、两分支触发和前端回归。
- **A** `8353c1cdbcd591ea9e6b7f96804603a801868538` 整合。**B** `9172e8a9c5f1f1419cb865e76371851db30a9c89` 清洁快照源。**C** `9e0454365bf940754d5d63c192cf5fdc6a3b0340` 交付物、生产代码和 Redis 7.4.2 验收。**D** `17b9d5471c3d6aa31b7abb8007c39d3cc34cb728` 修正两套日志测试的同步和参数表排版。以 git diff --name-status 对两个输入分别核对，D 对两侧分别变动 129 和 125 文件。
- 本地 Cloud Linux，Temurin 21.0.8，Maven 3.9.11，Node 24.22.3，4 CPU 配额、16 GiB 内存、32 GiB overlay；本地 MySQL 8.4.13、Redis 7.4.12 / 6.2.14。构建 7.4.2 在下载阶段 HTTP 403，自动审批拒绝另行 curl 下载，未绕过。7.4.2 仅计 Actions 证据。

|范围|改动或保留的约束|检查|
|---|---|---|
|Platform / API / UI|SyncController、SyncService、SyncTask、预检与审计、SyncTasksPage、FailoverDialog 和前端 API。移除专用配置、动态门禁与隐藏逻辑。默认缺省 SPOOL，显式 MEMORY / HYBRID。保留预检、目标策略、写隔离、版本、幂等、审计及人工重全量|H1 后端、前端 Node、模拟 HTTP Chromium 与真实 API 分开验证。未知外置项不再被读取|
|同步协议 / Worker|共享 contract 无新改动。ReplicationHandshake、两个 Runner、Factory、Coordinator、Inbox、Spool、MasterMonitor、Watermark、Mapper 和控制任务。HYBRID 全量直通，增量使用当次日志。暂停停读停 ACK。恢复按目标 C+1 和源历史，不消费上轮日志|H2–H5、H7。全量握手与增量 ACK 区分。业务命令、目标游标 CAS、MySQL 展示三者不原子。旧在途命令仍可能生效，非幂等未知结果须停写核账|
|治理 / 数据库|沿用 V55 写互斥及未知预算、V56 默认 STRICT，无身份拒绝，KEY_NAME 必须显式确认。TTL 条件写保持。未新增 migration，未决定 D2/D3 或人工解除|两代 Redis 专项、V55 已批准行迁移和 API 拒绝。旧未知回填不能证明资产排空|
|部署 / 权限|外置示例明确 health、info、prometheus、workerload。Worker 模板增加 sync_full_progress DELETE，事件和预检仅所需列读取。SyncDispatchMapper 按 registry 排序规则比较，其他规则回退二进制比较|真 MySQL 授权、对照行、指派、健康、认证查询。表级 DELETE 的行范围依赖 Mapper，非数据库行级隔离|
|文档 / CI / 交付|同步 ADR 084–088，原治理 084/085 移为 089/090，091 定义发布边界。更新设计、参数、指标、SVG 源、历史报告标签。仓库无受管 Word 文件。CI 检查图与文档、JAR 原始字节|[设计导航](../sync-worker-design.md)、[技术验收定义](../sync-hybrid-design.md)。整合前的 Worker 数量和性能数据只作历史|

## 构建与红绿证据

1. A [CI](https://github.com/susongyan/redis-ops/actions/runs/52576991472) 的 ClusterTargetChannelsTest 在关闭竞态收到包装的 InterruptedException。C 对已关闭队列明确抛 CancellationException，保留原断言并重复 20 次。A 的[专项](https://github.com/susongyan/redis-ops/actions/runs/52576991431)另存[基线](m1-8353c1c-baseline.csv)及[候选](m1-8353c1c-candidate.csv)。
2. 首次快照生成失败，DATA_VALIDATION 用例仍假定 async_job。B 对齐 JdbcExecutionRecordRepository 实际保护的 validation_run.RUNNING，重新生成成功。真实派单曾在 pending 报 Illegal mix of collations，registry 为 utf8mb4_unicode_ci，assigned_worker 为 utf8mb4_0900_ai_ci。C 在新库和旧基线均能返回指定实例。
3. C [CI](https://github.com/susongyan/redis-ops/actions/runs/52578850177) Worker DailyLoggingTest:58 报 NoSuchFile，另一次本地缺次日文件。D 等待 Logback 1.5.11 启动清理 Future 完成再跨日，保留断言，两端各 20/20。D [常规 CI](https://github.com/susongyan/redis-ops/actions/runs/52580910208) 和[控制](https://github.com/susongyan/redis-ops/actions/runs/52580910010)成功。D 没有触发 H6 和三种 Redis 集成。
4. 本地 contract 12/12，前端全量 Node 99 通过及构建成功。D Platform 共 420，375 通过、45 条件跳过；Worker 共 1147，970 通过、177 条件跳过。跳过包括外置 Redis、MySQL、压测和条件用例，不能算通过。另开 loopback 系统属性，WorkerIdentityTest 11/11。D 两套治理专项各 36/36（4 + 29 + 3），零跳过。架构 9 模块 433 Java 文件 0 违规。
5. C [专项运行](https://github.com/susongyan/redis-ops/actions/runs/52578850165) 5 作业成功，另 3 个独立性能作业未触发。[控制](https://github.com/susongyan/redis-ops/actions/runs/52578850165/job/162690137452) Worker 281 中 1 条 loopback 条件跳过，Platform 104 + 21 无跳过，MySQL 指定套件零跳过。[单机 18](https://github.com/susongyan/redis-ops/actions/runs/52578850165/job/162690138058)、[Cluster 20](https://github.com/susongyan/redis-ops/actions/runs/52578850165/job/162690138155)、[Sentinel 2](https://github.com/susongyan/redis-ops/actions/runs/52578850165/job/162690137996) 全部零跳过。[方法清单](../../scripts/sync-m1-integration.py)逐项检查调用次数。覆盖末批 RESTORE 屏障、丢失首 ACK、日志中段缺口、暂停、拒绝续传、缺游标、目标 anchor 断连、Sentinel 保持旧连接时连续和不连续历史。该 Cluster 作业无副本，真实换主单列。

## C 交付物

未发布的本地归档 redis-ops-0.1.0.tar.gz。清洁 detached C 全量构建，解包后 SHA256SUMS 210/210，446 个相对 Markdown 文件引用均存在（未验证远端访问和每个锚点）。160 个导览文件。文档检查覆盖包内 48、外置 26、Java 单独 5、指标 38、历史观测 34、链接 303、Chromium 渲染 9 图。重新构建的时间戳可能改变压缩包和 JAR 摘要。

|文件|SHA-256|
|---|---|
|tar.gz|242cec1299d477ceb73e5e40aeaa72fb69c4a0eed0542c3917d22682e487c0ea|
|app/platform.jar|64e7a7f74e75613f437c61b33928bc6be26e02ff6c829fc64583fd266f5d5862|
|app/sync-worker.jar|b340e2fced96353e26b02fd5ac27c4005b812cb8861b49d8c97df9f501433b9e|
|redis-governance-init.sql|7b71a23fd1e98a78063667630d385d97583f652ea3c40b8407038ad46a5c888c|

[清单](../../redis-ops-platform/sql/latest/manifest.json)由 B 生成，58 业务表，56 个原始 migration 与 4 个快照文件。源、清单和归档完整路径与字节对齐。删 V56、同路径篡改、重复条目均被拒。三臂使用 C 本地 Maven JAR 的 Flyway 和真实 MyBatis，另用解包 JAR 做进程验证。

|MySQL 起点|结果|
|---|---|
|V56 新快照|执行 0。新旧两臂真实 Worker 账号可读预检有效性、事件指定列和通道，拒读 report_json 和 message，按任务、轮次和通道删除进度，保留控制行|
|治理分支 V37 真 BASELINE|先执行 14 条到 V51，注入 FLUSH 与 PRESERVE 历史，后执行 5 条。只有 FLUSH 回填登记。各臂再次 migrate 均 0|
|空库真实迁移至 V55|执行 55 条后注入两条 APPROVED 及一条 UNCERTAIN，升级 1 条。保留版本 7、未知 1、预留 1，旧行 STRICT 且无风险授权。另以真实 HTTP 对 V55 旧授权请求按名启动，400 CLEANUP_IDENTITY_UNAVAILABLE|

## H1–H7 补充实测与边界

C 归档在本机多 JVM 运行。登录、修改初始密码、CSRF、幂等键和 If-Match 均走 Platform API。单机源目标按任务分开。临时 MySQL 的历史库采用 V37 快照 + V38–56 SQL 分段构造，独立 Flyway 臂见上。详细命令见下。以下是观测点，不能推断全部竞态已经消除。

- **H1** 390 / 1440 宽度 Chromium 解包 SPA，模拟只读 HTTP。两种布局新建默认 SPOOL，三项均可选，旧能力查询未触发，清理页各 3 个 STRICT 保护、4 个显式按名动作，页面错误 0。另以真实 HTTP 建资产，三项分别创建、预检、显式 PRESERVE 启动；不是浏览器直连端到端。外置 YAML 仅替换隔离参数，两个 Worker 均 health UP，Prometheus 有 JVM 样本，workerload 堆上限为正。为避免访问非回环地址，用仅有回环 IP、端口和心跳的临时 probe 注册行，认证 GET /api/v1/sync-workers/probe/load 返回对应真实实例名及堆上限，随后删除。未验证真实管理网路由。
- **H2/H3** V51 合成 STARTING、过期执行租约、有效预检和 FLUSH，V52 已登记旧轮次。目标留一哨兵。启动前到 FAILED 后 ECHO 屏障间 Redis MONITOR 观察 DBSIZE 1、FLUSHDB 0，错误指向 FLUSHDB，哨兵仍在。另查 commandstats。没有把只读探测视作重置。未覆盖提交瞬间每条指令的 JVM 强杀。
- **H4/H5** 三个独立任务各 1 个源/目标、同一个首任 JVM。初值 10，INCR 到 11，SIGKILL 并 wait 后再各加 1。第二 JVM 独立数据目录，MySQL 新读者确认 generation=2 且新 owner，三个目标均 12、PTTL 差 <1 秒。12 秒租约、2 秒续租。断库阶段仅 SIGSTOP 实验 mysqld，16 秒时各加 1，2 秒后检查，SIGCONT 后核对。此路径检验整任务接管，不涉及多 Worker 分片；强杀不证明所有在途写终止。
- **H5 磁盘** 两个 network none 的只读容器各有 1 MiB 独立 tmpfs。C Worker 的 EncryptedSpool 每次追加 64 KiB 值并 flushDurable，NONE / AES_GCM 均第 16 条 ENOSPC，durableEndOffset=15。测试的是日志组件，未将共享磁盘写满，未证明整 JVM 在真实块设备耗尽后的 ACK 与重启。
- **H7** Redis 7.4.12 三主三副本 → Standalone，HYBRID。真实 CLUSTER FAILOVER，旧主降为副本仍 PONG，新主 INCR 后目标 12、TTL 差 <1 秒。首轮夹具在副本关系可见前读拓扑触发 StopIteration，增加全部三条关系可见屏障。新一轮从发起到观察目标约 0.387 秒。空槽移给另一主后任务 BLOCKED_CLUSTER_TOPOLOGY_CHANGED，目标不变。独立再跑约 0.485 秒，杀 owner，把新主 backlog 调为 64 KiB 并写 128 × 8 KiB，换主后断点时源 offset 193，首个可用字节 981121。第二 JVM BLOCKED_REQUIRES_FULL_RESYNC，目标仍 12、无 FLUSHDB，新主 sync_full 未增加。未做带业务 Key 的在线迁槽与跨机房故障。

## H6 · 不以短探针代替容量验收

[Actions H6](https://github.com/susongyan/redis-ops/actions/runs/52578850165/job/162690138361) 在同一 runner 先运行 [d9e1916 基线 27 行](m1-9e04543-baseline.csv)，再运行 [C 候选 45 行](m1-9e04543-candidate.csv)。CSV 是日志中数值行，非完整原始日志。单机对、三轮、每轮正常 / 慢 / 过载，1,024 个约 8 KiB 预填、64 个滚动写 Key，全量期间持续写，稳态窗口 2 秒。慢与过载目标限 320，另暂停写入 600 ms。独立源探针分别 21,363 / 19,454 OPS。两组实际输入都达到各自请求，逐次核对 1,088 个键，C 的 resyncs 合计 0。confirmed_ops 为写入量除以启动至排空耗时，含全量等待，不等于目标 Redis 每秒执行命令数。以下为 C 三次中位数，列内模式按 SPOOL、MEMORY、HYBRID 排列，均为 NONE。

|情形|源实际 OPS|confirmed_ops|首次 checkpoint ms|窗口尾 gap 字节|排空 ms|
|---|---:|---|---|---|---|
|正常|500|499 / 499 / 499|274 / 83 / 82|0 / 0 / 0|5 / 5 / 5|
|慢|200|200 / 200 / 200|716 / 686 / 686|0 / 0 / 0|6 / 5 / 6|
|过载|500|290 / 286 / 287|727 / 686 / 686|6288266 / 6140102 / 6098959|2404 / 2464 / 2433|

过载时确认速率低于输入，停写后才能排空。正常 HYBRID NONE / AES_GCM 的 RDB 文件写均 0，日志峰值中位 1,586,219 / 1,044,520 字节。明文 SPOOL 的 RDB 文件写中位 8,404,122 字节。JFR 文件字节不代表物理介质吞吐。保留默认 SPOOL。

另用解包进程按每 20 ms 每源 10 条 INCR、核对每条响应，Python 整数计数、单批在途，三个独立源同时驱动，HYBRID 目标初始暂停写 2 秒。源单独校准仅验证 1,500 次 / 3 秒档位。目标每主按 INFO commandstats 的 INCR 差值独立核对，不包含游标等其他命令。30 秒各 15,000，停写后依次在 138、195、209 ms 内观察到目标值，断库时未见过期写，恢复后均 15,013。120.000077 秒各 60,000，三目标分别执行 60,000，依次在 82、92、103 ms 内观察到目标值。串行采样是观察上界，非独立尾延迟。120 秒末 MySQL received/applied 字节分别 1678007/1678007、1739988/1739988、1737958/1737929；展示采样不充当目标写收据。期间还有隔离实验和构建争用 CPU，不做吞吐排名。

120 秒轮同样注入 18 秒断库，检查时无过期写，恢复后三目标均 60,013、TTL 差 <1 秒、各一次初始全量、无 FLUSHDB。最终 MySQL 采样为 1680261/1680261、1740292/1740292、1740263/1740249。没有将第三项差 14 字节解释为数据丢失或零积压。

## 复现

仅在空闲的隔离开发机使用。需要完整 Git 历史、未修改的受测版本、已预热依赖与本地 Docker、非 root、JDK 21、Python 3、PyYAML、Playwright 和 Chromium。MySQL 客户端和服务端、Redis 客户端和服务端须来自指定实验目录。脚本只在新建实例使用临时账号，Redis 绑定回环地址，进程实验无 Redis 密码，禁止在多租户或共享网络命名空间运行。不要载入生产配置。下列为分段命令，切换版本使用独立 detached 工作树。命令中的 OUT 为新建空目录。

```bash
# A / D 常规回归。D 的两套 mvn verify 也直接在各模块目录执行过。
mvn -o -B -f redis-ops-sync-contract/pom.xml org.apache.maven.plugins:maven-clean-plugin:3.3.2:clean install
bash scripts/build-platform.sh -o
bash scripts/build-sync-worker.sh -o
(cd redis-ops-frontend && npm ci --offline --cache /workspace/.ops/npm && node --test src/*.test.js && npm run build)
(cd redis-ops-sync-worker && mvn -o -B -pl sync-service -am -Dtest=WorkerIdentityTest -Dworker.identity.loopback.test=true -Dsurefire.failIfNoSpecifiedTests=false test)
L=/workspace/lab
PATH=$L/bin:$PATH python3 scripts/reliability.py --clusters
PATH=$L/redis6/src:$L/bin:$PATH python3 scripts/reliability.py --clusters

# B 隔离 MySQL 快照生成（改写该工作树 latest，勿对现有数据库执行）
node scripts/generate-database-baseline.mjs
# C 生产构建、变异对照、真 Flyway 和权限夹具
python3 scripts/test-release-integrity.py
python3 scripts/m1-release-lab.py
OUT=$(mktemp -d)
MAVEN_ARGS=-o npm_config_offline=true bash scripts/build-release.sh --output-dir "$OUT"
tar xzf "$OUT/redis-ops-0.1.0.tar.gz" -C "$OUT"
export M1_UNPACKED="$OUT/redis-ops"
(cd "$M1_UNPACKED" && sha256sum -c SHA256SUMS && sha256sum app/*.jar redis-ops-platform/sql/latest/redis-governance-init.sql)
sha256sum "$OUT"/*.tar.gz

# 以下在报告版本使用上面的 C 归档，保留导出的 OUT、M1_UNPACKED 和 L
export PATH="$L/bin:$L/mysql/usr/bin:$PATH"
python3 scripts/m1-mode-ui.py "$M1_UNPACKED/frontend"
python3 scripts/cleanup-mode-ui.py "$M1_UNPACKED/frontend"
bash scripts/m1-spool-capacity.sh "$M1_UNPACKED/app/sync-worker.jar"
python3 -B scripts/m1-process-lab.py --seconds 30
python3 -B scripts/m1-process-lab.py --seconds 120
python3 -B scripts/m1-process-lab.py --cluster
python3 -B scripts/m1-process-lab.py --cluster --gap
# PRIOR 指向治理输入 SHA 的独立干净工作树，先完整构建
(cd "$PRIOR" && bash scripts/build-platform.sh -o && bash scripts/build-sync-worker.sh -o)
python3 -B scripts/m1-process-lab.py --prior "$PRIOR"
python3 scripts/check-architecture.py
python3 scripts/worker-sequences.py --check
python3 scripts/check-worker-docs.py --render
git diff --check
```

实验夹具逐轮补充，30 秒首轮尚未加入 MONITOR 和历史清理请求，换槽首轮只有 commandstats；120 秒和 gap 轮加入上述两项。三种拓扑、H6 对照和 MySQL 控制的 Actions 精确命令见 [C workflow](https://github.com/susongyan/redis-ops/blob/9e0454365bf940754d5d63c192cf5fdc6a3b0340/.github/workflows/sync-spool-baseline.yml)，H6 需两份 checkout，不可只对单个候选贴基线标签。

## 升级、回退与未闭环条件

- 夹具版本 `e3ce7382c5e3c04c816e99db7458a19fd0582b92`。治理输入的旧 Platform、Worker 真实构建，旧 Worker 首次在 RunnerFailureBoundaryTest:62 的撤销异常类型断言失败，原工作树未改动、完整重跑通过，首次失败保留为历史风险。旧 JVM 使用隔离 V56 库，确认 Worker 注册，旧 API 省略模式创建 SPOOL 草稿。停旧 Platform 并等待退出，查无有效租约，停旧 Worker 并等待退出，检查 Platform 库会话和两端 Redis 客户端已排空。C 启动时从 b6cdd0d 的外置属性取出已移除项并显式给 false，仍读出三值，旧草稿仍 SPOOL。旧草稿和新建 MEMORY、HYBRID 各经预检、PRESERVE 启动、全量和 INCR 到 11。此为无活跃写的版本切换，不等于旧版有在途写时的排空验证。独立的强杀接管轮均使用 C。
- **发布仍需人工 Review 和独立演练**。没有另一份通过审核且同时兼容三模式、治理 V56 与恢复协议的回退二进制。旧治理版不识别第三值，M1 验证输入不含完整治理，不能回装。冻结新操作、停派单、完成或撤销旧预检，按通道核对游标/backlog、在途写、连接与旧租约，保留清空登记和治理未知账本。全量失败须另行人工授权。所有 Platform、Worker、备用、定时读取和 UI 一起升级后才恢复。不得批量改模式、共享旧目录、复用旧日志或混跑。
- 未验证多物理机、跨机房、真实管理网与 Apollo、所有提交点断电、在途旧连接永久悬挂、真实块设备故障、带旧积压升级、兼容回退。常规测试有 Apollo 加载警告，不能据此确认配置中心接入。未执行 100 GB 全量、持续 50k OPS 或 24 小时长稳态，当前盘不足，单源 H6 校准也未达标。下一轮按[基准模板](../benchmarks/worker/README.md)使用独立源驱动、足够的持久盘与多主机，先校准每主实际输入和计数器宽度，再对同一数据集三轮配对，单列命令放大、落盘、RPO、GC、排空及全量对账。禁止延长带模拟租约的固定探针充当验收。
- 报告提交将文档检查扩展至 ADR 及本报告，495 个相对路径、9 张图通过，083–091 每号唯一。早期两个 020（包前缀和密码长度）在输入中已存在，非此次碰撞，保留原历史。报告与后补脚本未打入 C 归档，最终发布仍需从锁定 SHA 重建并复验哈希。
