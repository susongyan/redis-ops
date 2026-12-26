# 第三阶段清理模式与升级验收

2026-12-26，Codex Cloud redis-ops，独立分支 `codex/governance-concurrency-lab`。工作树起始干净，本地与远端同为 `f2c078d2a352b9d34b11b569b7d2e16deaa0a419`。代码、ADR、测试和隔离脚本候选为 `0d838c01c4281281aa65a8f88cd140ff626a45cf`。后续文档提交不改变运行文件。范围见 [ADR-085](adr/ADR-085-cleanup-mode.md)、[接口与操作](governance-preflight.md)、[上一阶段](governance-dispatch-lab.md)。

## 影响矩阵及验收计划

| 边界 | 变更与风险决策 | 验收信号 |
| --- | --- | --- |
| 领域及 V56 | CleanupGovernanceTask、Mapper、MyBatis 仓库读取 mode 和 acceptedRisk。新旧任务均默认 STRICT，无按名授权。保留旧状态和说明，审批状态单独不能授予写权限。模式不可通过任务更新接口修改，切换需新建，禁止复制审批 | 创建省略模式返回 STRICT。带旧 APPROVED 或 PAUSED 的严格任务、遗留排队任务拒写。携带授权直接改为 STRICT 违反 CHECK。清除授权再改模式不能继续派发 |
| 清理服务 | 没有可验证的业务身份或停写端口。STRICT 允许只读预检，拒绝批准、启动、恢复和直接跳过。KEY_NAME 允许对执行时规则命中的名称执行 UNLINK | 严格预检命中两个键，同值和异值重建后都保留，写适配器零调用。按名正对照确认同值重建、扫描后改值、改 TTL 或异值重建可能删除 |
| 控制器、幂等、审计 | 保持 IdentitySecurity 登录与 CSRF 边界，未新增角色或双人复核。创建、审批、启动和跳过摘要包含输入模式。授权操作要求固定风险标识，审批说明或跳过原因参与摘要。审计记录模式、所接受风险和规则指纹 | 缺失或过时风险、模式冲突、陈旧版本、缺确认、空原因拒绝。同一幂等键改模式或改说明冲突，并发同请求只有一批删除。审批审计查到模式和风险 |
| 调度和数据库 | 入口校验后仍走 D1 事务。执行前验证授权，JdbcGovernanceWriter 在登记和每页预算预占时再核对。预检重置授权，暂停保留已授权范围，失联不重派 | SCAN 后用屏障撤销授权并改成严格模式，不提升版本也不能发出删除。竞争写、暂停、取消、丢回包、游标落库失败、强杀继续覆盖。未知占用不能靠重建同值或当前缺失解除 |
| Redis 边界 | 生产没有新增脚本或回退。TTL 沿用 ADR-083。测试专用 Lua 仅在合成 Hash 中原子比较受信代际、服务端时间与授权期限再 UNLINK | 缺代际、空证明、过期、变代且业务值相同或不同均返回 0，匹配有效代际返回 1。调用方若能重用代际则无法提供保护。夹具不提供生产认证或签发能力 |
| SPA | CleanupGovernancePage、GovernanceTaskDrawer、GovernancePreflightActions、cleanupMode.js 和 api.js 同步更新。显式选择按名，展示同名重建风险、历史审批和未知占用，恢复也重新确认 | Node 客户端验证版本、CSRF 和模式字段。Chromium 在 1440 和 390 宽度进入实际构建的 `#/cleanupGovernance`，验证默认模式、严格与旧审批入口、按名四种提交和页面宽度。拦截全部网络并提供合成 API |
| 配置和兼容 | 不引入环境开关、外部依赖、Redis ACL 扩权或配置中心变更。历史客户端省略模式只能创建严格任务。旧授权请求体不能启动。Flyway V56 与配套前后端一起发布 | 校验空库完整 Flyway 链和另一个带历史数据的分段 SQL 升级。MySQL 8.4.13 上 Flyway 提示其测试支持至 8.1，保留版本风险 |

## 发布闸门

1. 停止所有旧治理入口、提交后回调和执行器，清点实例与在途批次，确认旧进程和连接隔离、Redis 已收命令收尾。单看状态、超时、心跳、空 writer 表或当前 Redis 内容均不能证明排空。无法证明时不得开放写入或混跑。
2. 备份并核对历史运行、审计、授权、任务版本和累计影响。V55 对历史可疑任务按该任务 impactLimit 占用未知量，不创建资产与 DB 级登记。只有排空且完成影响核查才可考虑其他任务。新任务独立预算，禁止用新任务补删历史不确定结果。
3. 在线 V55 的 IN_FLIGHT 或 UNCERTAIN 保留原登记和预算，禁止接管。V56 只加模式、风险字段和约束，不修改这些证据。没有自动解除路径。回退先停写，不能让旧版绕过 V56 后恢复删除。
4. 本次验证隔离子进程、真实丢回包和强杀，以及注入历史行的迁移。未验证真实部署的全量排空、带流量滚动升级或备份还原。人工解除规则、D2 拓扑身份和重审批、D3 匹配语法保持待决策。严格执行需业务方提供可信且不可复用、随每次相关变更更新的代际及审批绑定，或可核验且覆盖全部写者的停写契约。

## 环境与复现

Linux 非 root，工作目录 `/workspace/redis-ops`，Temurin 21.0.8，Maven 3.9.11，合约 0.3.4，Node 24.22.3。重复使用本机工具，不接受外部服务地址。实验启动器仅使用自建回环子进程，校验 Redis PID 和随机空库，合成数据。使用不同目录运行完整 verify 和专项，避免报告覆盖。

```bash
source /workspace/.ops/env.sh
export PATH=/workspace/lab/bin:$PATH
(cd redis-ops-platform && mvn -B spotless:apply)
python3 scripts/check-architecture.py
PATH=/workspace/lab/mysql/usr/bin:$PATH python3 -B scripts/governance-migration-lab.py
PATH=/workspace/lab/redis6/src:$PATH python3 scripts/reliability.py --clusters
python3 scripts/reliability.py --clusters
mkdir -p /workspace/lab/p3-verify
git archive 0d838c0 redis-ops-platform | tar -x -C /workspace/lab/p3-verify
(cd /workspace/lab/p3-verify/redis-ops-platform && nice -n 10 mvn -B verify)
mkdir -p /workspace/lab/ui3
(cd redis-ops-frontend && cp -r src package*.json vite.config.js index.html /workspace/lab/ui3/)
(cd /workspace/lab/ui3 && npm ci && node --test src/*.test.js && npm run build)
python3 scripts/cleanup-mode-ui.py /workspace/lab/ui3/dist
```

## 红绿证据

在基准的 GovernanceSkipApiTest 中仅加一条清理请求断言，登录合成用户，带两个并发头及 `{"reason":"CHG-1","confirmed":true}`，预期 400。最初仅指定 api 模块没有发现测试，未计入。改用 bootstrap 所在模块执行以下命令。

```bash
(cd redis-ops-platform && mvn -B -pl bootstrap -am -Dtest=GovernanceSkipApiTest -Dsurefire.failIfNoSpecifiedTests=false test)
```

```text
GovernanceSkipApiTest.bothEndpointsRequireExplicitConfirmationReasonAndConcurrencyHeaders:26 Status expected:<400> but was:<200>
Tests run: 1, Failures: 1, Errors: 0, Skipped: 0
```

这是服务替身下的接口校验证据。实际写集证据来自真实 MySQL、Redis 和带事务的 MockMvc 专项，使用合成操作人、资产查询和告警替身。独立子 JVM 是治理服务进程。没有启动两台完整 Spring Boot 服务器，未验证真实登录、跨站请求过滤链、外部通知、生产身份或自动选举下的全槽一致性。UI 首轮按按钮完整无障碍名称定位超时，改用可见文本定位带图标的创建按钮后重跑。

## 候选结果

- 同一控制器命令在候选干净副本通过，另验有模式且原确认无效或原因为空仍拒绝。Platform `verify` 共 377 条，334 通过，0 失败，43 条环境条件跳过。三个实验类在常规构建中跳过 4、19、3 个方法，在显式实验中参数展开为 4、29、3 个用例。其余未运行的是 ConsoleClusterReadTest 1、ReplicaScanSmokeTest 2、SyncDispatchMysqlTest 10、SyncTargetFlushConflictMysqlTest 2、SyncWorkerLocationMigrationTest 1 和 SyncFlushStartedEpochMigrationTest 1。
- 架构检查覆盖 9 模块、431 个生产 Java 文件，零违规。前端 npm ci、95 个 Node 测试和构建通过，零测试跳过，构建存在大分块提示。Playwright 的两档宽度均通过。未运行 Sync Worker 全套测试。
- MySQL 8.4.13 空库完整执行并校验 56 个 Flyway 迁移。独立 mysql 客户端按序加载 V1 至 V54，注入历史任务和运行、启动审计，再执行 V55，加入模拟在线未知登记和旧审批后执行 V56。原有 6 行状态、审批、版本、计数和更新时间不变。未知量依次对应新建、仅启动审计、未完成运行、曾记录删除。真实在线丢回包另在专项产生，两个 UNLINK 均已生效，账本为确认 1、未知 1，同值重建一项且另一项缺失时仍阻断清理和 TTL。
- Redis 6.2.14 专项 36 通过、零跳过，Standalone 峰值 1,427,816 字节，命令 13,740，零淘汰与拒连。包含旧版条件 Lua 和无脚本权限拒绝路径。以下摘录只含非敏感断言与计数。

```text
Tests run: 1, Failures: 0, Errors: 0, Skipped: 0
V56 strict without grant=6, preserved V55 UNCERTAIN=1, historical writers=0
V55 historical unknown counts: [0, 6, 7, 8]
width=1440 strict guards=3 explicit name actions=4 errors=0
width=390 strict guards=3 explicit name actions=4 errors=0
lab cleanup=false affected=2 changedTTL=600 businessTTL=3600 rebuiltTTL=600
lab cleanup=true affected=3 changedTTL=-2 businessTTL=-2 rebuiltTTL=-2
lab cleanup=false/false admitted=false/true audits=1
lab cleanup=true/true admitted=false/true audits=1
lab cleanup=false/true admitted=true/false audits=1
lab ledger confirmed/unknown/unaffected=[1, 1, 0]
lab child JVM killed after UNLINK; DB 9 admitted, DB 8 still blocked
lab formerMaster=true slotFields=0 scanOwners=3
lab migrated slot: ASK prefix=1 rejected=1 unsent=1; stale UNLINK MOVED; controls intact
Tests run: 36, Failures: 0, Errors: 0, Skipped: 0
lab redis_version=6.2.14
```

Redis 7.4.12 最终复跑包含撤销授权的屏障测试，取代此前 35 项初跑。两版均在脚本创建的集群进行晋升、旧节点停止与迁槽。严格保护及授权测试走 Standalone，Cluster 测试覆盖适配器和拓扑故障，未覆盖全套模式与切换的笛卡尔组合。

```text
lab child JVM killed after UNLINK; DB 9 admitted, DB 8 still blocked
lab migrated slot: ASK prefix=1 rejected=1 unsent=1; stale UNLINK MOVED; controls intact
Tests run: 36, Failures: 0, Errors: 0, Skipped: 0
lab redis_version=7.4.12
lab used_memory_peak=1899920
lab total_commands_processed=9191
lab evicted_keys=0
lab rejected_connections=0
```
