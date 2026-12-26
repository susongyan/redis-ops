# 治理写入并发与未知影响验收

2026-12-26，独立分支 `codex/governance-concurrency-lab`。适用 [ADR-084](adr/ADR-084-governance-writer.md)，[上一阶段](governance-concurrency-lab.md) 的并发双准入现象仅作为基准证据。没有修改 main 或基准分支，没有合并。

| 版本 | SHA |
| --- | --- |
| 本地干净 checkout 和 git ls-remote 核对的输入 | `9917e10775cad3c94c271163af1fcd0bd788a8ac` |
| 实现及专项测试 | `4e17ec82dd8ed5cf33d8ec8cc8889929c7a244a0` |
| 候选，另拆分一个 Mockito 只读准入单测，生产和专项代码不变 | `133fb62efd0714c90df98e3454a6ae8b91221e79` |

## 执行环境

Codex Cloud redis-ops，Linux x86_64，非 root，工作目录 `/workspace/redis-ops`。JDK 21.0.8、Maven 3.9.11、当前合约 0.3.4。重复使用本机工具目录，沿用上一阶段隔离启动器。临时 Standalone、A 三主三从、B 三主和 MySQL 8.4.13 每次重新创建。回环地址、认证、子进程 PID、空库校验和 noeviction 保护不变。MySQL 使用 V1、V2、V21、V22、V33、V42、V55 和 V32 的审计列，仅覆盖治理所需结构。未配置生产地址、资产发现、通知、配置中心或外部数据库。

Redis 7.4.12 取自原本地镜像。Redis 6.2.14 使用 GitHub redis/redis 标签源包，归档 SHA-256 为 `23ae46360514b25fa596ac2b3140ccb93282c2a16fe5f6d8a4d3e833610d66ac`。本次使用 libc，未使用构建失败的 jemalloc 版本。命令如下，工具目录为该 Cloud 工作区路径。

```bash
git status -sb
git rev-parse HEAD
git ls-remote origin refs/heads/codex/governance-concurrency-lab
source /workspace/.ops/env.sh
mvn -v
curl -fsSL https://codeload.github.com/redis/redis/tar.gz/refs/tags/6.2.14 -o /workspace/lab/redis6.tar.gz
mkdir -p /workspace/lab/redis6
tar -xf /workspace/lab/redis6.tar.gz --strip-components=1 -C /workspace/lab/redis6
(cd /workspace/lab/redis6 && make -j2 MALLOC=libc redis-server && make -j2 MALLOC=libc redis-cli)
(cd redis-ops-platform && mvn -B spotless:apply)
python3 scripts/check-architecture.py
PATH=/workspace/lab/bin:$PATH python3 scripts/reliability.py --clusters
PATH=/workspace/lab/redis6/src:/workspace/lab/bin:$PATH python3 scripts/reliability.py --clusters
(cd redis-ops-platform && mvn -B verify)
(cd redis-ops-frontend && npm ci && npm run build)
(cd redis-ops-sync-worker && mvn -o -B -s .mvn/settings.xml -pl sync-service -am \
  -Dtest=LeaseGuardTest,TargetCheckpointTest,CursorDecisionTest,ClusterTargetChannelsTest,ClusterWriteWindowTest,EncryptedSpoolTest,NativeSyncRecoveryWorkerTest \
  -Dsurefire.failIfNoSpecifiedTests=false test)
```

Platform verify 在 `git archive 133fb62 redis-ops-platform` 解出的独立目录执行，避免覆盖实验报告。前端使用未变更的基准源码独立副本。专项 Maven 离线，启动器要求每类报告新生成、非空、零错误、零失败、零跳过。以下仅保留不含敏感信息的输出。

## 基准复现和候选断言

基准只替换 `TtlGovernanceLabTest.concurrentRequestsShareOneCandidate` 及其参数注解为候选版本，保留基准构造器、生产代码与数据库。执行 `PATH=/workspace/lab/bin:$PATH python3 scripts/reliability.py`。两个独立事务同时进入 start，冻结工作队列直到两次请求都返回，排除第一项提前完成的干扰。false 是 TTL，true 是清理。原始结果如下。

```text
lab cleanup=false/false admitted=true/true audits=2
lab cleanup=true/true admitted=true/true audits=2
lab cleanup=false/true admitted=true/true audits=2
Tests run: 19, Failures: 3, Errors: 0, Skipped: 0
```

候选逐项核实恰好一个准入、一个忙错误、一条启动审计。获准任务版本递增一次，运行记录只包含预检及正式执行，Redis 实际影响一项。独立 DB、并行只读预检、显式确认跳过均有允许路径作为对照。只读预检不授予执行权。启动和恢复复用 start，显式跳过保留原因、确认、请求版本、幂等和审计。

| 层级 | 注入与断言 |
| --- | --- |
| 单测 | 模拟首项成功和第二项 TRYAGAIN，只有一次 flush，保留 1 确认、1 明确无影响、0 未知。验证禁用自动重连、预检不占登记、两类写冲突不派发和旧命令拒绝 |
| 接口 | MockMvc 通过两类 start 和 skip-dry-run-and-start，真实 MyBatis 幂等表、事务及执行器。相同请求重放前重建键，启动审计不增加，重建键仍存在且无 TTL。清理详情 GET 校验累计影响字段 |
| 页边界 | 正式扫描后、派发前暂停，两个写端口调用均为零。页已预留时暂停或取消，过期心跳和旧执行投递不能释放写权，普通和跳过入口均受阻。收到完整回复并退出后，另一写者才能进入 |
| 失联 | 两个独立 JVM 运行真实 Platform 治理服务、LocalJobRunner、MyBatis、Redis 适配器。子进程在 UNLINK 得到回复后、结算前冻结。父进程确认键缺失及预留存在，另一 DB 可写，同 DB 可预检但不能写。仅强杀该子进程，注入 11 分钟陈旧心跳、巡检两次、重放旧命令，同 DB 仍被阻断。另测在线旧线程迟到回复不覆盖 FAILED |
| 真实 TCP 丢回复 | 回环代理观察 Redis 返回两次删除成功，仅转发首个整数回复，随后关闭输出。Redis 两键均消失，新数据库连接读到 1 确认、1 未知；状态 UNCERTAIN，重建后旧投递不得删除，竞争写者不能接管 |
| 真实 MySQL 失败 | 数据库触发器拒绝写游标。清理 Redis 实删 1、运行摘要 0、累计确认 1。服务重建、巡检、重新预检审批仍拒绝突破 impactLimit=1。TTL 保留业务过期时间，不回滚已有 TTL |
| 真实 Cluster | 提升副本并停旧主、另一分片扫描后再次切换。旧游标拒绝。对隔离 A 执行 SETSLOT 和 MIGRATE，UNLINK 同组成功前缀 1、ASK 拒绝 1、后组未发送 1，TTL 不追随 ASK，旧主直连 UNLINK 收到 MOVED。新主上业务 TTL 保留，B 的同名对照不变 |

## 账本、升级与人工核查

清理详情 `GET /api/v1/cleanup-governance-tasks/{id}` 的 `data.impact` 是任务累计值。confirmed 为确认删除，unaffected 为确定无影响（包括缺失、明确拒绝及未发送），unsent 是其中未发送的子集，unknown 包括已预留未结算项。不能重复加算 unsent。配额约束是 confirmed + unknown 不超过 impactLimit。按任务 ID 跨恢复和重新审批保留，另建任务不共享累计预算。运行摘要和游标不是删除凭证。

V55 使用数据库唯一键和短事务，不持有跨 Redis I/O 的行锁。升级必须先停止旧写者并排空连接，禁止混跑。旧任务存在正式启动审计、已删记录或运行中的清理批次时按整个上限预留，需核实历史数据。迁移缺失、事务不可用、账本结算失败均不能授权新写。回滚程序无法恢复已删数据或撤回 TTL。

异常退出可能留下 QUEUED、ACTIVE 或 IN_FLIGHT；已知部分未确认则为 UNCERTAIN。无超时抢占或自动重发。先隔离旧进程与连接、确认无在途执行，按资产、DB、类型、任务和版本核对登记、任务、审计、实际 Redis 变化及预算。无法证明时保持阻断。人工处置需另行授权并记录证据，不提供自动解锁或清零操作。清理重新执行仍需预检审批。未结算的 TTL 请求也会阻断同 DB 写者，包括可能在发出写命令之前发生的连接错误。

## 候选原始结果与边界

下列为 Redis 7 的输出片段，获准方受调度影响，互斥断言不依赖某一方获胜。

```text
lab cleanup=false/false admitted=true/false audits=1
lab cleanup=true/true admitted=true/false audits=1
lab cleanup=false/true admitted=true/false audits=1
lab child JVM killed after UNLINK; DB 9 admitted, DB 8 still blocked
lab ledger confirmed/unknown/unaffected=[1, 1, 0]
lab formerMaster=true slotFields=0 scanOwners=3
lab migrated slot: ASK prefix=1 rejected=1 unsent=1; stale UNLINK MOVED; controls intact
lab cleanup=false affected=2 changedTTL=600 businessTTL=3600 rebuiltTTL=600
lab cleanup=true affected=3 changedTTL=-2 businessTTL=-2 rebuiltTTL=-2
Tests run: 32, Failures: 0, Errors: 0, Skipped: 0
```

- 清理仍可能删除扫描后改值、改 TTL 或同名重建的键。当前实现沿用既有匹配语义，不代表已批准其作为长期默认策略。严格绑定需要可原子检查的业务身份或受控停写，普通 Redis 的名称、摘要和 TTL 无法排除同名同值重建。需确认是否要求严格绑定，以及是否保留 ADR-027 显式跳过。未增加静默降级或新删除模式。
- D2 关于资产身份变化、何时重新审批仍待确认。迁槽测试在命令边界产生 ASK 和 MOVED，未覆盖任意在途网络分区、完整槽扫描的一致性或非计划自动选举。未运行完整生产配置的两台 Spring Boot 服务器、浏览器登录、真实通知、全量 Flyway 升级和历史数据回滚。子 JVM 使用真实治理服务和独立数据库连接，资产、告警及调度屏障由夹具提供。没有扩大到 Console、Sync 跨领域写互斥。
- 排错过程保留原断言。暂停与取消的初版屏障也拦住了验证释放后的 TTL 请求，修正测试拦截范围再跑。首轮 verify 中冲突单测重复初始化 Mockito，拆成独立的拒绝写入和只读准入用例后重新跑完整 verify。没有通过跳过用例获取成功。

### 验证清单

| 检查 | 实际结果 |
| --- | --- |
| Redis 7.4.12 + MySQL 8.4.13，4e17ec8 的生产与实验文件 | 32 通过、零跳过，Standalone 峰值 1,771,216 字节，命令 8,881，淘汰和拒连均为 0 |
| V55 历史回填，独立脚本 `073dcd9d1f6476562baca6529081b9766a054624` | 执行 `PATH=/workspace/lab/mysql/usr/bin:/workspace/lab/bin:$PATH python3 -B scripts/governance-migration-lab.py`，原始输出 `V55 historical unknown counts: [0, 6, 7, 8]`。分别为新建、仅有启动审计、未完成运行和存在已删除记录 |
| Platform verify，133fb62 | 374 个报告条目中 334 通过、40 条件跳过，0 失败。其中 23 条是 3 个未开启的 lab 类按方法统计，显式实验参数展开为 32 项。另 17 条为 Console、Replica 和 Sync MySQL 夹具，未运行 |
| 架构与前端 | 9 模块、431 个生产 Java 文件、0 违规。前端 npm ci 和 build 成功，存在大分块提示 |
| Redis 6.2.14 + MySQL 8.4.13，133fb62 | 32 通过、零跳过，Standalone 峰值 1,426,648 字节，命令 13,597，淘汰和拒连均为 0。旧版 Lua 可用时按条件填充，无 EVAL 权限时拒绝，未回退为无条件写 |
| Sync Worker 定向回归 | 7 个套件、105 通过、零跳过。未运行完整 Worker 构建 |
