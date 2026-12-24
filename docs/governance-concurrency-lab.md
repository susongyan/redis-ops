# TTL 治理与清理并发实验

## 版本与复现

- Codex Cloud 保存环境 redis-ops，Linux x86_64，非 root，工作目录 `/workspace/redis-ops`。远端 susongyan/redis-ops 的 `codex/redis-ops-reliability` 与起始 HEAD 都是 `28832948468e80d2c98863fb058701ec3946b734`，工作树干净。候选代码 `50f828d457b1c69fb1cd4388fe4699828624635b`，独立分支 `codex/governance-concurrency-lab`。
- Maven 3.9.11 实际使用 Temurin 21.0.8。保存环境原有合约为 0.3.2，用当前源码构建 0.3.4。通过环境的构建代理预热 Eclipse 4.33 后完整 install。实验脚本剔除代理和外部服务配置，Maven 离线。
- 用 `docker create --network none` 和 `docker export` 提取本地 redis:7.4-alpine 和 mysql:8.4 镜像的程序与库，没有启动容器。Redis 7.4.12，MySQL 8.4.13。PATH 中的包装脚本只指定提取目录内的加载器、库、MySQL basedir 和 Maven 本地仓库。实验资源由仓库脚本独立创建和回收。无生产连接、系统服务、外部通知或全库清空。
- 保持 [可靠性实验](reliability.md) 的回环地址、随机口令、进程 PID 检查、临时空库和资源边界。新增的第二组主从也由启动器验证归属，Java 再校验 PID。仅使用合成身份和数据。MySQL 增加加载 V2 以使用真实幂等表，未执行完整迁移链。

以下命令在仓库根依次运行，需事先使 JDK 21、Maven、Redis 和 MySQL 二进制在 PATH 中可用。保存环境的构建缓存位于 `/workspace/.ops/m2`，实验使用 `JAVA_HOME=/workspace/.ops/jdk PATH=/workspace/lab/bin:$PATH`。前端在未改动的基准源码独立副本执行。

```bash
git ls-remote origin refs/heads/codex/redis-ops-reliability
git rev-parse HEAD
mvn -v
(cd redis-ops-sync-contract && mvn -B install)
python3 scripts/check-architecture.py
(cd redis-ops-platform && mvn -B spotless:apply)
(cd redis-ops-platform && mvn -o -B -s .mvn/settings.xml -pl infrastructure -am -Dtest=CleanupReplayTest -Dsurefire.failIfNoSpecifiedTests=false test)
python3 scripts/reliability.py --clusters
(cd redis-ops-platform && mvn -B verify)
(cd redis-ops-frontend && npm ci && npm run build)
```

定向 Maven 命令中的参数允许依赖模块没有指定类。核对 infrastructure 的实际非零执行数；实验脚本删除旧报告并拒绝任何实验跳过。复现旧实现可在独立基准副本只应用候选的测试和脚本，单测保留 `partialUnlinkMustNotDeleteAReplacementOnRetry` 一项，新增拓扑单测调用的是候选可见的解析方法。以下保留脱敏的原始输出片段。

## 两项修复

### 清理部分失败时重复发送 UNLINK

`LettuceRedisValidationAdapter.unlinkEndpointBatch` 遇到瞬态错误会重发整个节点的流水线。用 Mockito 让首项成功返回 1，第二项抛出 TRYAGAIN。基准生产代码的定向用例失败，首项成功结果被消费两次。

```text
successful prefix must not be replayed ==> expected: <1> but was: <2>
Tests run: 1, Failures: 1, Errors: 0, Skipped: 0
```

这是对客户端重放的单测，未模拟两次真实网络删除。若业务在中间重建同名键，重发可能再删一次。候选将单项和批量清理统一为一次发送，用单独的 Lettuce 客户端关闭自动重连，异常上抛。断言仅一次 flush、一次成功回复、错误传播且不自动重连。读取和 TTL 客户端行为不变。代价是瞬态错误可能直接导致任务失败。人工核对实际写集后按既有流程重新预检审批，不能依据数据库计数自动补删。

### 主从切换后仍接受旧游标

先在另一分片真实提升副本并停旧主，再对仍有副本的主节点写 32 个合成键，获取非零游标，扫描并设置一项业务 TTL。执行正常 CLUSTER FAILOVER，种子节点看到新主时立即核对原分片。旧解析器只检查 master 和 fail 标志。修复前的真实集群失败片段如下。

```text
promotionBetweenScanAndApplyInvalidatesCursorAndPreservesBusinessExpiry
Expected java.lang.IllegalStateException to be thrown, but nothing was thrown.
routesAcrossThreePrimariesAfterPromotionAndDoesNotTouchOtherCluster
expected: <3> but was: <4>
```

候选仅将持有数值槽或槽区间的健康主节点列为扫描分片，无可识别槽主时报错。单测固定旧主仍标 master 且已无槽的输入。真实实验要求旧分片拒绝续扫，禁止把游标迁到新主，独立调用条件写与清理核对新路由。未证明旧游标曾被发送到新主。过滤也作用于该适配器的集群计数和扫描，共享调用方需要留意无槽节点不再计入。迁入标记不代表拥有槽，未验证迁槽期间扫描完整性。

## 并发证据与待决策项

`TtlGovernanceLabTest` 用两个独立 MySQL 事务在 start 返回、提交前会合，提交后两个本地工作线程在同键写入前再会合。两次真实预检与审批、两个任务版本从 3 到 4、两条启动审计、每个任务各一条正式运行。单机实验中 false 表示 TTL，true 表示清理。

```text
lab cleanup=false/false approved=3/3 starts=2 affected=0/1
lab cleanup=true/true approved=3/3 starts=2 affected=0/1
lab cleanup=false/true approved=3/3 starts=2 affected=1/1
lab cleanup=false/true approved=3/3 starts=2 affected=0/1
lab cleanup=false affected=2 changedTTL=600 businessTTL=3599 rebuiltTTL=600
lab cleanup=true affected=3 changedTTL=-2 businessTTL=-2 rebuiltTTL=-2
```

- **D1** 两类服务分别查忙，两个事务能同时通过。同类同键只一次生效；混合任务两种顺序均观察到，最终键缺失。需确认同资产、DB、类型和阶段的互斥范围。没有改准入策略。
- **D4** 写入屏障处于正式扫描之后。TTL 保留业务设置的有效期，改值和重建后仍无 TTL 的键均获得 600 秒，内容保留。清理删除改值、已有业务 TTL 和同名重建三项。已消失项不计入生效，范围外键不变。需确认是否引入业务版本身份和跨运行预算。未将同名重建的现状规定为永久验收标准。
- **D2** 需确认拓扑变化后是否重做审批。切换实验不批准更换资产或数据集。
- **故障恢复** 清理任务真实 UNLINK 后用 MySQL 触发器拒绝写入游标，实际删除 1，记录 0，状态 FAILED。重建数据后重建服务、巡检、重放旧执行、无新审批启动均未再删除。TTL 的已有用例覆盖游标写失败、排队取消、暂停后原运行续扫 2400 项，以及注入过期心跳后巡检两次并拒绝旧投递。治理失联按失败处理，无自动接管续写。

## 执行结果

| 检查 | 结果 |
| --- | --- |
| 基准 `--clusters` | 11 项通过，零跳过。首次启动需修正 Maven 使用的 JDK 和本地合约缓存 |
| 候选 `--clusters` | 21 项通过，0 失败、0 错误、0 跳过。单机适配器 3，治理与控制器 16，集群 2。Standalone 峰值 1,781,856 字节，命令 8,162，淘汰和拒连均为 0 |
| 集群切换实测 | `lab formerMaster=true slotFields=0 scanOwners=3`。保留业务过期时间，另一项获得 TTL，再一项 UNLINK 成功，对照集群 32 项仍存在且无 TTL。原有双集群 64 项断言也通过 |
| 请求入口 | MockMvc POST 两类 `/api/v1/{type}-governance-tasks/{id}/start`，显式事务包裹控制器，真实 MyBatis 幂等服务。相同 If-Match 和 Idempotency-Key 重放后仅一次启动审计、预检和执行各一条，重建键保留且无过期时间。清理在队列中暂停、释放旧执行和恢复后只删一次 |
| Platform verify | 首轮在修改测试后触发 Spotless 格式错误，重新 apply 并完整复跑成功。367 个报告条目，333 通过，34 条件跳过，零失败。含上述两个适配器单测。17 个跳过条目属于实验类，参数化方法在整类禁用时仅计一次，单独启动实验展开为 21 项。其余 17 项为 Replica、Console 和 Sync MySQL 夹具，未运行 |
| 构建 | 合约 install 12 项通过。架构检查 9 模块、429 个生产 Java 文件、零违规。Node 24.22.3、npm 11.19.1 的前端构建通过，存在大块提示 |

未验证浏览器、真实登录和网络 HTTP 服务、两个 JVM 之间的事务竞争、JVM 强杀和自动故障选举、命令在途 MOVED/ASK、迁槽、清理回复丢失后的真实 TCP 重连、跨运行累计删除上限、Redis 6、完整 Flyway 链。单测的 TRYAGAIN 与真实 SQL 失败和 Redis 主从切换分开统计。未运行独立 Sync Worker 套件，没有改变同步、表结构、权限、审批和限速逻辑。回滚代码不能撤回已删除的数据或已设置的 TTL。
