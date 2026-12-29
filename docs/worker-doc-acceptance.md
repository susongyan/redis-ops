# Worker 文档验收与维护（整合前历史，数字不适用于 M1）

适用生产基线 09dc4309ae8fb85226eb5ac6d30a7522e195bd62，独立分支 codex/governance-concurrency-lab，目录 /workspace/redis-ops。初始 HEAD 和远端同 SHA，工作区干净。仅更新 Markdown、历史日志数值摘录、SVG 和两个文档脚本。无生产代码、配置、SQL、权限、工作流或 ADR 决策修改。

## 从需求定位改动

|范围|现行入口与重构时同步检查的证据|不受本次验证保障的边界|
|---|---|---|
|新同事上手|[总览](../README.md)、[Worker README](../redis-ops-sync-worker/README.md)、[架构](architecture.md)、[契约](architecture-contract.md) → [九图设计](sync-worker-design.md)|旧方案仅追溯，不能从文档推导权限|
|控制面与 DB|[运行手册](sync-operations-runbook.md)、[实例展示](sync-worker-visibility.md)。复核 SyncController、SyncService、SyncDispatchMapper、WorkerPolicySql，控制 token、epoch、runtime 和目标 fence 分开验证|未在真实多进程或新迁移库验证|
|部署与容量|[交付](deployment-delivery.md)、[部署](sync-worker-deployment.md)、[参数](sync-worker-parameters.md)。对照包内、外置、根 env、Java、Platform 配置、DTO、工厂及 SYNC_LIMITS|未启动实际 Apollo 部署，不证明任一现场生效值|
|全量、增量和恢复|[接管手册](sync-worker-failure-takeover.md)。变更 parser、planner、inbox、spool、writer、cursor 任一项时核对双模式、三类路由、部分确认和恢复游标|未重做真实断电、切主、迁槽或非幂等故障实验|
|观测与容量验收|[指标](sync-worker-metrics.md)、[排障](sync-worker-performance.md)、[历史与模板](benchmarks/worker/README.md)。核对注册、标签、快照、日志、测试替身和独立计数|未实抓 Prometheus、线上日志或验证 SLO。未复跑 Actions、100 GB、持续 50k OPS 或长稳态|
|图和校验|[图源](../scripts/worker-sequences.py)、[检查器](../scripts/check-worker-docs.py)。变更图源后先无参数生成，再检查。静态检查不替代源码审阅|动态注册、拼接名、改写绑定方式时须更新提取器。仅检查本地 Markdown 行内路径，不验证锚点和外站存续|

历史入口在文首标明替代关系。旧 ADR 日期、决定和原始计划未重写。跨槽、旧在途、单机非幂等重发和人工停写仍有风险，任何强化须另行设计评审。

## 可重复检查

Cloud JDK 21.0.8、Python 3.12、PyYAML、Playwright 和 Chromium。文档根命令从仓库根执行。渲染使用内存 SVG，拒绝页面网络请求。省略 --render 可单独运行静态检查，不能计为渲染验收。

```bash
python3 scripts/worker-sequences.py --check
python3 scripts/check-worker-docs.py --render
python3 scripts/check-architecture.py
git diff --cached --check
```

在检查器内存中加入未登记配置和计数器作为负控，验证均被报告，不写回工作树。

```python
import runpy
d = runpy.run_path('scripts/check-worker-docs.py')
d['metrics'].__globals__['JAVA'] += '.counter("sync_probe_only") ${sync.engine.new-probe:1}"'
d['metrics']()
d['configuration']()
assert all(any(name in error for error in d['errors']) for name in ('sync_probe_only', 'new-probe'))
```

Worker 入口复核使用本机缓存和隔离测试夹具。没有指定外部 Redis、MySQL 或生产端点。-Dsurefire.failIfNoSpecifiedTests=false 允许未包含所选类的上游模块，本次另查实际执行类与用例数。

```bash
source /workspace/.ops/env.sh
cd redis-ops-sync-worker
mvn -o -B -s .mvn/settings.xml -pl sync-service -am -Dtest=LeaseGuardTest,TargetCheckpointTest,CursorDecisionTest,ClusterTargetChannelsTest,ClusterWriteWindowTest,EncryptedSpoolTest,NativeSyncRecoveryWorkerTest,SyncFlowMetricsTest,SyncApplyLimitsTest,SourceOffsetWatermarkTest,TargetBatchApplierFailureTest,SyncControlWorkerTest,NativeSyncCoordinatorTest,StandaloneSyncTaskRunnerFactoryTest -Dsurefire.failIfNoSpecifiedTests=false test
mvn -o -s .mvn/settings.xml -pl sync-service -am -Dtest=LeaseGuardTest,TargetCheckpointTest,CursorDecisionTest,ClusterTargetChannelsTest,ClusterWriteWindowTest,EncryptedSpoolTest,NativeSyncRecoveryWorkerTest -Dsurefire.failIfNoSpecifiedTests=false test
mvn -o -B -s .mvn/settings.xml verify
```

|检查|实际结果|
|---|---|
|脚本|包内 49、模板 27、仅 Java 5。模板差异 instance-id、data-dir、lease-seconds、lease-renew-interval-ms、full-apply-pipeline-size。根 env 复查后三项。Platform 检查派单、心跳与 jobs 开关。38 个直接注册名与类型、34 行窗口表均吻合。负控检出两项|
|图与结构|250 处本地路径有效，9 张按源重建一致，XML、设计引用、Chromium 文字外框通过。架构 9 模块 431 Java 源，0 违规|
|14 套件|219 项，218 通过，0 失败，0 错误，1 跳过。StandaloneSyncTaskRunnerFactoryTest.redis5RuntimeVersionGateAdmitsV3ButNotV2 需要 SYNC_TRANSACTION_TEST_REDIS5|
|可靠性手册 7 套件|105 通过，0 跳过|
|完整 Worker verify|BUILD SUCCESS，Spotless 通过。protocol 205/205，service 869 项中 702 通过、167 条件跳过，合计 907 通过，0 失败，0 错误。两次定向测试与此重叠|
|跳过明细|Surefire XML 中 REDIS_SYNC_CLUSTER_IT 30、REDIS_SYNC_IT 42、SYNC_SPOOL_BASELINE 7、worker.identity.loopback.test 1、测试内前提不满足 87（含 Redis、MySQL 隔离夹具）。日志出现测试 Apollo 名称解析失败，不能据此声称真实接入通过|

未运行 Platform、前端构建或在线 API 操作。操作路径按控制器、服务、状态策略与持久层源码核对。性能短测按作业与附件元数据核验，过滤 ZIP 未重新计算摘要。

## 文件清单（相对仓库根）

```text
README.md
docs/architecture-contract.md
docs/architecture.md
docs/benchmarks/worker/51108060186.txt
docs/benchmarks/worker/51109613835.txt
docs/benchmarks/worker/51268947605.txt
docs/benchmarks/worker/51269958775.txt
docs/benchmarks/worker/README.md
docs/cross-idc-sync.md
docs/deployment-delivery.md
docs/images/sync-worker-failure-takeover.svg
docs/images/sync-worker-seq-ack.svg
docs/images/sync-worker-seq-cluster.svg
docs/images/sync-worker-seq-gap.svg
docs/images/sync-worker-seq-loss.svg
docs/images/sync-worker-seq-memory.svg
docs/images/sync-worker-seq-pause.svg
docs/images/sync-worker-seq-spool.svg
docs/images/sync-worker-seq-start.svg
docs/sync-business-key-delivery.md
docs/sync-control-worker-separation.md
docs/sync-design-analysis.md
docs/sync-operations-runbook.md
docs/sync-target-batch-confirmation.md
docs/sync-worker-deployment.md
docs/sync-worker-design.md
docs/sync-worker-failure-takeover.md
docs/sync-worker-lifecycle.md
docs/sync-worker-metrics.md
docs/sync-worker-parameters.md
docs/sync-worker-performance.md
docs/sync-worker-visibility.md
docs/worker-doc-acceptance.md
redis-ops-sync-worker/README.md
scripts/check-worker-docs.py
scripts/worker-sequences.py
```
