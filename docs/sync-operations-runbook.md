# Redis 同步服务部署、恢复与验收手册

[设计和时序](sync-worker-design.md) · [部署](sync-worker-deployment.md) · [参数](sync-worker-parameters.md) · [指标](sync-worker-metrics.md) · [故障接管](sync-worker-failure-takeover.md)

## 1. 发布与回滚

冻结新任务与派单，排空旧积压和在途写，核对各通道游标、源 backlog 和已登记清空，停旧领取、执行进程和连接。完成或撤销旧预检。升级所有 Platform、Worker、备用实例、定时读取和前端，核验三值读取与恢复后统一恢复服务。派单不做模式协商。回退也须排空并使用兼容三值和当前恢复协议的版本，禁止混跑、改写历史模式、复用旧日志。 见[三模式和人工启动请求](sync-buffer-api.md)。

1. 仅在专用实验资产上练习。确认源、目标和控制库身份与网络隔离，检查 ACL、目标备份、源复制输出缓冲和 backlog。Platform 负责迁移与派单，Worker 用独立账号读资产、领取作业、维护运行状态与观测。两侧保护相同凭据密钥环。每个 Worker 独占持久目录，SPOOL 默认未加密，按数据分级配置卷与 AES_GCM。
2. 升级先冻结操作，确认旧任务策略、旧 pending、清空登记和历史 MEMORY 数据。排空并停旧执行者，保存证据及 MySQL 备份。执行 Platform 迁移，再启动匹配 Worker 和前端。不要混用新旧派单、命令或缓冲协议。应用回滚需证明 schema、解密、命令与恢复兼容，不能回改已执行迁移。
3. 核对健康端点、[实例页](sync-worker-visibility.md)、心跳、容量、管理网和有效配置。至少一台 Platform 开启 platform.jobs.enabled。区分机器注册、任务指派、控制领取与运行租约。

## 2. 从页面到执行

同步任务页对应 SyncController 的 `/api/v1/sync-tasks`。使用有权限的账号，写请求带 Idempotency-Key。同一意图重试复用键和请求体，新的操作重新读详情取 version 作 If-Match（创建与显式 spool 清理例外）。不要用重试掩盖冲突。以下任务子路径均相对 `/{id}/`。

1. POST 创建，核实方向、目的、DB、过滤、策略、模式、任务限速和容量。初次实验使用隔离空目标和 PRESERVE。GET 详情，确认 CREATED。
2. POST prechecks，可指定 workerInstance 和本轮 resetMode。GET precheck 和 events。核对降级、类型、保留域、磁盘及拓扑。预检可能清理已失效的保留键。失败先解决再检。
3. READY 后 10 分钟报告有效期内 POST start。确认目标隔离和备份，必须提交 writeFenced=true，仍须外部落实停写。PRESERVE 可能覆盖同名、遗留旧键。FLUSH 须显式授权，可能逐主部分成功。检查 STARTING、FULL_SYNCING 和增量状态，GET runtime、channels、full-progress、metrics 与 events 核对各源。
4. PUT limits 后核对 SYNC_LIMITS 与各主实际速率。POST pause 等待 PAUSED，核对原 runner 与源缓冲。POST resume 不能授权清库。旧 restart-full 拒绝执行。已有轮次重做必须重新预检、显式使用同一策略并在 START 输入 confirmTaskNo。
5. 停写、校验各源尾和目标后才考虑切流。POST finish 只排空已接收内容，POST cancel 无排空保证。终态保留证据，确认不再需要恢复后才考虑 POST spool-cleanup。不要删除目标游标来触发重做。

## 3. 故障处置

GC、断库、目标切主、业务或游标丢回复见[接管手册](sync-worker-failure-takeover.md)。源切换检查每通道 CONTINUE。盘用量 70% 为建议告警，通道 90% 读取高水按分配预算计算，事务边界可能延后停读。后台仍可刷盘和 ACK 安全位置。检查源输出缓冲、磁盘硬限和已确认段回收，禁止在线删除文件。MEMORY 慢目标先查源积压。遇到不可证的非幂等重放风险，隔离并对账。

## 4. 上线前验收

Java、格式与前端：

```bash
mvn -f redis-ops-sync-contract/pom.xml clean install
mvn -f redis-ops-platform/pom.xml clean verify
mvn -f redis-ops-sync-worker/pom.xml clean verify
cd redis-ops-frontend && npm ci && node --test src/*.test.js && npm run build
```

Redis 版本矩阵：

```bash
./scripts/sync-version-matrix.sh
```

Cluster 三种拓扑转换：

```bash
./scripts/sync-cluster-it.sh
```

该脚本启动两套三主节点 Cluster 和一套双 Standalone 测试环境，验证
Cluster→Cluster、Standalone→Cluster、Cluster→Standalone 的全量与增量；同时覆盖跨 Slot
安全命令拆分、暂停恢复和新 generation 从目标 cursor/checkpoint 接管。

必须另行完成：

- Sentinel 旧主降级、新主提升和 PSYNC 续传演练。
- Cluster 多版本、master failover 和在线 reshard 的失败关闭/恢复演练。
- Worker 在业务发送后、回复后游标 CAS 前、CAS 回复丢失、事务 EXEC 后与 spool fsync 后的崩溃注入。
- MySQL 中断超过租约安全窗口、磁盘满和双 Worker 竞争。
- 100 GB 全量与持续 5 万 ops/s 基准；记录吞吐、RPO、ETA、CPU、GC 和 spool 趋势，按[基准模板](benchmarks/worker/README.md)归档。
- 正向同步、外部流量切换、反向全量的完整主备演练。

任何验收失败都不得通过手工改任务状态、删除平台保留 Key 或跳过目标清空确认来继续。
