# Redis 同步服务部署、恢复与验收手册

## 1. 部署边界

Platform 与 Sync Service 分别运行。两者共享 MySQL，但使用不同数据库账号：

- Platform：业务表、控制命令和审计读写。
- Sync Service：资产和集群秘密只读；同步 runtime、channel、metric、event 和控制 Job 读写。

每个 Sync Service 使用独占、可写且受保护的 `SYNC_ENGINE_DATA_DIR`。`REDIS_OPS_CREDENTIAL_KEYS` 在 Platform 与
Sync Service 中使用同一密钥环，首个 Key 是当前写入 Key；不得写入镜像、仓库或日志。

上线前至少设置：

```text
SYNC_ENGINE_DATA_DIR=/var/lib/redis-ops-sync
SYNC_ENGINE_MAX_CONCURRENT_TASKS=2
SYNC_ENGINE_LEASE_RENEW_INTERVAL_MS=5000
SYNC_ENGINE_METRIC_INTERVAL_MS=1000
SYNC_ENGINE_SPOOL_ENCRYPTION=NONE
REDIS_OPS_CREDENTIAL_KEYS=v2:<base64-32-byte>,v1:<base64-32-byte>
```

`NONE` 是 Worker 默认值，落盘文件可能包含明文数据。按数据保护要求设置 `AES_GCM` 和有效密钥环。预检通过只说明满足基本运行条件，仍须估算并发通道、快照和积压的总占用。

| 模式 | 运行期磁盘占用 | 关注点 |
| --- | --- | --- |
| SPOOL（默认） | 快照和增量分段 | 导入时可提前接收增量。快照不能用于故障后重放 |
| MEMORY | 不写 Spool | 目标写入速度直接影响源端接收 |
| HYBRID | 增量分段 | 目标确认全量后才开始接收增量，导入期间需监控源端输出积压 |

## 2. 发布与回滚

业务过滤与 v2 / v3 策略升级另须遵守[交付说明](sync-business-key-delivery.md)：先 Worker，
再 Platform，最后前端；旧任务策略不变。存在 `pending-batch-v2` 时禁止直接降级或自动重放。

1. 备份 MySQL 并核对 Flyway 版本。M1 复用 V50 的模式列，不修改历史迁移。
2. 保持所有 Platform 实例的 `SYNC_HYBRID_ENABLED=false`。暂停新派单，核对待清空轮次及遗留控制作业，确认全量已完成或已明确失败。
3. 先排空旧队列，核实目标游标、未决写入和源端历史。仍依赖旧文件的任务留在兼容版本处理。停止旧 Worker 领取并确认旧实例退出，禁止新旧版本共用数据目录。
4. 启动新版 Worker 前按[授权模板](../redis-ops-platform/sql/10-worker-grants.sql.template)补充并核验 `sync_channel_checkpoint` 的 `SELECT`、`sync_task_event` 的列级 `SELECT (task_id, created_at, from_status, to_status)` 和 `sync_precheck_report` 的列级 `SELECT (task_id, id, status, valid_until)`。无需增加写入、删除或读取事件正文的权限。
5. 部署能识别三种模式与新恢复语义的全部 Worker、Platform 和备用进程。检查 `/actuator/health/readiness`、运行租约、目标 Fence、任务事件和混合模式列表。
6. 在隔离环境验证同机和跨机接管、暂停及人工重启。通过后在全部 Platform 实例开启 `SYNC_HYBRID_ENABLED=true`，确认 `GET /api/v1/sync-buffer-modes` 包含 HYBRID 再开放前端。

回退先关闭新增 HYBRID 的入口、停派并排空新队列。已有任务保留原模式。回退版本必须能读取所有存量模式、保留清空登记和人工授权保护，不得将运行期队列作为恢复日志。数据库迁移只允许向前修复。详见[升级和回滚](sync-worker-deployment.md#5-升级和回滚)。

## 3. 故障处置

### Worker 崩溃或长时间 GC

人工恢复时，若新执行者在申请租约前无法完成拓扑或连接检查，当前派单可报告 `BLOCKED_RESUME_PRECHECK`。核对源、目标连接和 Worker 本地存储后可再次恢复。此时保留目标游标，禁止清库。恢复连接刚建立时，即使本地队列为空，也要等新源端水位证明已追平后才报告 `CAUGHT_UP`。

增量阶段出现 `BLOCKED_RPO_UPDATE` 表示 Worker 无法更新任务的 RPO。检查控制库连接、锁等待和更新权限。阻塞保留目标游标，修复后按增量恢复流程重新核对水位。若控制库持续不可写，以任务租约和目标游标为准，不能依据旧 RPO 判断已追平。

- 不手工修改 `lease_owner` 或 `fencing_generation`。
- 等待旧运行租约释放或自然到期。包内默认租期 60 秒、每 10 秒续租，按实际部署值核对。新执行者取得更高 generation 并发布目标 Fence。
- 同机与跨机均按原通道核对目标 checkpoint 的轮次、复制 ID、源 DB 与最后确认字节 C，检查在途结果。仅从 C + 1 请求源增量，不读取旧 RDB 或拼接旧队列。
- 缺少有效基准或 backlog 不足时进入 `BLOCKED_REQUIRES_FULL_RESYNC`。Cluster 源在导入前记录全部原通道及槽集合。缺少本轮清单、通道不全或源槽集冲突按 `BLOCKED_CLUSTER_TOPOLOGY_CHANGED` 处理。普通 RESUME 不能授权全量。

### 暂停、恢复与人工新轮次

- 所有通道进入增量后暂停会断开源连接、停止 ACK 并核对在途写和延迟游标。暂停期间不自动重连。恢复时依赖源端保留的复制历史，整任务恢复必须等待全部通道通过校验并返回 `CONTINUE`。
- 还有全量未完成时，只允许原执行者和会话有效时原地暂停并继续。出现 `BLOCKED_PAUSE_UNCONFIRMED` 先核对旧实例、目标写入结果、租约与 Fence。
- 全量失败后，即使有完整快照也不得自动重做。核对目标残值、同名对象和未决清空结果，选择本轮 `PRESERVE` 或 `FLUSH` 后重新预检。进入 `READY` 后，在预检通过的 10 分钟有效期内确认目标业务写入已隔离，准确输入任务号，按预检时的策略调用 START。变更策略需重新预检。
- 保留模式不清理业务残值。清空目标 DB 需另行授权。禁止通过作业重投、直接 `restart-full` 或删除 checkpoint 强行恢复。详见[接口与确认流程](sync-buffer-api.md)。

### MySQL 中断

- Worker 到达本地租约安全截止时间后停止源读取、ACK 和目标写入。
- MySQL 恢复后先检查 runtime、目标 fence 和 checkpoint，再允许自动接管。
- 不通过延长 JVM 本地超时绕过控制面。

### Spool 磁盘告警

- 对照 `SYNC_LIMITS` 中通道额度与高水位、`SYNC_SPOOL` 中实际用量，以及源端输出积压和目标吞吐。Cluster 按源通道均分额度，每通道至少一段。额外检查旧目录占用和磁盘剩余空间。
- 事务外达到通道额度 90% 时暂停接收。增量 ACK 受完整接收位置和目标连续确认游标的较小值限制。仅目标暂时断联时，原复制会话、租约与队列仍有效才可继续缓冲。
- 若日志出现 `retiring incomplete incremental spool`，检查是否有外部清理、目录异常或存储故障。运行时发现缺段后会停止交付这一批，核对在途写与目标游标，隔离旧队列。仅在历史校验通过、源端接受续传时恢复，详见 [ADR-088](adr/ADR-088-sync-recovery-continuity.md)。
- 磁盘满、刷盘失败、GCM 或 CRC 校验失败时停止并保留诊断信息。禁止删除目标元数据或旧文件强行续跑。

### 源端切主

- 无论目标是否为 Cluster，Sentinel 源约每 3 秒查主，Cluster 源约每 5 秒查完整槽表。旧连接持续可读时仍会检查。周期不保证发现时限，查询故障不能证明已切主。Standalone 只重连配置地址，不自动搜索其他副本。
- 先查源角色、地址、槽集和任务事件。Sentinel 地址变化可查看 `SOURCE_MASTER_CHANGED`。原槽集改变或无法确认通道身份时停止。核实新主当前复制 ID，或上一复制 ID 及 `second_repl_offset`，并检查 backlog 覆盖 C + 1。旧主仍可达时也可能出现历史分叉。
- 目标端重连后核验目标 Fence、checkpoint 和在途写结果。不能用 MySQL offset 或本地队列尾猜测提交结果。Worker 不发起选主或切换业务流量。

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

**已验证的本机 Sentinel 测试**。以下命令仅在隔离测试机运行。测试通过 `REDIS_SERVER` 指定的 Redis 7.4.2 可执行文件启动源主从、目标和单 Sentinel，在临时目录及随机回环端口运行，核验子进程 PID 后仅写合成数据，结束时停止子进程。测试会在临时源发起 Sentinel 提升，勿连接生产实例。

```bash
cd redis-ops-sync-worker
REDIS_SERVER="$(command -v redis-server)" REDIS_SYNC_SENTINEL_IT=true \
  mvn -pl sync-service -am -Dtest=SyncSentinelFailoverIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false test
```

旧主写入临时隔离、仍可达且历史连续时，HYBRID 能续接新主持续写入，目标轮次和 generation 不变，没有新增 RESTORE。暂停后切主且原位点超出 backlog 时，任务阻塞并保留目标游标。该测试使用真实 Redis、模拟控制面，未覆盖所有部署拓扑。

必须另行完成的验收包括以下场景。

- 多 Sentinel、多副本、旧主降级和目标端切主演练。
- Cluster 多版本、master failover 和在线 reshard 的失败关闭/恢复演练。
- Worker 在 `WATCH` 后、`EXEC` 后、spool fsync 后的崩溃注入。
- MySQL 中断超过租约安全窗口、磁盘满和双 Worker 竞争。
- 100 GB 全量与持续 5 万 ops/s 基准；记录吞吐、RPO、ETA、CPU、GC 和 spool 趋势。
- 正向同步、外部流量切换、反向全量的完整主备演练。

任何验收失败都不得通过手工改任务状态、删除平台保留 Key 或跳过目标清空确认来继续。
