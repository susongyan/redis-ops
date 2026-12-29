# Sync Worker 构建、部署与扩容

[现行设计与九张时序图](sync-worker-design.md) · [参数](sync-worker-parameters.md) · [指标](sync-worker-metrics.md) · [运行手册](sync-operations-runbook.md)

任务对应的执行实例、机器 IP 与租约状态见 [Worker 状态展示及配置](sync-worker-visibility.md)。

独立测试/生产部署以 [部署交付入口](deployment-delivery.md) 为主，配置模板在
[Worker deploy/config](../redis-ops-sync-worker/deploy/config/application.yml.example)。
以下合并包和 redis-opsctl 是兼容入口，不代表 Worker 构建依赖 Platform。

Sync Worker 是 `sync-service` 生成的独立 Java 进程。它通过共享 MySQL 领取同步
定向控制命令、维护租约和运行状态。SPOOL 在本机落盘，默认 NONE，可选 AES_GCM。MEMORY 直接流式处理。数据面不依赖 Platform HTTP。

## 1. 构建和安装

需要合并发布包时使用以下兼容入口；独立 Worker 在自身目录运行 `mvn clean verify`：

```bash
./scripts/build-release.sh
```

把 `release/redis-ops-<version>.tar.gz` 复制到 Worker 机器，在一个空目录中解压：

```bash
mkdir -p /opt/redis-ops-worker
tar -xzf redis-ops-0.1.0.tar.gz -C /opt/redis-ops-worker --strip-components=1
cd /opt/redis-ops-worker
cp conf/redis-ops.env.example conf/redis-ops.env
chmod 600 conf/redis-ops.env
```

部署机需要 Linux、Bash、JDK 21 和 curl。仅部署 Worker 时不需要 Node.js、Maven 或 Nginx。

## 2. Worker 配置

本地开发需显式 `REDIS_OPS_PROFILE=dev bin/redis-opsctl start worker` 激活包内
`application-dev.yml` overlay（空占位：Worker 本地默认值即 compose 库，且该 overlay
永不打开 Worker 的 Flyway——schema 只由 Platform 迁移）；`conf/redis-ops.env`
为可选覆盖配置。部署态 profile-less：配置来源是基础默认值 + 部署目录
`config/application.yml` 或 Apollo 发布值（优先级与"profile 遮蔽 Apollo"的规则见
[Apollo 接入说明](apollo-integration.md)，接 Apollo 的部署不要激活任何 profile）。

必须配置：

```bash
DB_URL='jdbc:mysql://mysql.example.internal:3306/redis_governance?useUnicode=true&characterEncoding=utf8'
SYNC_DB_USERNAME='redis_ops_sync'
SYNC_DB_PASSWORD='...'
REDIS_OPS_CREDENTIAL_KEYS='v1:...'
SYNC_ENGINE_INSTANCE_ID='worker-10-20-30-41-sync-1'
SYNC_SERVICE_PORT=8081
SYNC_ENGINE_DATA_DIR='/data/redis-ops-sync'
```

可选的部署位置配置示例：

```bash
SYNC_ENGINE_REGION_CODE='cn-east'
SYNC_ENGINE_IDC_CODE='sh-idc-01'
```

**已实现**：Worker 启动时读取区域和机房编码，对应 `sync.engine.region-code` 和
`sync.engine.idc-code`。两项均默认空字符串，自动去除首尾空格。建议成对填写与资产管理一致的编码。
位置已随注册心跳上报，仅展示，不影响定向派单和租约。

关键约束：

- `REDIS_OPS_CREDENTIAL_KEYS` 必须与 Platform 完全一致，密码在 Worker 本地解密，不通过任务
  payload 或 Platform HTTP 传递。
- `SYNC_ENGINE_INSTANCE_ID` 必须在所有运行实例间唯一，建议包含机器 IP/主机名和实例序号。
- `SYNC_ENGINE_DATA_DIR` 必须位于容量充足、只有部署用户可访问的本地持久盘。
- `SYNC_FLYWAY_ENABLED=false` 保持默认值。数据库升级只由 Platform 执行。

Worker 的运行参数由 Spring Config Data 管理。可将 Worker 专属 YAML 挂载到 `config/`，或设置
`SPRING_CONFIG_ADDITIONAL_LOCATION`。Apollo 通过现有适配器导入，先验证启动加载，参见
[Apollo 接入说明](apollo-integration.md)。Worker 不读取 Platform 的配置文件；数据库密码和密钥环
可直接配置为 Spring 属性，由外部配置中心负责存储安全，不要求只能通过环境变量注入。
- Worker Actuator 端口只应向监控系统和管理网开放，不对外提供业务控制 API。

使用 [独立 Worker 授权模板](../redis-ops-platform/sql/10-worker-grants.sql.template)，替换受控来源主机。事件和预检只给指定列读取，不授正文读取。通道 checkpoint 要可读写。sync_full_progress 需 DELETE，MySQL 表级权限无法限制行，删除条件必须限定任务、全量轮次和通道。每次升级按真实 Mapper 复核。

## 3. 启动、健康和停止

```bash
bin/redis-opsctl doctor worker
bin/redis-opsctl start worker
bin/redis-opsctl status worker
bin/redis-opsctl health worker
bin/redis-opsctl logs worker
```

健康地址默认为 `http://127.0.0.1:8081/actuator/health`。优雅停止：

```bash
bin/redis-opsctl stop worker
```

SIGTERM 触发有界排空。检查 shutdown-drain-ms 和外层停止超时，给资源关闭留出余量。若超过
`STOP_TIMEOUT_SECONDS` 仍未退出，脚本才发送 SIGKILL。按[故障手册](sync-worker-failure-takeover.md)核实不确定写。

systemd 部署：

```bash
bin/redis-opsctl install-systemd worker
sudo systemctl start redis-ops-worker
sudo systemctl status redis-ops-worker
```

### 定位预检耗时（已实现）

在 Worker 的 INFO 日志中按任务 ID 和 `precheck passed=` 搜索。每轮检查结束后，
`totalMs` 给出所有检查的总耗时，`checksMs` 按执行顺序列出各项毫秒数。比如
`RESERVED_NAMESPACE` 耗时较长时，优先排查目标端保留键扫描。
`SOURCE_COMMAND_HISTORY` 包含供降级风险检查复用的命令统计采集时间。

计时从执行第一项检查开始，到最后一项检查结束为止。若总耗时明显短于页面等待时间，
请另外核对控制作业排队、报告保存，以及后续启动阶段的 PSYNC 握手和 RDB 等待。
检查尚未结束时不会生成本轮汇总。

预检仅在当前轮复用成功解析的主节点列表。检查目标保留键前会重新解析目标拓扑。
Cluster 预检和新全量启动各自并行扫描最多四个主节点，按节点去重。每次扫描全部成功后
才按原有归属规则串行清理，启动不复用预检的扫描结果。

### 定位全量耗时（已实现）

全新启动时先查看 Worker 的 `SYNC_START`。其中 `prepareMs` 包含连接、版本、拓扑和本地资源准备，
`claimMs` 统计领取和注册运行租约的时间，`reservedKeysMs` 统计清理本任务旧元数据等目标准备工作。
领取失败不执行该清理。随后 `SYNC_TARGET_RESET` 记录目标重置及事件写入耗时，`flush=false`
表示保留原有业务数据。以上耗时不含控制作业排队时间。

按任务 ID 查找 `SYNC_FULL_STAGE`，分别查看各个 `channel` 的 `elapsedMs`。
每个阶段成功完成后记录一次。Cluster 使用源端锚点槽号标识通道，各通道耗时会重叠。

| stage | 计时范围 |
|---|---|
| `SOURCE_OPEN` | 打开源端复制连接 |
| `HANDSHAKE_TO_RDB_HEADER` | 复制握手到读取 RDB 头，含等待源端返回快照的时间 |
| `RDB_STREAM_AND_CHECKPOINT` | MEMORY 和 HYBRID 流式解析、应用并确认基准 |
| `RDB_RECEIVE_AND_SPOOL` | 接收快照并写入本地 Spool |
| `RDB_APPLY_AND_CHECKPOINT` | 从本地快照应用数据到完成该阶段的检查点 |

旧快照禁止用于恢复。仅凭握手耗时无法判断 Redis 生成快照用了多久。

### Cluster 增量分发（已实现）

每目标 Master 共享增量业务连接、命令窗口和速率限制。每源通道独立锚点，按连续前缀确认。扩展目标节点可能放大任务总写速率。见 [ADR-075](adr/ADR-075-sync-shared-command-transport.md)、[ADR-078](adr/ADR-078-sync-target-pipeline.md)、[ADR-082](adr/ADR-082-sync-target-rate.md)。

## 4. 分机部署与扩容

Worker 机器只要能访问共享 MySQL、源 Redis 和目标 Redis，即可与 Platform 分机。它不需要
访问 Platform 的 8080 端口。扩容步骤：

1. 在新机器解压同一版本发布包。
2. 复制并保护配置，使用相同数据库地址和密钥环。
3. 设置新的 `SYNC_ENGINE_INSTANCE_ID` 和独占数据目录。
4. 执行 `doctor worker`，然后启动 Worker。
5. 在 Platform 页面确认新 worker ID、租约和心跳。

同一机器运行多个实例时，必须复制到不同发布目录，并分别设置：

- 不同的 `SYNC_ENGINE_INSTANCE_ID`
- 不同的 `SYNC_SERVICE_PORT`
- 不同的 `SYNC_ENGINE_DATA_DIR`
- 不同的 `var/run` 和日志目录（复制发布目录会自然隔离）

默认每实例最多运行两个同步任务，可通过 `SYNC_ENGINE_MAX_CONCURRENT_TASKS` 调整。扩容前应
同时评估 CPU、网络、目标 Redis 写能力和 spool 磁盘容量。

## 5. 升级和回滚

冻结新任务与派单，排空旧积压和在途写，核对各通道游标、源 backlog 和已登记清空，停旧领取、执行进程和连接。完成或撤销旧预检。升级所有 Platform、Worker、备用实例、定时读取和前端，核验三值读取与恢复后统一恢复服务。派单不做模式协商。回退也须排空并使用兼容三值和当前恢复协议的版本，禁止混跑、改写历史模式、复用旧日志。 启动前执行[最小权限模板](../redis-ops-platform/sql/10-worker-grants.sql.template)，限定管理网访问 workerload。M1 使用 V50 模式列，整合版要求 V56。

本版每次领取控制作业均使用独立标识。运行租约续租、释放及停机保留都匹配领取时的
`runtime_id` 和持有者，运行观测更新匹配领取代次。复用同一 Worker 名称时，旧执行实例的
延迟更新不会覆盖新实例。该保护依赖 Worker 执行的 SQL，混合版本期间旧进程仍执行旧 SQL。
升级需对应版本的完整 schema，禁止由单个 SQL 变更推断兼容性。

先排空并停旧 Worker，再升级 Platform 和匹配的 Worker。Platform 调速时保留正在执行的启动、暂停和恢复
意图。Worker 对收到的 `SYNC_START` 比对作业和任务的 `fullSyncEpoch`，
过期或缺少轮次的作业不执行目标重置。升级前检查遗留的待执行作业，尤其是旧版调速后仍停在
`RESUMING` 且意图已被覆盖的任务。普通恢复不能授权重新全量。

全新启动领到运行租约后才清理本任务的旧元数据。在已确认的 FLUSH 模式下，各主节点执行
前复核运行资格。失去资格时不再向后续节点发送，之前已发出的命令仍可能生效。需结合逐节点
`TARGET_FLUSH` 事件核对实际结果。详见 [ADR-058](adr/ADR-058-fresh-start-ownership.md)。

1. 确认旧进程均退出且已核对在途结果，保存原目录与元数据。
2. 在新目录解压新版本，不覆盖旧目录。
3. 复制原配置并保持密钥环与 instance ID。
4. 执行 `doctor worker` 后启动新版本。
5. 检查 Actuator、运行实例、租约、generation、spool 和任务事件。
6. 核对全部副本后统一恢复服务。

回退要求同时兼容当前迁移、三模式和手工恢复协议，先排空停新，再启用已验证的兼容包。不得让使用
同一个 instance ID 和数据目录的新旧进程同时运行。

## 6. 验收清单

- Worker Actuator 健康，日志中没有数据库密码、Redis 密码和密钥内容。
- 确认 Platform 已开启派单，验证 CONTROL 与 RECOVER 归属。运行租约包内 60 秒、每 10 秒续，示例 30 秒、每 5 秒续。控制作业租约另计。
- `SYNC_ENGINE_DATA_DIR` 可写，磁盘告警和容量限制符合部署预期。
- Platform 页面显示唯一 worker ID、运行阶段、generation、心跳和指标。
- 停止后核对在途请求，接管时 generation 上升且旧代游标 CAS 被拒。
- 跨机逐源检查目标 checkpoint 与 backlog，无游标阻断并由人工重新预检授权，禁止自动清空目标。

更深入的运行和恢复操作参见 [同步服务部署与恢复手册](sync-operations-runbook.md) 与
[Worker 停顿、崩溃与安全接管](sync-worker-failure-takeover.md)。
