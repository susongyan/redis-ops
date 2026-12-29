# 同步缓冲与新轮次启动接口

Platform 和前端已实现下列控制逻辑。Worker 数据路径及故障验收进度见 [M1 设计](sync-hybrid-design.md)。开启新选项前需核验所有执行实例。

## 缓冲模式

`GET /api/v1/sync-buffer-modes` 返回当前允许新选的模式。默认响应示例如下。

```json
{"data":["SPOOL","MEMORY"],"requestId":"example"}
```

Platform 配置 `sync.hybrid-enabled`（环境变量 `SYNC_HYBRID_ENABLED`）默认关闭。启用后数组追加 `HYBRID`。接口不可用时，新建表单仅显示原有两项。服务端独立校验，拒绝未开放的选项。

| 模式 | 全量 | 增量 |
| --- | --- | --- |
| `SPOOL`（默认） | 本机暂存完整快照再导入 | 导入期间可同时接收并写入 Spool |
| `MEMORY` | 流式导入 | 目标确认全量后直接转发 |
| `HYBRID` | 流式导入 | 目标确认全量后开始接收，使用 Spool 缓冲短时积压 |

流式导入时，慢目标可能使源端积压增量甚至断开连接。三种模式均不承诺全量失败后断点续传。

- `POST /api/v1/sync-tasks` 省略 `bufferMode` 或传 `null` 时使用 `SPOOL`。显式值必须为表内大写名称。空字符串、未知值和小写名称均无效。
- `PUT /api/v1/sync-tasks/{id}/limits` 省略 `bufferMode` 或传 `null` 时保留原值。预检中、已就绪或已有 `fullSyncEpoch` 的任务不能改模式。仍需提供原接口要求的限速字段和正数 `spoolLimitBytes`。内存模式保留该配置，不据此创建文件。
- 先排空并核对旧任务，停止旧 Worker 领取，再升级所有 Platform 和 Worker 实例。确认兼容三种模式及新恢复规则后，才在全部 Platform 实例上开启新选项。派单不按模式筛选 Worker。关闭开关只阻止创建或改入 `HYBRID`，已有任务可查询、调速、暂停和按同一模式恢复。已有三值数据时不能降级到只读两值的版本。

## 暂停与恢复

以下任务操作均相对于 `/api/v1/sync-tasks/{id}`。写请求沿用 `Idempotency-Key`，操作既有任务还须用 `If-Match` 提交当前版本。异步操作的 HTTP 202 仅表示命令已受理，实际结果以任务状态、事件及目标确认位点为准。

- `POST /pause` 在全部通道进入增量后会断开源连接。暂停过久可能超出源端复制历史。仍有全量未完成时，只有原执行者与会话仍有效才能原地继续。
- `POST /resume` 仅接受已有轮次的 `PAUSED` 或可恢复的 `BLOCKED`。缺少轮次、`BLOCKED_REQUIRES_FULL_RESYNC` 和 `BLOCKED_CLUSTER_TOPOLOGY_CHANGED` 会被拒绝。Worker 还需核验目标确认位点及源端连续性，恢复不授权重新全量。
- 旧 `POST /restart-full` 不再下发重启任务。请经下述预检和启动流程重新授权。

## 启动与人工重新全量

1. 如果已有轮次，先核对可能已生效的目标写入和清空结果。保留模式不会清理残值，还需校验多余对象及同名对象的内容。
2. 从 `CREATED`、`BLOCKED`、`FAILED` 或 `READY` 发起 `POST /prechecks`。请求体可包含 `workerInstance` 和本轮 `resetMode`，取值为 `PRESERVE` 或 `FLUSH`。省略策略时默认保留目标数据，即使上一轮为 `FLUSH`。预检时选择 `FLUSH` 会检查各目标主节点的 `FLUSHDB` 命令是否可用，不授权清空目标。等待任务从 `CHECKING` 进入 `READY`，重新读取任务版本和 `resetMode`，可通过 `GET /precheck` 查看报告。
3. 在最新预检通过后的 10 分钟内且报告未过期时，调用 `POST /start`。必须确认目标业务写入已隔离（`writeFenced=true`）。首次启动无需输入任务号，省略 `resetMode` 默认保留。已有 `fullSyncEpoch` 时，须提供与 `taskNo` 完全一致的 `confirmTaskNo` 并显式传入本轮策略。启动策略必须与预检一致，更改策略请重新预检。仅当预检和启动均选择 `FLUSH` 且启动时另行确认 `allowTargetFlush=true` 才授权清空目标 DB。未传 `workerInstance` 时沿用预检指派，显式 `clearWorkerAssignment=true` 可恢复自动分配。

升级前已提交但响应丢失的请求，请保留原请求体与幂等键重试。未传 `confirmTaskNo` 的启动请求和未传 `resetMode` 的预检请求沿用旧版幂等摘要。原客户端如需清空目标，须升级为在预检时即选择 `FLUSH`。

保留目标数据、手动新建一轮的示例请求体如下。

```json
{"writeFenced":true,"resetMode":"PRESERVE","confirmTaskNo":"SYNC-EXAMPLE"}
```

启动为本次授权生成新的 `fullSyncEpoch`。任务审计保留缓冲模式、隔离确认、目标处理方式和轮次，确认任务号无需转发到异步作业。全量失败后禁止自动重新取快照、重放快照、清理目标或切换业务流量。
