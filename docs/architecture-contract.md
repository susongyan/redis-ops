# 架构契约

> 状态：Active  
> 适用范围：Redis Governance Platform 全部模块与后续服务拆分  
> 依据：[项目设计总览](architecture.md)、[现行同步设计与时序](sync-worker-design.md)、
> [控制面与 Worker 分离](sync-control-worker-separation.md)、
> [Phase 2 采集、风险扫描与告警](phase2-collector-risk-alert.md)、
> [Phase 3 质量治理](phase3-quality-governance.md)

本契约将总体设计中的原则转化为可验证约束。它不替代详细设计；发生冲突时，安全边界优先，
并通过 ADR 更新本契约。

## 1. 平台边界

| 分类 | 契约 |
|---|---|
| 平台定位 | 平台是 Redis 的旁路治理控制面，不承载业务 Redis 流量。 |
| 已实现基线 | 资产/应用绑定、拓扑发现、跨 IDC 主备关系、原生同步 Worker、同步生命周期、fence/checkpoint、全量进度、数据校验、Collector 基础指标、只读大 Key 风险扫描与告警/Webhook 基础链路。 |
| 后续领域 | 告警规则扩展和 AI 分析 Agent 接入。TTL/清理治理已形成执行闭环；AI 只能按本文的安全和数据边界接入。 |
| 明确非目标 | Redis 部署、扩缩容、slot rebalance、配置下发、自动重启、业务代理、自动 DNS/流量切换、双向写入。 |

## 2. 逻辑所有权和依赖

```text
Web Console → Platform API → Application Service → Domain Port
                                      ↓
                         MySQL / Redis / Audit Adapter

Platform（控制面） ── MySQL 控制命令、状态、审计 ──► Sync Worker（数据面）
Sync Worker ── PSYNC / RDB / RESP ──► Source Redis / Target Redis
```

1. **Domain 不依赖框架。** 框架、MyBatis、Socket、Redis Client 只能位于 Infrastructure、API、
   Bootstrap 或 Sync Service。
2. **控制面不执行数据复制。** Platform 负责创建、预检查、确认、状态和审计；Sync Worker 负责
   协议、spool、目标写入、运行指标与 checkpoint 摘要。
3. **数据面不改变业务拓扑。** Sync Worker 不交换主备角色、不调用 DNS/代理、不修改应用配置，
   也不得绕过 Platform 对目标清空和写隔离的确认。
4. **独立源码与构建。** 按 ADR-013，Platform、Sync Worker、Frontend 拥有各自仓库根，
   Platform 与 Worker 只共享纯 Java sync-contract artifact；不共享业务 Service 或数据库 adapter。
   新网络服务仍需独立团队、故障或网络边界依据与 ADR。
5. **Key 分布分析。** 按 ADR-017，由 Platform 自有任务、租约和聚合器按需执行，只统计 SCAN
   观测次数，不占用 Sync Worker 或高频 Collector；只持久化有界分组，不保存原始样本集合。
   游标和聚合 checkpoint 在同一 MySQL 事务内提交，超限页整体丢弃，拓扑变化停止并保留不完整结果。
6. **分析读取节点。** 按 ADR-035，风险扫描、Key 分布分析/预览和治理 Dry Run 自动优先健康副本，无副本时使用该分片 Master；逐 Key 元数据查询固定在所选节点。治理执行与同步验证仍走主节点，旧游标不可迁移到新扫描节点。

## 3. 数据事实与一致性契约

| 事实 | 最终来源 | 约束 |
|---|---|---|
| 资产、关系、审批、审计、任务期望状态 | MySQL | Platform 拥有写入权；核心资源用乐观锁。 |
| Worker 运行资格 | MySQL runtime lease | Platform 定向派单，Worker 领取时递增 generation，过期后才可接管（ADR-077）。 |
| 同步确认 offset | 目标 Redis checkpoint | MySQL 只保存摘要。恢复按通道读取目标，不能证明后继业务未生效。 |
| 当前目标写资格 | 目标 Redis fence | Cluster 发送前检查本地租约，收到连续成功回复后在目标原子比较 fence 与原游标再推进 checkpoint（ADR-076）。 |
| 全量进度 | `sync_full_progress` | 仅观测，按 task/epoch/channel/lane 单调累积；写入故障不得降低同步安全。 |
| 高频指标 | Prometheus/TSDB（规划） | MySQL 仅保存低频摘要，禁止把高频采集点持续写入事务库。 |
| 告警状态 | MySQL `alert_event` | 规则按资源去重收敛；Webhook 投递失败不得改变告警本身状态。 |

领域与 API 层时间使用 UTC `Instant` 语义；JDBC URL 不携带会话时区参数，会话时区跟随
数据库服务器，`DATETIME` 列按会话壁钟单标签读写（ADR-037）。已执行的 Flyway
migration 是不可变历史；任何 schema 演进均新增版本化 migration。

## 4. 同步安全契约

1. 新全量同步仅允许 `FULL_AND_INCREMENTAL`；恢复增量必须拥有已有 checkpoint。
2. 启动全量前必须有 10 分钟内通过且仍有效的预检查和目标写隔离确认。选择清空时须单独确认。
   已有全量轮次时还须明确选择目标处理方式并输入任务号。全量失败禁止自动重取或重放 RDB，
   重新启动仅走人工预检、确认和新轮次（[ADR-085](adr/ADR-085-sync-manual-full-restart.md)）。
3. [ADR-084](adr/ADR-084-sync-hybrid-buffer.md) 保留 SPOOL 默认值。HYBRID 确认全量后才开始增量落盘。
   SPOOL 和 HYBRID 的日志只缓冲本次运行。增量 ACK 不超过目标确认位点，重建时只从目标位点
   下一字节请求续传。缺少基准、复制历史不符或已出 backlog 时阻塞，禁止自动清空或重做全量
   （[ADR-086](adr/ADR-086-sync-runtime-spool.md)）。全部通道进入增量后暂停会断源，恢复仍需
   核对原通道、角色及历史。查主和故障检测没有切换业务流量的权限（[ADR-087](adr/ADR-087-sync-pause-and-master-probe.md)）。
   [ADR-088](adr/ADR-088-sync-recovery-continuity.md) 将预检绑定本轮目标处理方式。Cluster 源须在导入前记录完整槽集合，
   恢复时原清单缺失或不符即阻塞。运行中日志缺口不得推进游标，只可从已核实的目标确认位置续接增量。
4. 旧 Worker 在 GC、租约丢失或 generation 落后后，必须停止源读取、ACK、目标写入和
   checkpoint 更新；新 Worker 先发布更高 generation fence，后恢复。
5. 默认未知命令、Module 数据、未知 RDB 编码、不安全过滤边界和不等价跨 slot 命令均失败关闭，
   记录命令名、offset、数量和 hash 摘要，禁止记录原始 key/value。
6. 保留命名空间 `__redis_ops_sync_*` 不得同步为业务数据；发现业务冲突时预检查失败。
7. 全量写使用 `RESTORE ... REPLACE ABSTTL`。发布 fence 后，各 lane 受本地租约约束，单机另查 owner。
   已在途写不能撤销，接管后需核对目标数据（ADR-076）。
8. ADR-040、ADR-076 取代 ADR-025 新写 pending 的机制。单机默认最多一次业务重发，Cluster 源到单目标为零，Cluster 目标遇不可重放组结果不明时阻断。
   非幂等操作可能重复。旧 pending 阻塞。确认回复丢失时重读目标，禁止跳过未确认位置。
   增量 FLUSHDB/FLUSHALL 禁止执行，历史允许标记不再生效；首次全量经确认的初始化清空不受影响。
9. 源事务仅显式 v3 接纳，完整 EXEC 是提交边界；禁止混合范围过滤和跨 Slot 拆分事务。
   v1 / v2 不自动扩大范围。源帧、事务组装、待应用队列及 spool 回放均保持有界。
   按 ADR-026，契约 0.3.1 及对应 Worker 将 v3 扩展到 Redis 5.0；原始脚本仍阻塞，
   预检查和实际连接版本门禁保持一致，发布时不得混用尚未具备该能力的 Worker。

## 5. API、事件和并发契约

- 所有可重试写 API 必须要求 `Idempotency-Key`；资源更新/控制动作必须要求 `If-Match`。
- 操作身份来自服务端认证会话，不信任 `X-Operator`。ADMIN/OPERATOR 平台角色已实现，资源级
  RBAC 尚未实现。按 ADR-022 保存动作发生时的账号及显示名快照；稳定主体仍用于认证与幂等。
- API 响应有稳定 envelope 和 requestId；新增字段向后兼容，删除/语义改变必须版本化或经 ADR。
- Console 按 ADR-023 由数据库命令目录决定名称准入，运维维护参数和审批策略；通用执行器仅保留协议、容量、超时及路由能力约束，不影响 Sync Worker 的同步命令安全策略。
- ADR-031 将 Console 扩展为命令树及显式子命令通配，采用逐次普通/强化确认替代操作审批；精确禁用不回退通配，认领先持久化再执行，未知结果不自动重放。分阶段状态以 redis-operation-console.md 为准。
- ADR-032 将目录简化为手动分组与独立完整命令；分组不参与授权，不再继承策略或管理命令族。ADMIN / OPERATOR 均可直接启用，软删除保留历史；无 Key Cluster 路由能力不扩大。
- ADR-033 补齐目录标记 READ 的 Cluster 无 Key 命令自动单主节点路由，结果标识执行节点、不广播；修改性无 Key 路由不开放。
- ADR-034 移除命令目录全局锁，复用 version 乐观锁与名称唯一索引；关联分组仅使用目标分组行锁，删除及成员解绑在同一事务完成。
- 异步命令 payload 至少包含任务 ID、命令 ID 与非秘密参数；命令领取和执行必须幂等。
- 事件至少可关联 taskId、clusterId、runtimeId、generation、操作人和发生时间；审计为追加写。
- 按 ADR-024，审计详情采用显式允许字段的操作时快照，只保存配置差异；禁止自动序列化完整业务请求，历史空详情不回填。
- 按 ADR-036，只读扫描、独立校验、AI 分析的终态记录可逻辑删除，保留审计及底层关联证据；运行/暂停/排队、关联同步校验及 Redis 修改类历史不开放删除。

## 6. 秘密、隐私与风险动作契约

- Redis 密码仅以 AES-256-GCM 密文保存；主密钥仅来自部署配置，Platform 与 Sync Worker 使用同一
  密钥环；仅 ADR-029 定义的已登录运维集群详情接口允许返回 Redis 密码，任务 payload 或日志禁止明文。
- 连接配置消费者必须通过 `RedisConnectionProfileProvider` 获取可清零的密码内存；不得直接
  查询密文表或自行解密。
- API、日志、异常、审计、幂等记录、spool 元数据和指标中禁止出现密码、密文、主密钥或完整
  Redis value。唯一 API 例外是 [ADR-029](adr/ADR-029-controlled-redis-password-reveal.md) 的
  已登录用户在集群详情直接查看 Redis 密码，不记录查看审计，详情禁止缓存；列表不返回密码。
- Webhook URL 及后续认证 Header、签名密钥均为 write-only AES-256-GCM 密文；其 AAD 必须与
  Redis 连接密钥的 AAD 隔离。通知投递记录不能保存 URL、认证 Header 或密文。
- 企业内部排障页面可保存并展示原始 Redis Key，以支持数据订正和慢命令定位；Key 不得进入日志、
  Prometheus 标签、审计、异步 payload、Webhook 或对外通知。必须设置保留期，并在 RBAC 接入后
  纳入资源级访问控制。
- [ADR-090](adr/ADR-090-cleanup-mode.md) 规定清理默认 STRICT，当前仅允许只读预检。TTL 和显式按名清理按 ADR-027 支持两条路径：预检后审批执行，或填写原因并明确确认后跳过预检直接执行。两条写路径和恢复均按 [ADR-089](adr/ADR-089-governance-writer.md) 在 MySQL 中按资产和 DB 互斥。清理未知结果占用预算并阻断写入，不能靠超时接管。
  两条路径都要求执行授权、影响上限、限速、暂停/取消及审计；跳过确认在同一事务内记录授权并入队。
  预检暂停只能通过预检恢复入口继续只读扫描，不能被普通执行恢复入口误用。删除优先 `UNLINK`。

## 7. 可观测性、可靠性与降级

- 每个执行路径应能关联 requestId、jobId、taskId、clusterId、runtimeId 和 workerId。
- 运行异常必须可定位阶段、错误码和操作人，不泄露敏感数据。
- MySQL 超过租约安全窗口不可用时，Worker 必须停止目标应用；不能脱离控制面无限执行。
- API 可横向扩展；Worker 通过 lease、fence 与 checkpoint 限制提交资格。已发出的跨槽业务请求不能撤销。
- 全量进度页面的总体百分比是观测估算：RDB 接收 30%、解析 20%、RESTORE 50%。它不可作为
  数据一致性或切换依据；切换使用 checkpoint、RPO 和预检查规则。
- 普通 FINISH 只确认各通道已接收数据的目标 Checkpoint，CANCEL 不等待排空。主备切换独立确认停写、位点与延迟，见 [ADR-079](adr/ADR-079-sync-finish-boundary.md)。
- Collector 和风险扫描为只读路径：不得调用 `KEYS` 或 Redis 写命令。Collector 抓取高频指标至
  Prometheus；风险扫描仅保存 key hash、类型、大小/元素数、TTL、节点和风险等级。
- AI 分析只消费标准化分析上下文；A2A、ACP、HTTP/JSON 和规则引擎必须通过适配器接入，领域层不得依赖具体模型或 Agent SDK。Agent 不得直接访问 Redis、凭证表或生产写接口；输出仅为结论、证据、建议和审批要求。

## 8. 变更门槛

下列变化必须新增 ADR，并同步更新本契约、测试与运行文档：

- 新增独立部署服务、消息队列、共享存储或新的数据所有者。
- 改变 MySQL/Redis checkpoint/fence/lease 的事实优先级。
- 改变同步命令兼容、目标清空、自动恢复或切换的安全策略。
- 改变凭证存储、密钥来源、数据脱敏或审计保留策略。
- 引入 RBAC、审批、Collector、治理执行或 AI 对生产系统的任何写能力。
