# 跨机房集群关系与同步

> **历史文档**。下文同步实现、配图及升级顺序保留供追溯，操作时使用[现行设计与九张时序图](sync-worker-design.md) · [参数](sync-worker-parameters.md) · [指标](sync-worker-metrics.md) · [运行手册](sync-operations-runbook.md)。旧抢占流程见 ADR-077 的定向派单替代方案，旧 pending / WATCH 流程已由 ADR-076 元数据 CAS 取代。业务写仍可能先行生效。MEMORY 直流见 ADR-081，目标共享窗口与每主限速见 ADR-078/082。

## 资源模型

Region 和 IDC 是独立资源，集群通过 `idcId` 关联机房，Region 由 IDC 推导。长期容灾使用主备关系；迁移或一次性同步任务可以不创建关系，直接指定源、目标集群。

已实现：不关联主备关系的同步任务允许源、目标位于同一 IDC，也允许未配置 IDC。
关联主备关系的同步任务仍要求两端配置 IDC 且 IDC 不同；创建任务时重新校验，避免资产元数据变更绕过约束。
两种任务均要求源、目标为不同的 ACTIVE 集群，版本、DB、命令策略及执行预检保持不变。

同步预检的 VERSION_COMPATIBILITY 使用实时 INFO server 的 redis_version，不依赖资产中可选的
Redis 版本字段。创建普通同步任务不因该字段为空、过时或方向不符而拒绝；真正兼容性由预检把关。
Standalone/Sentinel 检查当前数据主节点，Cluster 检查全部主节点并校验混合版本。
需具备 INFO server、INFO replication 权限，以及对应 Sentinel/Cluster 拓扑读取权限；
连接、权限、版本解析或主节点角色校验失败时不放行，不自动回写资产版本。

主备关系要求两个 ACTIVE 集群位于不同 IDC、部署模式一致，并且 Redis 主版本兼容。关系当前方向为 `primaryClusterId → standbyClusterId`，目标 RPO 由 `desiredRpoSeconds` 定义。

RPO 的时间戳水位、Offset 估算、Backlog 追平时间和切换判定规则见 [Redis 同步 RPO 计算与切换判定](rpo-calculation-and-switchover.md)。

## 受控切换

只有最新同步任务为 `CAUGHT_UP` 且 RPO 达标时才能发起切换。平台停止旧方向后进入 `WAITING_EXTERNAL_SWITCH`；业务流量由外部系统切换，操作人确认后平台交换主备并创建反向同步任务。确认前取消会恢复原方向并创建恢复任务。

当前状态推进 API 是同步工具适配器边界，尚未绑定具体复制工具，也不会自动修改 DNS、代理或应用配置。

## Endpoint Seed

- Standalone/Cluster：`host1:6379,host2:6379,host3:6379`
- Sentinel：`masterName@sentinel1:26379,sentinel2:26379`

拓扑发现按顺序尝试 Seed；任一地址可连接即可读取完整拓扑。

## API

- `/api/v1/regions`、`/api/v1/idcs`：机房字典 CRUD。
- `/api/v1/cluster-relations`：长期主备关系 CRUD 和详情。
- `/api/v1/sync-tasks`：长期或临时同步任务及事件。
- `/api/v1/cluster-relations/{id}/switchovers`：发起受控切换。
- `/api/v1/switchovers/{id}/confirm|cancel`：确认或取消外部流量切换。

RBAC 暂不实现；`X-Operator` 只用于审计。
