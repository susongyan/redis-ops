# 同步任务的 Worker 与机器 IP

同步任务列表和详情展示任务 ID、租约 Worker 实例 ID、机器 IP、最近心跳及租约状态。
页面每 5 秒批量查询 Platform；不直连 Worker，不探测机器，不改变同步控制和 fencing 行为。

## 配置

Worker Spring 配置：

```yaml
sync:
  engine:
    instance-id: worker-pro-01
    worker-ip: 10.0.0.12
```

`worker-ip` 也支持环境变量 `SYNC_ENGINE_WORKER_IP`。留空尝试获取本机 IP；不能识别或识别到
回环、通配、链路本地地址时不报告。显式配置必须是合法的非回环单播 IPv4/IPv6，不接受主机名。
多网卡、Docker/Kubernetes 建议由部署配置注入可识别的机器 IP；自动获取可能是容器 IP，不能保证是宿主机 IP。
同机多个 Worker 使用不同 instance-id、端口和 spool 目录；实际实例 ID 还会追加进程 UUID。
配置修改后重启。注册心跳上报位置 region-code / idc-code，仅展示。runtime IP 按执行实例关联。

## 接口与状态

`GET /api/v1/sync-task-workers?taskIds=1,2`，一次 1–100 个正整数 ID，重复 ID 去重，不存在的任务不返回。
沿用 API envelope，data 为数组，字段为 `taskId/runtimeId/leaseOwner/workerIp/phase/heartbeatAt/leaseUntil/leaseStatus`。
数据库批量 LEFT JOIN，按数据库 UTC 时间判定 `VALID`、`EXPIRED`、`UNASSIGNED`，无 runtime 的任务也返回未分配。
前端同时检查已知租约期限，避免旧快照持续显示有效；请求失败明确标记状态获取失败。

- 租约有效：此实例持有该任务租约，不代表机器健康或同步已追平。
- 租约过期：显示上次执行者，不断言已宕机或已开始接管。
- 未分配 / 已释放：没有租约持有者。
- IP 未上报：旧版 Worker、无法自动识别或混合版本接管，不能猜测机器地址。

## 注册、负载与派单

从 Platform 查询 `GET /api/v1/sync-workers` 看注册心跳和容量，`GET /api/v1/sync-worker-tasks` 看任务归属，`GET /api/v1/sync-workers/{instanceName}/load` 按需查看负载。管理网访问失败与失租分别诊断。比较稳定名称、含 UUID 的 owner、派单到期、runtime 和 generation。新进程同名不能沿用上个进程的授权。派单取决于手工约束、心跳、原归属和容量，不按机房就近。

升级使用完整迁移，先排空停旧，再升级 Platform 与 Worker。历史 V29 只覆盖 runtime IP，不能满足当前注册与派单要求。

[现行设计与九张时序图](sync-worker-design.md) · [参数](sync-worker-parameters.md) · [指标](sync-worker-metrics.md) · [运行手册](sync-operations-runbook.md)
