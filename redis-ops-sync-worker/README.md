# redis-ops-sync-worker

[现行设计与九张时序图](../docs/sync-worker-design.md) · [参数](../docs/sync-worker-parameters.md) · [指标](../docs/sync-worker-metrics.md) · [运行手册](../docs/sync-operations-runbook.md)

从仓库根执行 `python3 scripts/worker-sequences.py --check` 和 `python3 scripts/check-worker-docs.py`。参阅[验收与维护](../docs/worker-doc-acceptance.md)及[分版本性能报告](../docs/benchmarks/worker/README.md)。

独立部署的 Redis 同步数据面，只包含同步协议和 Worker 运行时。它通过 MySQL 控制表和
`redis-ops-sync-contract` 与 Platform 协作，不依赖 Platform 业务源码。

```bash
mvn clean verify
```

部署入口：[测试/生产交付](../docs/deployment-delivery.md)，[外部配置模板](deploy/config/application.yml.example)。
Worker 不执行 schema migration，必须等待 Platform 升级完成。

排查入口见 [Sync Worker 吞吐和启动排查](../docs/sync-worker-performance.md)。
