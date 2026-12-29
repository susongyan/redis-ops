# M1 同步缓冲与恢复验收记录

**交付范围为 M1.1 至 M1.3，未发布。** [路线图](../sync-roadmap.md) · [技术设计与 H1–H7](../sync-hybrid-design.md) · [接口与人工重启](../sync-buffer-api.md) · [压测明细](sync-m1-performance.md)

## 结论和升级条件

- 保留 SPOOL 默认值。HYBRID 直接解析全量 RDB，目标确认后才独立接收增量并写本次运行的日志。MEMORY 不落盘。三模式的全量失败均须核对目标、重新预检并确认新轮次，旧作业、旧日志、普通恢复和自动接管均不能再次授权全量。
- 仅临时目标断联可保留当前积压。主动暂停增量会停止 ACK 和接收，恢复、断源重连和接管仅使用目标确认字节 C。检查源角色、复制历史与 backlog 后才请求 C+1。任何通道不满足整任务恢复条件时阻塞。仍有全量时只允许原执行者保留原传输原地继续。
- 先排空旧积压并停旧执行者。按[最小权限模板](../../redis-ops-platform/sql/10-worker-grants.sql.template)给 Worker 增加 `sync_channel_checkpoint` 的 SELECT，以及 `sync_task_event` 和 `sync_precheck_report` 各自指定四列的 SELECT。只用通道观测找回原通道身份，目标 Redis 的 fence 与 checkpoint 决定写入和恢复资格。没有新增表或修改历史迁移。
- Platform 的 `SYNC_HYBRID_ENABLED` 默认关闭。所有读写实例升级、完成目标隔离与回退演练后再决定是否开启。回退必须保留三值读取和全量人工授权，禁止降到会自动重放的旧版。详见[运维手册](../sync-operations-runbook.md)。

## 评审修复复验

[ADR-088](../adr/ADR-088-sync-recovery-continuity.md) 在初验后补充了恢复约束。以下为本地隔离复验，后文历史数据仍对应原候选版本。

- Redis 7.4.2 单机 18、Cluster 20、Sentinel 2 项通过，零跳过。单机 SPOOL、HYBRID 在基准确认后暂缓消费，写入 64 次 INCR 并刷盘，移除中间段。两者目标计数均从 10 到 74，源端只有一次初始全量和一次额外增量续接。该故障注入未涉及目标未知写入，不能推断所有异常都恰好执行一次。
- 明文与 AES_GCM 队列测试覆盖首段、中段、跨批缺失和非零起点。Cluster 预取缺口等待在途确认。双源模拟协议测试覆盖冷恢复在历史检查和 PSYNC 屏障上的暂停、协议拒绝保留游标。
- 合成 JFR 对照在 128 次预热后逐条追加并读取 1,024 条 8 KiB 数据。明文逻辑读取从 264.06 MiB 降至 8.06 MiB，AES_GCM 约 8.09 MiB。此为小批读放大复测，不能外推物理盘吞吐。
- 目标策略在预检时确定，启动须与预检一致。旧版无新增字段的幂等请求有重放测试。升级时按模板授予最小读取权限，无需授予 Worker 读取预检正文的权限。

## 版本和证据

本地改动包含在原有工作区中。验证分支从 [d9e1916](https://github.com/susongyan/redis-ops/commit/d9e19162b979fc740c90ae23b4217bb2cd52ddee) 独立检出，只带 M1 所需变更。未合并、部署、接入生产或推送原工作区的其他改动。压测用同一探针比较提交基线和候选版本。本地开发快照另见压测明细中的文件摘要。

- 首轮 [CI](https://github.com/susongyan/redis-ops/actions/runs/52337027730) 与[专用作业](https://github.com/susongyan/redis-ops/actions/runs/52337027807) 失败。Sentinel 测试错误地将指标注册器作为 AutoCloseable，已修正。Platform 的 DailyLoggingTest 轮转后读取历史文件曾报 NoSuchFileException，保留原断言，复跑通过，原因未确认。
- 第二轮 [6eb2cc9 的构建](https://github.com/susongyan/redis-ops/actions/runs/52339260365)和[集成、控制面及 H6](https://github.com/susongyan/redis-ops/actions/runs/52339260234) 均通过。单机 15、Cluster 20、Sentinel 2 项零跳过。MySQL 8.4 的 WorkerPolicyMysqlTest 25 项和 WorkerRegistryMysqlTest 1 项通过，Platform 迁移与派单 19 项通过。后续补入暂停失败释放、探测器、通道字段长度和首次 ACK 中断测试。
- 第二轮 H6 基线 27 组、候选 45 组均达到目标输入的 98% 以上，每组校验 1,088 个合成对象并排空。候选 18 组 HYBRID 全程 RDB 写入为零且均有增量写盘。正常档明文 SPOOL / MEMORY / HYBRID 的全量确认中位数为 124 / 103 / 104 ms，Spool 峰值中位数为 8.46 / 0 / 1.00 MiB。相同环境基线 MEMORY 为 104 ms，未复现本地的明显波动。慢目标档 SPOOL 和 HYBRID 首批增量中位数为 64 和 698 ms，源端输出缓冲峰值中位数为 0.09 和 1.08 MiB。过载时 15 组积压均增长，停写后最长 2,624 ms 排空。
- Codex Cloud 未单独执行。本机 CLI 缺少可执行文件，桌面连接只能列出环境，网页入口超时。[路线图](../sync-roadmap.md)允许将场景转交隔离运行器。云端结果来自 GitHub Actions，按工作流单独核验，未将本地结果归为云端。

## 测试覆盖与限制

| 场景 | 已验证 | 边界 |
| --- | --- | --- |
| H1 控制面 | 默认值、三值与非法值、开关、预检后禁止改模式、人工重启、审计、前端 99 项。合成接口下 390 / 1440 px 检查创建、调参、预检、暂停、阻塞和切换提示 | 未执行实际流量切换，未演练生产回退 |
| H2 输入路径 | 两类 Runner 三模式，固定长度、EOF 紧邻 RESP、校验和、拆分。H6 用 JFR 统计文件写入 | 文件逻辑字节不等于物理磁盘 I/O |
| H3 全量边界 | 本地暂停最后一个 RESTORE 前未 ACK、未增量落盘。目标提交后关闭源连接并注入进度写失败，恢复后源端全量请求与目标 RESTORE 各仅一次，INCR 结果正确。协议层覆盖截断、缺 EOF、坏校验和 | 受控断线与重建，未在每个指令边界强杀操作系统进程 |
| H4 恢复 | 同机残留 RDB 和旧运行目录、无盘重建、缺游标、重投、过期接管、原槽换址、部分通道被拒。无自动重取、重放或清库 | 无盘重建在隔离环境模拟，未跨物理主机 |
| H5 故障与积压 | 单机失租、暂停三模式、限额、刷盘错误、事务及 TTL。Cluster HYBRID 断联约 6.17 秒，积压增加 2,098,517 字节，游标漂移 0，约 4.07 秒后追平，另一通道推进。断联数据为本地一次样本 | 通过硬限和关闭文件注入磁盘故障，未填满宿主机磁盘。业务写成功但游标未提交仍可能重放 |
| H6 容量 | Redis 7.4.2，三轮，明文与 AES_GCM，正常、慢目标、持续过载。源持续写入，停写后逐轮确认截止位置 | 同机短时回环负载，不能外推跨机房 RTT、持续容量或百主规模 |
| H7 切主 | 本地单 Sentinel 实例及真实主从，连续历史下 400 次 INCR 正确，历史失效时阻塞。临时双三主 Cluster，源一主带一副本，三模式均真实提升，换主后继续两次选举使旧历史失效，恢复阻塞且目标不变。模拟 100 通道共用一次槽表查询 | 未隔离旧主时曾观察到位点超出新主历史，须人工核对。未测多 Sentinel 仲裁、百主真实进程或全部跨拓扑组合 |

## 复核入口

1. 先看 `git diff --stat` 与 `git status --short`，区分工作区原有改动和未跟踪的新增文件。核对专用工作流每一项的测试数量、是否跳过与 H6 原始 CSV。历史 Cluster 探针按触发条件跳过。
2. 在对应 Maven 根运行 `mvn -o -B -ntp spotless:apply` 和 `mvn -o -B -ntp verify`。离线执行需已有依赖。前端使用 `npm ci`、`node --test` 和 `npm run build`。根目录运行 `python3 scripts/check-architecture.py`、`python3 scripts/test-reliability.py` 与 `git diff --check`。
3. 独占的临时环境准备 Redis 7.4.2、JDK 21、Maven 和已安装的共享契约，运行 `python3 scripts/sync-m1-integration.py standalone`，再分别使用 `cluster`、`sentinel`。脚本仅启动回环实例，测试会写入、重置其合成数据并在结束时回收。性能复现见[压测明细](sync-m1-performance.md)。
4. 重点审查 `SyncService`、`NativeSyncCoordinator`、`NativeSyncRunnerManager`、两类 Runner、`SourceReplicationSession`、`SourceMasterMonitor`、`EncryptedSpool`、`WorkerSyncMapper` 与 `SyncTasksPage.jsx`。M2 的进程预算和 M3 的跨 Worker 分片仍在规划中。
