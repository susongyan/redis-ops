# M1.1 / M1.3 · 单机全量导入与增量压力实测

关联 [M1 的 H6 验收](../sync-hybrid-design.md) 与[路线图](../sync-roadmap.md)。以下对照运行在同一台开发机的回环网络。每轮为一个 Standalone Worker Runner 启动一对独立的临时 Redis。不同场景不复用实例。单通道的首次全量检查点时间也就是最慢通道时间。

## 本地结论

**建议保留 SPOOL 默认值。** 慢目标导入期间，SPOOL 能提早读取增量，HYBRID 需要源端承受更长的积压。需要为大快照节约 Worker 磁盘，同时能留出足够源端复制缓冲的任务，可评估 HYBRID。若连增量落盘也希望避免，可评估 MEMORY。

- **磁盘与等待时间**。正常档、日志不加密时，候选的全量 checkpoint 中位数为 SPOOL 306 ms、MEMORY 202 ms、HYBRID 137 ms。SPOOL 和 HYBRID 的 Spool 峰值中位数分别为 9.03 和 2.44 MiB。慢目标档中，SPOOL 在 159 ms 观测到首批增量，早于 855 ms 的全量 checkpoint。HYBRID 的对应值均为 748 ms，留在源端的复制输出缓冲更多。
- **旧模式回归**。正常档无加密 SPOOL 从 301 ms 到 306 ms。MEMORY 从 142 ms 升至 202 ms，基线各轮为 558、142、140 ms，候选为 202、104、261 ms。两次发生器单测也有差异，暂不能排除性能回退。调整默认值前应在独占环境复测。
- **压力边界**。候选在正常 500 OPS 的 15 次短测中有 14 次在停写前追平。第 3 轮未加密 SPOOL 的积压增长 0.094 MiB/s，停写后 42 ms 追平。改动前第 1 轮 MEMORY 也出现短时增长。慢目标限额 320 OPS、输入 200 OPS 时，候选 15/15 次窗口内积压下降，停写后最慢 71 ms 追平。相同限制下改为输入 500 OPS，候选 15/15 次积压均增长，每秒增加 1.16 至 1.57 MiB。该档不可持续，停写后最慢 3,151 ms 排空。仅这两个点无法确定精确饱和点。

## 三轮对照

每行取三个独立样本的中位数，时间从同一次启动起算，但各列的中位数可能来自不同轮。达量列给出窗口实际输入达到计划值 98% 的轮数。源 omem 与 Spool 列为各自采样峰值的中位数。逻辑读写为整个任务完成这次负载的总量，包含全量期间新写入的增量。积压斜率为正表示该窗口内未确认字节增加，负值表示消化已有积压。

### M1.1 改动前

[全部 27 条记录](sync-m1-baseline.csv)。无副本、无限速的发生器单测为 4,593 OPS。各轮在全量提交前写入 60 至 1,521 条增量，每轮核验 1,088 个对象。未发生复制重连。

| 负载 | 模式 | 日志加密 | 输入 OPS | 达量 | 全量 ms | ACK ms | 首次接收 ms | 源 omem MiB | Spool MiB | 逻辑读 / 写 MiB | 积压 MiB/s | 排空 ms |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| normal | MEMORY | NONE | 500 | 3/3 | 142 | 150 | 150 | 0.55 | 0.00 | 0.0 / 0.0 | +0.000 | 11 |
| normal | SPOOL | NONE | 500 | 3/3 | 301 | 209 | 209 | 0.73 | 9.14 | 205.4 / 19.4 | -0.004 | 8 |
| normal | SPOOL | AES_GCM | 500 | 3/3 | 777 | 675 | 890 | 3.13 | 9.04 | 24.8 / 21.2 | -1.546 | 14 |
| slow | MEMORY | NONE | 200 | 3/3 | 735 | 735 | 735 | 1.15 | 0.00 | 0.0 / 0.0 | -0.220 | 20 |
| slow | SPOOL | NONE | 200 | 3/3 | 952 | 210 | 210 | 0.31 | 9.47 | 35.1 / 13.6 | -0.251 | 17 |
| slow | SPOOL | AES_GCM | 200 | 3/3 | 893 | 205 | 216 | 0.31 | 9.41 | 14.3 / 13.5 | -0.224 | 7 |
| overload | MEMORY | NONE | 500 | 3/3 | 799 | 799 | 799 | 4.24 | 0.00 | 0.0 / 0.0 | +1.174 | 2461 |
| overload | SPOOL | NONE | 500 | 3/3 | 1046 | 313 | 313 | 1.11 | 12.01 | 27.4 / 22.3 | +1.127 | 3115 |
| overload | SPOOL | AES_GCM | 500 | 3/3 | 1065 | 340 | 340 | 1.42 | 12.02 | 24.5 / 22.5 | +1.503 | 3178 |

### M1.3 加入 HYBRID 后

[全部 45 条记录](sync-m1-candidate.csv)。无副本、无限速的发生器单测为 6,578 OPS。各轮在全量提交前写入 46 至 523 条增量，全部达到输入检查线、确认截止位点并核验 1,088 个对象，未发生复制重连。HYBRID 的 18 次测试均写入增量日志，RDB 写入均为 0 字节。SPOOL 每轮额外写入 RDB 8,404,122 字节，开启 AES_GCM 时为 8,405,074 字节。MEMORY 在 Worker 日志目录未观测到读写。

| 负载 | 模式 | 日志加密 | 输入 OPS | 达量 | 全量 ms | ACK ms | 首次接收 ms | 源 omem MiB | Spool MiB | 逻辑读 / 写 MiB | 积压 MiB/s | 排空 ms |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| normal | MEMORY | NONE | 500 | 3/3 | 202 | 202 | 202 | 0.74 | 0.00 | 0.0 / 0.0 | -0.004 | 4 |
| normal | SPOOL | NONE | 500 | 3/3 | 306 | 225 | 225 | 0.82 | 9.03 | 237.7 / 19.4 | +0.000 | 10 |
| normal | SPOOL | AES_GCM | 500 | 3/3 | 325 | 234 | 234 | 0.82 | 9.02 | 21.2 / 19.6 | -0.004 | 7 |
| normal | HYBRID | NONE | 500 | 3/3 | 137 | 137 | 137 | 0.48 | 2.44 | 205.6 / 10.8 | -0.004 | 3 |
| normal | HYBRID | AES_GCM | 500 | 3/3 | 138 | 138 | 138 | 0.50 | 3.00 | 11.9 / 10.8 | -0.075 | 10 |
| slow | MEMORY | NONE | 200 | 3/3 | 711 | 711 | 711 | 1.11 | 0.00 | 0.0 / 0.0 | -0.220 | 8 |
| slow | SPOOL | NONE | 200 | 3/3 | 855 | 159 | 159 | 0.31 | 9.34 | 44.0 / 13.5 | -0.228 | 8 |
| slow | SPOOL | AES_GCM | 200 | 3/3 | 944 | 225 | 235 | 0.34 | 9.48 | 14.3 / 13.6 | -0.467 | 7 |
| slow | HYBRID | NONE | 200 | 3/3 | 748 | 748 | 748 | 1.16 | 2.74 | 34.5 / 5.3 | -0.141 | 8 |
| slow | HYBRID | AES_GCM | 200 | 3/3 | 712 | 712 | 722 | 1.11 | 2.81 | 5.5 / 5.2 | -0.149 | 9 |
| overload | MEMORY | NONE | 500 | 3/3 | 714 | 714 | 714 | 3.90 | 0.00 | 0.0 / 0.0 | +1.158 | 2464 |
| overload | SPOOL | NONE | 500 | 3/3 | 815 | 156 | 156 | 0.58 | 11.17 | 27.6 / 21.5 | +1.158 | 2777 |
| overload | SPOOL | AES_GCM | 500 | 3/3 | 897 | 198 | 198 | 0.73 | 11.50 | 24.3 / 21.8 | +1.158 | 2766 |
| overload | HYBRID | NONE | 500 | 3/3 | 744 | 744 | 755 | 2.87 | 9.24 | 18.9 / 13.1 | +1.554 | 2615 |
| overload | HYBRID | AES_GCM | 500 | 3/3 | 794 | 794 | 794 | 2.95 | 9.38 | 15.2 / 13.3 | +1.558 | 2624 |

## 版本与证据范围

本地基线来自开发开始前冻结的工作副本。Worker 生产 Java 和 POM 与 `d9e19162b979fc740c90ae23b4217bb2cd52ddee` 的差异仅有探针未调用的 WorkerIdentity。候选版本为开发中的另一份独立快照。下表前两行按相对路径排序，依次将路径、NUL、文件字节和 NUL 输入 SHA-256。文件范围为 Worker 根及子模块 POM 和 `sync-*/src/main/java/**/*.java`。第三行直接计算文件摘要。提交后的准确版本对照以相应工作流的 SHA 和归档为准。

| 对象 | SHA-256 |
| --- | --- |
| M1.1 基线 | `e6888313a131a93c82fc3ac0e0b303cbb484916496d407035b83d4c10c814e3d` |
| M1.3 候选 | `6774ab2b0f8f6a4d6d23b7c2725e39f739861ced151b4032cdbeb7285cce4fe9` |
| 两次共用的 SyncHybridBenchmarkTest.java | `9fb203b4d1d9d0c7d9a512d7ad96e0a2833082fc3619b0ec11cda01418f2143e` |

先导实验使用会获取日志锁的采样方法。并行开发负载下，先导候选有 14/45 条记录的输入不足。改为从运行时指标读取无锁快照后，在新的独立副本重跑基线和候选，两组结果均只取重跑数据。期间开发版本也有变动，无法把差异归因给单一因素。

## 复现条件

- macOS 15.8.3 x86_64、JDK 21.0.7、Maven 3.9.6，测试 JVM 堆上限 512 MiB。Redis 7.4.2 开启无盘同步，等待时间 0，backlog 64 MiB，每个实例的内存限额 256 MiB，禁用淘汰。进程用随机认证和临时端口，只绑定回环地址，写入前确认进程 ID。仅使用合成数据，测试结束关闭子进程并回收目录。
- 固定随机种子 901。每次预填 1,024 个字符串，每条 8 KiB 加数字前缀，其中一条有绝对到期时间。PSYNC 返回 RDB 头后即持续 SET 轮换的 64 个对象，计数时只算完成的源端调用。目标确认全量前至少成功写入一条。停写后记录源复制位点，要求目标游标覆盖该位点。核对目标非保留对象数量及全部 1,088 个对象的类型、字节内容和绝对过期时间。
- 两条 RESTORE 写线程，全量 Pipeline 8，增量 Pipeline 100，带宽上限 100,000,000 B/s，Spool 额度 128 MiB，段大小 1 MiB。每个组合做 3 轮，每轮轮换模式顺序。SPOOL 和 HYBRID 分测 NONE、AES_GCM，MEMORY 只有无日志路径。
- 正常档 normal 输入 500 OPS，增量限额 50,000 OPS。慢目标 slow 和超载 overload 在观测到首批 RESTORE 后暂停临时目标的写命令 600 ms，增量限额均为 320 OPS。slow 输入 200 OPS，overload 输入 500 OPS。探针不根据 ACK 降载。全量游标出现后继续写 600 ms，再计时 2 秒并停写排空。首次读到该游标和第一条增量可能落在同一次采样中。
- 全量、首次 ACK、首次增量的时间均自调用 Runner.start 前起算。以约 10 ms 周期采样目标游标、源会话已发 ACK 和 Worker 接收计数。源输出缓冲为 CLIENT LIST 中复制客户端的 omem 峰值。积压取同一采样点的源位点减目标游标，斜率按窗口两端的差除以 2 秒计算。窗口内达到计划速率 98% 是本次短测的输入检查线。任何一轮不足时单列，排空成功不能替代达量。实际值和目标值均保留。
- JFR 的 FileRead / FileWrite 按本次 Worker 日志目录统计逻辑字节，包含读缓存、重复读取、临时文件和元数据，不能换算成物理磁盘负载。rdb_written 是 full.rdb 文件及其临时文件写入量，queue_written 是增量段写入量。峰值 Spool 使用运行时无锁计量。CPU、堆、线程和 GC 都包含同 JVM 的发生器与采样器。主机还有并行开发负载，短窗口仅用于回归和定位。
- 原始汇总中的 confirmed_ops 是本轮增量写入总数除以从启动到排空的耗时，包含全量等待。它用于观察整体完成速率。窗口实际输入另看 actual_ops。连接数将两端 INFO clients 的 connected_clients 相加，包含采样连接，复制连接另查 CLIENT LIST。发送器未启用额外的输入保护等待。
- 运行真实源、目标 Redis 和 Worker 数据面。租约由夹具授予，状态上报用测试替身。未启动 Platform、生产配置、MySQL 或实际调度。大集群、跨机吞吐、长期稳定性、重启接管、源切主与升级回退需另取证。

## 复现入口

在隔离运行器预装 Redis 7.4.2 的 redis-server 及 JDK 21，先安装本仓库共享契约。基线使用改动前的 Worker 并仅复制同一个[测试探针](../../redis-ops-sync-worker/sync-service/src/test/java/io/github/susongyan/redisops/worker/runtime/SyncHybridBenchmarkTest.java)，把下列 candidate 改为 baseline。两次都在全新的副本执行。

```bash
mvn -B -ntp -f redis-ops-sync-contract/pom.xml install
(
  cd redis-ops-sync-worker
  SYNC_M1_BENCH=candidate SYNC_M1_ROUNDS=3 SYNC_M1_AES=true \
    mvn -B -ntp -pl sync-service -am -Dtest=SyncHybridBenchmarkTest \
    -Dsurefire.failIfNoSpecifiedTests=false -DargLine=-Xmx512m test
)
python3 scripts/sync-m1-report.py \
  redis-ops-sync-worker/sync-service/target/surefire-reports/TEST-*SyncHybridBenchmarkTest.xml \
  candidate sync-m1-candidate.csv
```

[专用工作流](../../.github/workflows/sync-spool-baseline.yml) 的 m1 作业在同一运行器比较 d9e1916 和候选提交。独立验证分支 codex/m1-validation-* 的最后一次提交带 `[sync-m1]`，或手动选择 m1，即启动该作业并运行 control。只归档聚合 CSV。报告校验拒绝跳过、重复、缺失、错误模式、错误 I/O 路径和非指定测试。
