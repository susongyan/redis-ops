# Worker 停顿、崩溃与接管

[设计与重放矩阵](sync-worker-design.md) · [参数](sync-worker-parameters.md) · [指标](sync-worker-metrics.md) · [运行手册](sync-operations-runbook.md)

![失租接管时序](images/sync-worker-failure-takeover.svg)

## 先识别谁还有权限

1. 保留任务版本、意图、fullSyncEpoch、控制作业、派单类型和截止、注册心跳、运行 owner/runtime_id/generation、每源 replId 和游标。记录 DB UTC 时间及 JVM 暂停区间，不记录凭据或业务键值。不要手改租约、派单、保留键或 spool。
2. 进程内 LeaseGuard 用单调时钟，续期扣请求耗时和安全边距（默认 2 s）。过期、撤销后即使迟到的续期成功也不能复活。查 GC、连接池、MySQL、续租整轮耗时。包内运行租期 60 s、间隔 10 s，部署示例 30 s、5 s。控制作业另租，注册心跳不能证明运行有效。
3. 按 DB 时间看失效。检查 Platform jobs、SyncDispatcher、任务意图、有效派单、候选心跳、容量与指定实例。等待 RECOVER 或对应 CONTROL 派给正确进程。没有固定接管时长。新进程领取 runtime 后先建立更高代次的目标 fence。禁止让新旧进程共享目录。
4. 按目标每源锚点读取原始 fence 和 checkpoint，校验 epoch、owner、generation 与复制历史。EVAL 比较原值推进的是同槽元数据。业务连接独立，旧代已经发出的写仍可能晚到。CAS 冲突不能证明业务失败。禁止用 MySQL 中的摘要回填目标。

## 按现场选择处置

|观察|动作|
|---|---|
|同盘 SPOOL|保留原段和接收时间日志，核对 epoch、连续性、校验、刷盘和目标确认位置。校验失败停止，不能删除坏段拼接后续历史|
|跨机、MEMORY 或无本地连续段|检查目标确认点能否在现源 CONTINUE。ACK 可能包含只在原机落盘的内容。逐源确认 backlog 覆盖，检查源主降级和新主复制历史|
|存在游标但无法续接|保持阻断，确认缺口和目标遗留，再决定是否显式 restart-full。无游标通道满足条件可同轮重做，不能由此推断会清库|
|目标切主、部分成功、未知业务回包、旧 pending|先隔离外部写并对账，尤其 INCR、列表追加、事务。接管代码可能已经重试，旧游标无法证明未写。已确认游标也不能保证异步副本已持久化|
|仅游标回复丢失|让执行器按原始元数据重读判断，禁止人工重放业务批。若 epoch 或代次不符，保留证据并停止|
|暂停无原执行者或 FLUSH 已登记但未收齐结果|核查 PAUSING 与 BLOCKED 原因及逐主事件，不补写暂停成功，不重复 FLUSH。确认停写与备份后走授权流程|

解除事故前要按通道比对源尾、目标游标与独立数据校验结果。FINISH 不证明业务已停写。主备切换另行授权，未知影响不能由变更状态清除。
