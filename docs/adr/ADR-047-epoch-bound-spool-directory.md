# ADR-047：本地 spool 目录绑定 full_sync_epoch

- 状态：Accepted
- 日期：2026-12-09
- 决策者：Redis Governance Platform
- 关联契约：契约 6（终态任务 spool 清理）、`EncryptedSpool`、`StandaloneSyncTaskRunner`、
  `ClusterSyncTaskRunner`、`SpoolRetentionWorker`、ADR-040

## 背景

worker 本地 spool 目录是 `{data-dir}/{taskId}/`（standalone）和 `{data-dir}/{taskId}/{channel}/`
（cluster），由 `EncryptedSpool` 构造函数拼出来。盘上的文件名、段名、记录里都没有 epoch；两条回放路径
（`forEachCommandAfter`）只按 offset 过滤，等于假设"目录里的文件都属于当前 epoch"。

全新全量（`recovery=false`：首次 START、重新全量、START 作业丢失后的恢复扫描）在接收 RDB 之前不清旧
文件，上一次的文件于是被新一次启动读到：

1. **同机重新全量，或同一 epoch 的 START 重试**（上一次尝试中途死掉）：旧段留在目录里，新 epoch 的
   `replaySpool()` 会读它。源端 offset 没回退时旧记录都在新基准以下，只是白读；源端 failover 或无持久化
   重启后 offset 回退，旧段里 `endOffset > 新基准` 的记录会被回放到刚导完的目标上。
2. **跨进程**：`SYNC_RESTART_FULL` 按运行租约认领，worker 重启过之后重新全量可能落在别的实例上，本机
   留着旧 epoch 的文件；之后租约回到本机，恢复启动（`recovery=true`）把旧文件当成当前 epoch 的回放。

分界线是"这次启动是不是新 epoch"，而不是"是不是同一个 worker"：

| 启动 | 目录里的文件 | 处理 |
|---|---|---|
| 新 epoch 启动（首次 START、重新全量、START 重试） | 上一次尝试的残留 | 不用：清空自己的目录，其它 epoch 的目录交给清扫 |
| 同 epoch 恢复，目标有 cursor | 当前 epoch 未回放的段 | 保留：先回放再 PSYNC，缩小向源端要的那段 |
| 同 epoch 恢复，目标无 cursor | 当前 epoch 的 RDB + 段 | 保留：`runRecoveryPipeline` 靠它续做没做完的全量导入，否则 `BLOCKED_REQUIRES_FULL_RESYNC` |

## 决策

1. **目录布局**：`{data-dir}/{taskId}/epoch-{fullSyncEpoch}/`（standalone）和
   `{data-dir}/{taskId}/epoch-{fullSyncEpoch}/{channel}/`（cluster）。`{taskId}/` 下只有两类条目：`epoch-*`
   目录，和升级前留下的旧布局条目（standalone 的文件、cluster 的 `master-*` / `source` 目录），靠名字就能
   区分。记录格式、段名、AAD 都不变。
2. **目录在 `prepare()` 里定，不在构造函数里定**。选目录要看盘，构造函数保持不做 I/O；旧构造函数的行为
   完全不变（`fullSyncEpoch=null` 即旧布局）。epoch 非空时必须匹配 `[A-Za-z0-9._-]+`，否则拒绝。

   | 启动 | 用的目录 | `prepare()` 额外动作 |
   |---|---|---|
   | 新 epoch（`recovery=false`） | 自己的 epoch 目录 | 拿到锁后清空目录里除 `.owner.lock` 以外的条目，再 fsync 一次目录 |
   | 同 epoch 恢复，自己的 epoch 目录存在 | 自己的 epoch 目录 | 无 |
   | 同 epoch 恢复，epoch 目录不存在，`{taskId}/` 下没有任何 `epoch-*`，旧布局目录存在 | 旧布局目录（升级时在跑的任务） | 无 |
   | 同 epoch 恢复，其它情况（含 `takeover-<uuid>` 这种空目录） | 自己的（空）epoch 目录 | 无；走"只有 cursor"或 `BLOCKED_REQUIRES_FULL_RESYNC` |

3. **新 epoch 启动清空自己的目录**。同一个 epoch 重试 START 时，上一次尝试的 `.tmp`、RDB、`full.meta`、段
   都是死的。顺序是"拿到锁 → 清 → fsync 目录 → 算字节和段号"：残留超限不会挡住启动，fsync 是为了断电后
   不会出现"旧文件回来了、新文件没落盘"。清不掉文件就让这次启动失败。清空之后、第一次写入之前崩溃，目录
   是空的，下一次恢复启动走"只有 cursor"或 `BLOCKED_REQUIRES_FULL_RESYNC`，不会静默出错。
4. **旧布局回退只在"本机从没在新布局下跑过这个任务"时成立**。只要 `{taskId}/` 下出现过 `epoch-*`，旧布局
   条目一定更老。AAD 不变，所以回退时能解密升级前写的段。锁按目录走：旧 epoch 的僵尸 runner 持有的是另
   一个目录的锁，挡不住新 epoch 启动。
5. **清扫被取代的 epoch**（`SpoolRetentionWorker`）。现有规则"终态 / 平台标记 → 删整个 `{taskId}`"不动。
   另加一条，对本机每个数字目录生效，托管中的任务也算（否则同机重新全量后旧 epoch 要留到任务结束）：
   - 只看 `{taskId}/` 下有 `epoch-*` 目录的任务，从任务行取当前 epoch；取不到或为空，什么都不动。
   - `epoch-*` 目录里名字不等于当前 epoch 的，删除。
   - 只要存在 `epoch-*` 目录，旧布局条目一并删除；一个都没有的，旧布局可能还是在跑任务的活 spool，不动。
   - 每个任务真删了东西才发一条事件 `SPOOL_EPOCH_PURGED current=<epoch> bytes=<n>`（来源
     `sync:spool-retention`）。部分清理不调 `zeroRuntimeSpoolBytes`，也不改 `sync_runtime.spool_bytes`。
   - epoch 规则单独包一层 try/catch，查库失败不影响下一轮。

   **两道保险，只删确定没人用、且不再变化的目录：**

   - **持锁才删。** 一个 `epoch-*` 目录是一组（standalone 的锁在目录自身，cluster 的锁在各 channel 子目录），
     旧布局条目整体是一组（standalone 的锁在 `{taskId}/.owner.lock`，cluster 的锁在各 `master-*` / `source`
     子目录）。组内每把锁都要 `tryLock` 到（锁文件不存在算没被占），全拿到才删、删完再放；任何一把拿不
     到，这一组这一轮不动。任务行不是实时的（OB 弱一致读），清扫可能把刚建好的当前 epoch 目录当成旧的；
     正在用的目录锁一定被占着，删不到。
   - **太新的不删。** 目录或文件的 mtime 在 60 秒内的跳过。这补的是"新 runner 刚建目录、还没拿到锁"的
     那一瞬间：没有它，撞上一次读到旧任务行的清扫，这次启动会报 `SpoolLockedException` 失败。

   被取代的 epoch 通常在换 epoch 后 1–2 分钟内删掉（下一轮清扫 + 60 秒静默期），不等保留期：新布局下没
   有任何路径会再读它。

## 后果

- 新 epoch 的回放不再读到旧 epoch 的段，同机重新全量和跨进程接管两种情况都堵住。
- 升级时在跑的任务不需要处理：worker 重启后的恢复启动回退到旧布局目录继续；下一次新 epoch 启动才用新目
  录，旧条目随后被清扫。
- `prepare()` 多一次目录列举和（仅新 epoch 启动且有残留时）一次目录 fsync，每次启动一次，不在热路径上。

**已知残留：**

- 升级前留下的旧布局目录本身可能混着更早的 epoch（就是这个 bug 的存量）。同 epoch 恢复走旧布局回退时
  仍会读到，直到该任务在本机发生一次新 epoch 启动或进入终态。
- 别的机器上只有旧布局的副本：新 epoch 在那台机器上不产生 `epoch-*` 目录，清扫分不清新旧，留到任务终态
  （保留期）再整目录删。
- 限额和上报的 `spool_bytes` 只算当前 epoch 的目录；被取代的目录在删掉之前只体现在机器磁盘占用里（最多
  一两分钟）。
- cluster 源端缩容后，当前 epoch 目录里多出来的 channel 子目录要等任务终态才删。

## 替代方案与取舍

1. **启动时直接删 `{taskId}/` 下的旧文件**（不按 epoch 分目录）：分不清"上一次尝试的残留"和"同 epoch
   恢复还要回放的段"，恢复启动会丢掉回放材料。
2. **在记录或段名里写 epoch、读取时过滤**：要改盘上格式，升级前写的段读不了；目录分开放不需要动格式。
3. **清空 `{taskId}/` 整个目录**：旧 epoch 的僵尸 runner 可能还持有其中旧布局目录的锁并正在写，且会丢掉
   清扫需要的判断依据。
4. **清扫不看锁、只看任务行**：OB 弱一致读之下任务行可能是旧的，会删掉正在用的目录。
5. **`FENCE_PUBLISHED` 事件加 `spool=legacy-layout` 标签**（升级窗口内观察哪些任务还在旧布局上）：只有
   standalone runner 有这个事件，cluster 没有对应位置；改为在 `EncryptedSpool` 回退旧布局时打一条 INFO
   日志，两种 runner 都覆盖。

## 落地与验证

1. `EncryptedSpool`：新构造函数（多 `fullSyncEpoch`、`recovery` 两个参数，旧四个委托过去）、
   `prepare()` 开头定目录、拿到锁后清空、`legacyLayout()`、`isEpochDirectory(Path)`。
2. `StandaloneSyncTaskRunner.prepareSpool()`（主目录和 `takeover-<uuid>` 降级目录）和
   `ClusterSyncTaskRunner.Channel` 构造函数改用新构造函数。
3. `SpoolRetentionWorker`：终态规则只喂未托管任务（行为不变），其后对有 `epoch-*` 目录的任务执行
   `purgeSupersededEpochs`。
4. 纯单测，用 `@TempDir`，不碰 Redis / MySQL：
   - `EncryptedSpoolEpochLayoutTest`：新 epoch 读不到别的 epoch 的段和旧布局的段（standalone、cluster 两种
     布局）；新 epoch 启动清空自己的残留且不超限额；旧 epoch 的锁不挡新 epoch；同 epoch 恢复继续原目录；
     旧布局回退只在没有任何 `epoch-*` 时成立；`takeover-<uuid>` 下是空的 epoch 目录；空白或带路径分隔符
     的 epoch 被拒绝。
   - `SpoolRetentionWorkerTest`：被取代的 epoch 删除并发一条事件、不调 `zeroRuntimeSpoolBytes`；有
     `epoch-*` 时旧布局条目一并删除；只有旧布局时不删也不查任务行；任务行缺失或 epoch 为空不删；托管中
     的任务照删且不查终态规则；锁被占（standalone 目录锁、cluster 单个 channel 锁）这一轮跳过；mtime 在
     60 秒内不删。原有四条用例不改。
   - `StandaloneSyncTaskRunnerSpoolLayoutTest`：`recovery=false` 用自己的 epoch 目录、只清自己的残留；
     `recovery=true` 在只有旧布局时回退，出现过 `epoch-*` 之后用自己的目录。
