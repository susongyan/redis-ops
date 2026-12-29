"""Regenerate the nine operator diagrams with Python 3, or verify them with --check."""
import sys
from html import escape
from pathlib import Path

# Sender and receiver index, then event. Dotted lifelines share only causal order.
sequences = """
start|01   从预检到 START|操作人|Platform|MySQL|Worker|目标 Redis
01 提交预检，带版本和幂等键
12 CHECKING + 作业，事务提交
32 心跳上报进程身份与容量
12 锁调度行，CONTROL 绑定 job 与进程，使用 DB 时间
32 条件领取独立控制租约，约每 1/3 租期续期
34 最后检查保留域，仅授权且仍有效时清理
32 报告通过 → READY
01 确认隔离与预检策略，旧轮次输入任务号，FLUSH 另授权
12 核验报告、冲突和指派，提交新 epoch 再派单
32 领取 START 和运行租约，generation 增长
32 FLUSH 若获授权，首发前独立事务登记 epoch
34 PRESERVE 不清库，FLUSH 逐主复核并清库
!32 租约或意图变化停止，已登记的清空不自动重发

spool|02   SPOOL 全量与增量交叠|源 Master|读线程|本地独占卷|应用线程|目标 Redis
10 PSYNC 全量，记录复制 ID 和基准位点
01 FULLRESYNC + RDB 长度或 EOF 边界
12 写本地快照，校验并完成
10 全量握手 ACK，不代表目标已提交
23 读取完整 RDB，按通道解析
34 有界池 RESTORE 或拆分重建
01 快照后的复制帧可同时到达
12 增量追加，后台 force 发布耐久上界
43 全量写入回复收齐
34 确认目标全量游标，再按源序回放增量
!32 进度行不能替代快照校验或目标游标

memory|03   MEMORY 与 HYBRID 流式全量|源 Master|通道线程|RDB 解析器|恢复池|目标 Redis
10 PSYNC，获得基准及有界输入流
01 RDB 字节，慢应用反压源连接
12 直接解析，不生成任务快照、段或时间索引
23 条数与字节双门，超大单项独占
34 发出已解析对象，业务写可提前生效
21 验证校验和及长度或 EOF 结束标记
43 收齐必要回复，等待池排空
31 全量应用完成
14 核验目标元数据并提交源通道基准
10 ACK 基准后 MEMORY 直读，HYBRID 开始增量落盘
!14 任一步失败不宣布全量完成，不能回滚已发写

ack|04   增量确认的三个边界|源 Redis|接收与 ACK|Spool|应用线程|目标 Redis
01 接收完整命令 R，检查单帧与事务上限
12 SPOOL / HYBRID 追加完整记录，阈值仅唤醒
13 发布可消费数据，MEMORY 按需读取且无 D
21 并行 force 后发布 D，未刷段不可回收
34 通过本地租约与限速，发业务命令
43 业务回包成功，仍未提交游标
34 同槽 CAS 比较 fence 与旧游标
43 确认连续位点 C，应用位点 A 前移
32 仅按已确认 C 回收可删段
31 应用也可唤醒 ACK 线程
10 租约有效时增量 ACK 不超过 C 和 R，D 不授予 ACK
!10 首次握手另计，本机发送不证明对端收到

cluster|05   多源共享目标窗口|源通道 A|源通道 B|目标 M1|目标 M2|游标锚点
02 A1 按目标槽入队，预占 M1 额度
12 B1 同任务共用 M1 的 Pipeline 与速率
03 A2 发往独立 M2，使用本节点额度
30 A2 先返回，释放 M2 位置
!04 A1 尚未完成，不能跨缺口提交 A2
20 A1 成功，逐回复归还容量
04 A 连续前缀 CAS，计入 A 的回收进度
21 B1 回包，错误也归还额度
!14 B1 若部分成功且不可重放，阻断 B 的提交
14 仅成功时独立推进 B 的游标

pause|06   暂停与恢复|操作人|Platform|MySQL|Worker|目标 Redis
01 PAUSE，携带当前版本
12 写 PAUSING 并派给当前持租进程
32 增量暂停停止接收、ACK、握手和新应用
43 已发批次仍可返回
34 收尾确认并处理延迟游标
32 断源隔离队列后 PAUSED，全量仅原会话可续
01 RESUME 不授权 FLUSH
12 RESUMING + RESUME，保留原 epoch
32 本地续跑或在新授权下重建
34 重建读取目标游标，作为续传依据
!32 已有游标而历史断裂则阻断，需人工选择
32 整任务所有通道 CONTINUE 后才恢复增量应用

takeover|07   长 GC、失租与接管|旧进程|MySQL|Platform|新进程|目标 Redis
01 领取运行租约 G，本地单调时钟扣除安全边距
04 已发业务请求不能撤回
!01 GC 跨过安全截止，恢复后 guard 拒绝继续
21 DB 时钟确认过期，核对容量、心跳及任务意图
21 写 RECOVER，绑定进程，job 为空
31 条件领取并消费授权，新 runtime 和 G+1
34 读取目标状态，校验并发布新 fence
!04 旧请求仍可落地，旧 fence 不能通过新一代 CAS
43 返回有效 checkpoint，仍需核对不确定业务写
31 记录观测，按通道恢复，禁止凭心跳抢占

gap|08   主节点改变与历史缺口|新源主|Worker|目标 Redis|Platform|操作人
12 重连读取锚点，核对代次、epoch 和连续历史
21 返回已确认游标，不能用 MySQL 摘要覆盖
10 验角色、历史、原槽集后从 C+1 请求 PSYNC
01 CONTINUE 则校验连接边界并续传
!01 若拒绝续传，不能把 FULLRESYNC 当增量
!13 有游标缺历史时阻断，报告需重全量
!12 无已确认基准则阻断，不重放旧段和 RDB
43 人工重新预检、核对目标、输入任务号后 START
31 经数据库重新派单，新 epoch，FLUSH 需独立授权
!12 目标切换后丢失或回退的元数据不能猜测补齐

loss|09   回包丢失及部分成功|源前缀|Worker|目标 M1|目标 M2|游标锚点
01 同一源批需两组都成功
12 M1 业务写入
21 成功回包，保留本批确认
13 M2 写入已尝试
!31 回包丢失或部分拒绝，结果可能已生效
!14 不可重放的共享组停止，不提交跨缺口游标
13 仅符合重放条件时按剩余预算重发未确认组
14 若业务已收齐，仅 CAS 元数据
!41 CAS 回包丢失时重读，确认已到达则不重发业务
!10 单机整批可能重发一次，非幂等需人工核账
"""


def render(block):
    header, *events = block.splitlines()
    slug, title, *actors = header.split('|')
    name = 'failure-takeover' if slug == 'takeover' else 'seq-' + slug
    path = Path(__file__).resolve().parents[1] / 'docs/images' / ('sync-worker-' + name + '.svg')
    height = 180 + len(events) * 57
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1100 {height}" width="1100" height="{height}">',
             f'<title>{escape(title)}</title>', '<rect width="100%" height="100%" fill="#f6f9fc"/>',
             '<g font-family="sans-serif" fill="#153550" text-anchor="middle">',
             f'<text x="550" y="36" font-size="24" font-weight="bold">{escape(title)}</text>']
    xs = [110 + n * 220 for n in range(5)]
    for x, role in zip(xs, actors, strict=True):
        parts.extend([f'<rect x="{x-95}" y="56" width="190" height="40" rx="8" fill="#163954"/>',
                      f'<text x="{x}" y="82" fill="white" font-size="17">{role}</text>',
                      f'<path d="M{x} 96 V{height-52}" stroke="#93aaba" stroke-dasharray="4 5"/>'])
    for i, event in enumerate(events):
        edge, label = event.split(' ', 1)
        color = '#ab332e' if edge.startswith('!') else '#006c70'
        start, end = [xs[int(n)] for n in edge.strip('!')]
        d = 1 if end > start else -1
        y = 144 + 57 * i
        x = min(750, max(350, (start + end) // 2))
        parts.extend([f'<rect x="{x-335}" y="{y-36}" width="670" height="29" rx="5" fill="#ffffff"/>',
                      f'<text x="{x}" y="{y-15}" fill="{color}" font-size="16">{i+1:02}  {escape(label)}</text>',
                      f'<path d="M{start} {y} H{end}" stroke="{color}" stroke-width="2"/>',
                      f'<path d="M{end} {y} l{-11*d} -6 v12 Z" fill="{color}"/>'])
    parts += [f'<text x="550" y="{height-24}" font-size="15">自上而下为因果或分支示例　·　红色为失败边界　·　间距不表示实际时长</text>', '</g></svg>']
    data = '\n'.join(parts) + '\n'
    if '--check' in sys.argv:
        if path.read_text() != data:
            sys.exit('diagram drift: ' + path.name)
    else:
        path.write_text(data)
    print(path.name)


for sequence in sequences.strip().split('\n\n'):
    render(sequence)
