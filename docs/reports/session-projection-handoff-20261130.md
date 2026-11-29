# #52 的交接、正文写入与模型回执验收

## 交接与用户入口

停在 Worker A 将要发出 work_finished 的位置。此时 Pi 已提交最终回答和输入完成记录。杀掉 A 后，经实际 Session API、三副本 Kafka、Projector 和 PG 验证如下。

| 故障封口后发生的事 | 原生提交序号，A → B | 模型成功请求 | 原 Turn 的公开结果 |
| --- | --- | ---: | --- |
| 没有新输入 | 8 → 8 | 1 | 已完成，一份回答 |
| 用户按 Stop | 8 → 8 | 1 | 已停止，原回答保留 |
| 用户发 follow-up | 8 → 14 | 2 | 已完成，两份回答，follow-up 被同一 Turn 采用一次 |
| 该会话上一轮已因模型返回 400 失败 | 15 → 15 | 1（本轮） | 第二轮已完成，一份回答 |

四种情况均只有一个对用户生效的结束事件。修复前，无新输入时 B 的结束记录无法投影。如果上一轮是 failed，旧封口 SQL 无法认出其已保存的历史头，A 甚至不能完成故障封口。接手 Worker 当前仍需 native_work_handoff 的部分内容。以上证明原生回答已结束时的接手行为。 [故障注入和结果检查](../../scripts/experiments/minimal-session-storage/check-finished-takeover.mjs)

手动压缩的两个 GET 入口按当前会话的可写 Flow 和命令编号读取。真实 Pi 的手动压缩在任务 18 交接前后分别读出 summarizing 和 applied，选区及正式上下文相同，其他租户不能读取。新会话和未登记的命令通过公开 HTTP 返回空结果。[读取实现](../../packages/control-plane/src/session-compaction-read.ts)

同一服务组合还通过双进程退出后 Stop 的用例。故障封口保留网页可见的 32 字节，下一次模型请求包含原文。1,048,576 和 4,177,920 字节的正式回答分别核对了正文摘要及封口。

## 同一条正文 INSERT 的规划次数

在 2 vCPU、768 MiB 的隔离 PostgreSQL 17.6 上，按每秒 10 个 Turn 投放 480 个 Turn。使用相同的 Pi 轨迹，每轮 9,600 次工具调用、9,600 次结果、480 份最终回答。四个 Kafka 分区，Worker 有 64 个槽。每次结果前有 50 ms 模拟等待。计时包括排空。该负载复现实际 Kafka 与 PG 的数据形状，工具意图的外部派发和真实模型推理耗时另外验收。轨迹 SHA-256 为 `deeef6de5a8127e1a50db964e180c87076e1113c3cb7eacec22a5d39825e22b0`。

第一次连续三轮得 221.7 / 392.5 / 263.8 条可见消息/秒，收尾 p99 分别为 25.79 / 0.12 / 21.46 秒。昨天的 v14 匹配镜像在同机复测也出现 3.67 秒的 p99。只凭新旧版本各一次的耗时无法区分代码影响和运行波动。

启用 pg_stat_statements 的独立诊断轮中，原 SQL 函数内的正文 INSERT 被执行并规划 21,120 次，累计规划耗时 4,665 ms。将同一条带原来源、唯一键和冲突条件的 INSERT 放入 PL/pgSQL 的 RETURN QUERY 后，仍执行 21,120 次，实际规划 39 次，累计 53 ms。两种函数返回相同的行标识。部署仍使用原函数签名。更新已有安装后再次运行迁移保留已更新的函数。不同层统计的执行时间互相包含，不能累加为 PG CPU。

以下六轮关闭 SQL 分项分析。在相同镜像上只切换该函数，顺序为候选、原函数、原函数、候选、候选、原函数。每轮使用全新隔离库，并核对全部消息和最终 Kafka 积压。

| 写入函数 | 含排空的可见消息/秒 | 收尾投影 p99，毫秒 | 整个 PG 容器 CPU 秒 |
| --- | --- | --- | --- |
| 原 SQL 函数 | 366.5 / 221.3 / 267.1 | 3,795 / 26,910 / 18,436 | 58.5 / 89.3 / 81.3 |
| 复用计划 | 392.5 / 393.9 / 281.7 | 165 / 116 / 19,280 | 53.8 / 37.9 / 63.3 |

六轮最终积压均为零。慢轮运行期间真实发生积压。复用计划这一侧的最慢一轮，开始约 30 秒后原始 Kafka lag 从几十条增长至数千条。最终可以追上，并不满足收尾延迟目标。此次 SQL 优化保持原有同步边界。账单与管理员汇总不在本轮负载中。

## 分区积压为什么能延续到输入结束后

另用 960 个 Turn 诊断瞬时拥堵。一个窗口里，四个分区相对 PG 已保留来源的观测峰值分别为 5,067、4,321、99、129 条。整体为 316.5 条可见消息/秒，收尾 p99 为 20.17 秒。同一时段热分区反复显式 seek。让原生 poll 先检查剩余可容纳的记录数后，下一轮的热分区没有额外的 seek，仍积压至 9,014 条。该分区在排空后段每五秒只交付约 1,283 条，其中处理器约工作 0.6～0.9 秒。原队列上限、按字节溢出时的重读及取消所有权规则保持有效。两次诊断的热分区不同，不能用它们直接推算吞吐增益。

用一个预先装入 3,072 条小记录的真实 Kafka 分区做独立实验。相同的处理器每批最多 16 条，等待 6 ms。另一个分区也有记录，核对两个分区的交付，逐条核对热分区 offset 和内容。这个实验没有 PG、模型和 Guest。

| 每分区记录上限 | resume 后收到第一条数据的耗时中位数，毫秒 | 交付全部记录，秒 | 原始记录/秒 |
| ---: | ---: | ---: | ---: |
| 256 | 947.8 | 11.11 | 276 |
| 128 | 971.7 | 23.09 | 133 |
| 512 | 898.6 | 5.21 | 589 |
| 256（重复） | 946.8 | 11.12 | 276 |

这里的计时从消费客户端调用 resume，到该分区下一条记录进入本地队列为止。默认 256 的两轮中实际处理批次合计均约 1.24 秒。短时拥堵触发分区级暂停后，即使 broker 端已有积压，恢复取数也可能再等接近一秒。该数字是这一版客户端在本机的实测。每个 Turn 的固定轨迹含 186 条原生提交，加上 writer 开始和结束，四分区均分、每秒 10 个 Turn 时，平均每分区约 470 条原始记录/秒。一个分区如果因短时拥堵反复进入约 276 条/秒的交付节奏，输入继续时就会积压。只减少 seek 没有解决暂停的代价。增大容量会推迟触发。待评审的方案是先给正在处理的本地批次一次有上限的腾位机会，再对长期没有进展的分区施加原生暂停，需要另验其他分区首条消息延迟。 [隔离 Kafka 实验](../../scripts/experiments/minimal-session-storage/partition-pressure-study.mjs)

最后一次不带分项探针的 960 Turn 实验投放 39,360 条可见消息，含排空 294.8 条/秒，收尾 p99 24.12 秒。输入结束后又用了 37.60 秒排空，最终消费组已确认到所取的 broker 末端。

压测同时核对 Kafka 消费组是否越过固定 broker 末端，以及 PG 的实验回答和每个 Turn 的正式结束。一次早期诊断中，组已追上，但某分区的 PG 恢复起点比 broker 末端小 25。当时没有逐条检查该段，所以不将这 25 个位置直接归为重复或缺失。PG 中保留事实的最大来源仍用于恢复。一条已生效的结束和后来到达的故障封口各有历史记录。再次发送同一故障封口后，消费组进度可以大于最后一条 PG 来源。专门的三副本用例对尾部重新读取，比对原命令、旧 writer、代际、会话和已登记的封口时刻。这次的正常结束在 offset 9，后到的故障封口在 10，再次投递在 11。消费组确认的下一位置为 12，PG 恢复起点为 11，正式结束仍只有一条。无来源依据的业务消息会使验收失败。[尾部核查](../../scripts/experiments/minimal-session-storage/verify-retained-suffix.mjs)

## 模型回执

使用项目的 provider Dockerfile 构建 CLIProxyAPI 镜像。真实 Session Worker 经本机模型网关访问 CPA 的专用 Responses 入口。CPA 使用临时 Codex 路由访问本机模拟的上游服务，隔离库上没有启动 Metering。一次已完成的 Turn 对应一次成功的上游请求、四种不同回执（started、attempt、usage、finished）和 2,635 个模拟 token，writer 和 fencing 代际匹配。此时原始回执尚未估价。[服务验收](../../scripts/experiments/minimal-session-storage/check-serving-gateway-receipts.mjs)

## 复现方式

从候选根目录使用 `scripts/build-independent-session-images.mjs` 生成角色镜像，通过 `scripts/run-independent-session-serving-check.mjs TAG --load` 分别运行 `--finish-takeover`、`--finish-takeover --stop-after-loss`、`--finish-takeover --follow-up-after-loss` 和 `--finish-takeover --after-failed-turn`。`--gateway-receipts` 读取 `PI_CLOUD_CHECK_PROVIDER_IMAGE` 指定的实际模型网关镜像。

对照使用 `--mixed`、`PI_CLOUD_CHECK_TURNS=480`、`PI_CLOUD_CHECK_ARRIVALS_PER_SECOND=10`、`PI_CLOUD_CHECK_WORKER_SLOTS=64`、`PI_CLOUD_CHECK_PG_CPUS=2`。两边指定同一份 `PI_CLOUD_CHECK_MIXED_TAPE`。`--reference-sql-append` 仅在隔离库里还原原函数，`--profile-projection-sql` 开启单独的 SQL 诊断轮。所有重负载串行执行。
