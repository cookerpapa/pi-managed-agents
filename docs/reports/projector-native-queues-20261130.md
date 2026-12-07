# #52 Projector 原生分区队列实验

后续 v68 的配套 Projector 镜像已使用完整特性的原生分区队列构建。当前制品和历史合批的独立对照见 [v68 验收](independent-session-cutover-plan-20261128.zh.md#v68-原生分区队列与历史合批)。以下为当时实验的数据和复现条件。

同一台 Projector 上的一个 Kafka 消费者可以持有多个分区。实验配置为每个分区保留 librdkafka 自己的取数队列。JS 一次从有余量的分区读至多 32 条，每取一条就按实际字节计入该分区和进程的预算。分区用完额度时，跳过该队列，继续读其他分区。整个进程的额度用尽时，所有队列都要等。原 group member 继续 poll 公共队列，负责入组、移交和确认。派发许可及事务性发布继续使用这同一个 member。

采用 librdkafka 2.15.1 公开的分区队列能力。锁定的 Confluent Node 客户端 1.10.1 没有公开对应的 JS 方法，因此在隔离镜像给同一个原生客户端增加了三个方法，用于取得队列、非阻塞读取、释放队列。原生预取的字节目标按 Topic 总分区数分摊；单次 broker fetch、活跃批次、V8 和原生库都会另外占用内存。生产依赖和发布镜像继续走现有配置。[librdkafka 的分区队列说明](https://github.com/confluentinc/librdkafka/wiki/FAQ#what-are-partition-queues-and-why-are-some-partitions-slower-than-others)

Rust 的 rust-rdkafka 已公开同类队列 API。Pi Managed Agents 的 Projector 现有事务会把原生 group member 传给生产者，单独加一个消费进程会改变这条授权链。实验选择在既有 Node 客户端暴露队列，并同时验证只靠这个 member 能完成接管和事务发布。后续若上游 Node 客户端提供同等接口，可替换实验绑定。[rust-rdkafka 分区队列接口](https://docs.rs/rdkafka/latest/rdkafka/consumer/struct.StreamConsumer.html#method.split_partition_queue)

#52 已选择原生队列作为发布目标。直接检查相同版本的两个 Projector 镜像，原匹配镜像声明 13 项 Kafka 特性，明文实验镜像声明 6 项。差异包含 SSL、gzip、zstd、SCRAM、OAuth、HTTP 和 OIDC。正式镜像需要同时具备分区队列接口和部署使用的认证／压缩能力。发布顺序已纳入[主实施方案](independent-session-cutover-plan-20261128.zh.md)。

## 分区交接

使用真实 #52 IndependentSessionRuntime、PG 和三个 Kafka broker。A 先独占四个分区，B 加入后各自持有两个，B 退出后四个都归 A。A 的保留分区继续使用原视图，重新领回的分区重新打开原生队列，并走已有的恢复路径。交接任期由原有的本地 assignment/epoch 标识。普通积压不会触发新的分区分配。

首轮发现 B 关闭时发生锁等待。原生 close 持有连接锁，JS 的撤销回调也尝试获取该锁以释放队列。修正后先结束 poll 和在途工作、释放句柄，再关闭连接。关闭期间到达的撤销回调仍完成 group 的 unassign。另一次让旧主的 SQL 与新主的恢复相遇，最终只有一条完整回答、一次外部工具调用和一条生效封口。

A 接回分区后又向四个分区各投了一条新提交，四条各处理一次。实际启动两个 Projector 容器后，四个会话流入口各有一个属主返回 200，另一端返回 307。A 原持有的四个分区中有两个改由 B 提供。另有一个确定性测试故意让 A 的第一次回调跨越「失去分区、重新领回」两个动作。旧回调看到自己已过期，无法确认 offset 或暂停新队列；另一个分区在其等待期间继续交付。

## 慢分区与完整服务负载

在一个消费者上预置 3,072 条热分区记录，按每批 6 毫秒处理。第一批额外等待约 1.6 秒，在等待期间才向另一分区发入带唯一标识的消息。每种方式测两轮，顺序为共享、独立、独立、共享。两种方式都在热分区仍被卡住时交付了另一条消息。

| 同一原生客户端的取数方式 | 另一个分区发布到处理的延迟 | 热分区原生 pause 次数 | 处理完热分区所用时间 | JS 同时持有的记录峰值，含在处理的批次 |
| --- | --- | --- | --- | --- |
| 共享队列 | 873 / 872 毫秒 | 13 / 13 | 12.11 / 12.11 秒 | 257 / 260 |
| 分区队列 | 11 / 14 毫秒 | 0 / 0 | 2.80 / 2.80 秒 | 257 / 257 |

共享队列从恢复取数到收到下一条热分区记录，中位间隔约 0.95 秒。独立队列保留 librdkafka 已经取到的记录，在 JS 再次有余量时直接读取。这个实验没有 PG，能单独观察取数策略的影响。

完整负载沿用相同的 #52 角色、相同的原生二进制、独立的干净数据库和同一份 Pi 记录，每秒投放 10 个 Turn，持续约 96 秒。每轮 960 个 Turn、64 个 Worker 槽、4 个 Kafka 分区、1 个 Projector、PG 限额 2 核。每个 Turn 包含 20 次工具调用、20 个结果和 1 个最终回答，共 39,360 条可见消息。计时包含排空；输入本身只提供约 410 条可见消息/秒。这里使用录制的 Pi 负载，模型服务商调用数为零。记录 SHA-256 为 `deeef6de5a8127e1a50db964e180c87076e1113c3cb7eacec22a5d39825e22b0`。

| 取数方式 | 含排空的可见消息/秒 | 最后投放到排空 | 收尾投影 p99 | 最终消费组积压 |
| --- | ---: | ---: | ---: | ---: |
| 分区队列，首次 | 394.3 | 3.87 秒 | 2.83 秒 | 0 |
| 共享队列，同轮对照 | 239.0 | 68.80 秒 | 37.10 秒 | 0 |
| 分区队列，重新构建 | 389.6 | 5.07 秒 | 3.83 秒 | 0 |

前两轮 Projector 容器 cgroup 观测到的内存峰值分别约 387 和 411 MiB，含 Node、原生库和容器内其他进程。PG 容器累计 CPU 分别为 153.8 和 131.3 秒。独立队列缩短了等待，投影 SQL 仍有开销。PG 记录的来源位置与 broker 末端之间的最大距离分别是 3,304 和 9,940 个位置；这个采样指标包括流式等多种 Kafka 记录。重建复测的同一距离最高为 3,181，PG 累计 CPU 123.8 秒。每个分区的 PG 有序写入、外部派发许可和最后一批积压仍会占用时间。现有测量能归因约一秒的原生暂停开销，暂不能把剩余 2.83–3.83 秒的收尾 p99 分摊到各阶段。以上数据不能外推多机线性扩容或最大吞吐。

在真实 Worker 到 PG 的服务入口还分别写入了 1,048,576 字节和 4,177,920 字节的最终回答。两条正文都通过长度和哈希校验，封口的位置均在对应正文之后。

## 本地队列到封口结算

JS 队列的进入点是 `PartitionPrefetch.push`。每个分区同一时刻运行一个处理批次。批内解码、有序准入和当前所有者检查之后，按事件内容处理。

- 纯文字片段更新草稿和网页实时视图。已形成的完整条目持久化到 PG，相邻且符合条件的提交可以共享事务。消息内的网页变化可与正文或意图一同出现。
- 有外部工具意图时，先投影，再用同一个 Kafka group member 确认派发边界。子 Agent 的 HTTP offer 和已接通的普通 Tool host／MCP 调用由后台处理，分区不等远端执行结果。工作区的直接沙箱路由还有 `await endpoint.submit`，其等待取决于适配器实现，生产 Guest 仍在单独验收。
- writer 开始、接手和封口另有处理。有效 Stop 或故障封口会冻结未完成的可见文字；正常结束会结算 Turn。成功处理一条普通消息后可以继续处理下一条，常规消费进度另行确认。

[分区读取器](../../packages/event-log/src/kafka-partition-reader.ts) · [准入与派发许可](../../packages/event-log/src/kafka-log-consumer.ts) · [运行时分流](../../scripts/experiments/minimal-session-storage/independent-session-runtime.mjs) · [直接沙箱提交](../../scripts/experiments/minimal-session-storage/workspace-operation-router.mjs)

固定 trace 中每个 Turn 有 186 个 Pi 提交，另有 writer 开始和正常封口。Worker 在发布工具结果前等待 50 毫秒，提交中的派发列表为空。因此可见调用和结果都走过实际投影，控制器 HTTP 接单延迟不在这项压测内。封口 p99 的起点是 Worker 构造结束事件的时间，终点是 PG 写入 `turns.settled_at` 的时间，后者位于事务内部。

第一次逐 Turn 对齐 960 条封口，得到 393.8 条可见消息/秒，最终积压为零，封口 p99 为 2.71 秒。按照这个端到端指标选出最慢的十条，平均总时长 2,795.9 毫秒。Worker 生成封口到进入 JS 分区队列占 2,531.9 毫秒，已入队到批次开始占 228.5 毫秒，批内轮到封口占 23.7 毫秒，进入封口处理到 PG 记下结算时间占 11.8 毫秒。PG 记下时间后到 handler 返回另有 21.4 毫秒。这些分项来自同一组 Turn。[负载生成](../../scripts/experiments/minimal-session-storage/claim-mixed-probe.mjs) · [计时点](../../scripts/experiments/minimal-session-storage/terminal-queue-probe.mjs)

第二轮给 Worker 的每条封口加上同一台主机上观察到的 Kafka 写入确认时间，另记录同分区批次内 PG 查询从发起到 Promise 完成的时间段。重叠的查询取并集。分别按 Turn ID 与 PG 的收尾记录连接，960 条全部匹配。对这一轮最慢的 10 条求均值如下。

| 封口所处阶段 | 毫秒 |
| --- | ---: |
| Worker 生成结束事件至收到 Kafka 写入确认 | 43.35 |
| 收到写入确认至进入 JS 本地队列 | 2,253.79 |
| 已入本地队列至该批开始 | 453.31 |
| 批次开始至轮到这条封口 | 44.00 |
| 开始处理封口至 PG 记下结算时间 | 21.49 |
| 合计 | 2,815.94 |

从生成封口到它进入本地队列的 2,297.14 毫秒内，平均有 **2,105.65 毫秒（92%）** 与该分区前序工作的 PG 请求在途时间重叠。该数包含应用等待数据库返回的墙钟时间，不等于 SQL 的 CPU 时间。它与表格前两项重叠。这一结果把调查范围缩到前序投影占用分区处理时间，暂未区分具体 SQL、数据库服务时间或返回调度延迟。单条封口开始处理后的开销小得多。写入结算时间到 handler 返回另有 32.46 毫秒，属于指标终点之后的工作。该诊断轮得到 p99 2.58 秒、336.1 条可见消息/秒、最终积压零；时间拆分使用插桩结果，容量对照使用上面的无插桩轮次。[逐 Turn 统计](../../scripts/experiments/minimal-session-storage/terminal-queue-report.mjs)

## 普通消息与同分区排队

每秒投放 10 个 Turn，最多 64 个同时运行。每个 Turn 独立按原顺序等待各次 Kafka 写入确认，先后提交 20 次调用和对应结果，再提交最终回答和本 Turn 的封口。每个工具结果发布前模拟等待 50 毫秒。其他 Turn 可以同时处在这条序列的不同位置。以 Kafka 分区内的 offset 核对封口和其他 Turn 工具调用的交错顺序。

按 Turn ID 和提交序号连接 Worker 的每次写入确认、Projector 的 JS 入队、分区批次开始和该条处理返回。统计毫秒级墙钟差值。消费者可能先于生产者观察到记录，因此观测可以出现负的“确认至入队”。批次开始至该条返回包含同批较早记录和共享投影操作，不能当作一条独立 SQL 的耗时。本项测的是有序消费和投影，计时不含真实模型和控制器执行。

同一镜像、同一份 trace，各轮使用新的隔离 PG 和 Kafka。只更改 JS 每分区记录上限，依次为 256、1,024、1,024、256。每分区 4 MiB、全局 4,096 条和 32 MiB 预算、原生拉取设置、四个分区和 2 核 PG 在四轮中均相同。各轮会话 UUID 由真实 API 重新生成，分区上的会话分布和机器调度会有波动。每轮核对 960 个 Turn 的 180,480 条 Kafka 记录，包括 39,360 条可见消息、20,160 条仅更新 `pi.live` 的提交以及 960 条封口。可见消息的来源、次序和每个 Turn 的 20 组调用与结果均受断言检查。[测试入口](../../scripts/run-independent-session-serving-check.mjs) · [分类与计时核对](../../scripts/experiments/minimal-session-storage/message-queue-report.mjs)

默认上限的两轮分别列在斜线两侧。各列为独立统计量，单位毫秒。

| 记录 | 每轮样本数 | Kafka 写入确认至 JS 入队 p50 | 入队 p95 | 入队 p99 | 批次开始至该条处理返回 p50 | 同阶段 p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 仅更新流式草稿 | 20,160 | 2 / 2 | 84 / 250 | 681 / 464 | 5 / 7 | 54 / 67 |
| 工具调用正文 | 19,200 | 3 / 3 | 81 / 265 | 654 / 467 | 14 / 20 | 73 / 86 |
| 工具结果正文 | 19,200 | 2 / 2 | 77 / 238 | 729 / 452 | 16 / 23 | 85 / 94 |
| 最终回答 | 960 | 3 / 3 | 91 / 216 | 652 / 472 | 12 / 15 | 58 / 85 |
| 正常封口 | 960 | 3 / 3 | 141 / 222 | 644 / 453 | 34 / 52 | 161 / 183 |

工具结果的分段 p99 及整轮吞吐如下。不同阶段的 p99 通常对应不同的消息，不能相加。每个分区在一个批次结束后才继续同分区的下一批。

| 每分区上限／轮次 | 确认至 JS 入队 p99 (ms) | 入队至批次开始 p99 (ms) | 确认至处理返回 p99 (ms) | 可见消息/秒，含排空 | 最后投放后排空 (s) | 同时缓冲记录峰值，所有分区合计 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 256-1 | 729 | 339 | 946 | 401.0 | 2.25 | 676 |
| 1024-1 | 28 | 1,278 | 1,322 | 368.8 | 10.78 | 1,434 |
| 1024-2 | 16 | 409 | 450 | 392.5 | 4.29 | 821 |
| 256-2 | 452 | 458 | 731 | 374.8 | 9.08 | 761 |

每轮 19,200 条工具调用中，有 18,083 至 18,826 条的 Kafka offset 晚于各自分区的第一条封口，四个分区都观察到了这种交错。在第一轮默认上限下，按分区分别计算可见消息的入队 p99 得到 191、992、79、232 毫秒。等待由同分区前序工作传递，各分区仍共享 Projector 和 PG 资源。

扩大队列后，工具结果入队的 p99 两轮都缩短。确认至处理返回的 p99 一轮高于两次对照，另一轮低于两次对照；在这个固定投放率下也没有一致的吞吐提升。维持候选默认值 256。四轮负载均排空。第一次 1,024 条实验在计时结束之后的子 Agent 定向 Stop 检查超时，第二次相同上限与两次 256 条检查均通过，尚不能据此判断故障原因。仪表校准轮因验收器读取了过多日志而退出，已改为读取关机摘要的末尾，该轮未计入表格。

## 复现

历史回环命令从 [Git 提交 1a3ec83e](https://github.com/cookerpapa/pi-managed-agents/tree/1a3ec83e) 复现。使用同一提交构建 #52 基础角色镜像。以下构建只替换隔离环境里的 Projector。传入的编译镜像需要 Debian Bookworm、g++、make 和 Python 3，Node 24 的头文件和 npm 随本地 Node 安装提供。试验使用本机三副本明文 PLAINTEXT Kafka。生产 TLS、认证、压缩能力及多平台打包须单独验证。

```bash
trial=scripts/experiments/minimal-session-storage/native-queues
out=$(mktemp -d)
tag=pma52-budgeted-poll
image=pi-managed-agents/segment-projector:pma52-queue-trial
"$trial/build.sh" "$out" "$BUILDER_IMAGE" "pi-managed-agents/segment-projector:$tag" "$image"
export TSX_TSCONFIG_PATH=packages/control-plane/tsconfig.json
export PI_CLOUD_TRIAL_NATIVE_ADDON="$out/package/build/Release/confluent-kafka-javascript.node"
export PI_CLOUD_TRIAL_NATIVE_PARTITION_QUEUES=1
exp=scripts/experiments/minimal-session-storage
node -r "./$trial/load.cjs" --import tsx "$exp/check-projector-partition-transfer.mjs"
node -r "./$trial/load.cjs" --import tsx "$exp/check-projector-partition-transfer.mjs" replacement-first
node -r "./$trial/load.cjs" --import tsx "$exp/partition-pressure-study.mjs" --compare-queues
export PI_CLOUD_CHECK_PROJECTOR_IMAGE="$image" PI_CLOUD_CHECK_TURNS=960
export PI_CLOUD_CHECK_PG_CPUS=2 PI_CLOUD_CHECK_WORKER_SLOTS=64 PI_CLOUD_CHECK_ARRIVALS_PER_SECOND=10
# Set PI_CLOUD_CHECK_MIXED_TAPE to the same captured Pi trace for both runs.
node --import tsx scripts/run-independent-session-serving-check.mjs "$tag" --load --mixed --native-partition-queues
node --import tsx scripts/run-independent-session-serving-check.mjs "$tag" --load --mixed --native-partition-queues --profile-terminal-queue
for limit in 256 1024 1024 256; do
  PI_CLOUD_CHECK_QUEUE_RECORDS=$limit node --import tsx scripts/run-independent-session-serving-check.mjs "$tag" --load --mixed --native-partition-queues --profile-message-queue
done
node --import tsx scripts/run-independent-session-serving-check.mjs "$tag" --load --mixed
node --import tsx scripts/run-independent-session-serving-check.mjs "$tag" --load --large-answer --native-partition-queues
node --import tsx scripts/run-independent-session-serving-check.mjs "$tag" --load --stream-owners --native-partition-queues
```
