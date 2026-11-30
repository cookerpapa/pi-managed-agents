# #52 Projector 原生分区队列实验

同一台 Projector 上的一个 Kafka 消费者可以持有多个分区。实验配置为每个分区保留 librdkafka 自己的取数队列。JS 一次从有余量的分区读至多 32 条，每取一条就按实际字节计入该分区和进程的预算。分区用完额度时，跳过该队列，继续读其他分区。整个进程的额度用尽时，所有队列都要等。原 group member 继续 poll 公共队列，负责入组、移交和确认。派发许可及事务性发布继续使用这同一个 member。

采用 librdkafka 2.15.1 公开的分区队列能力。锁定的 Confluent Node 客户端 1.10.1 没有公开对应的 JS 方法，因此在隔离镜像给同一个原生客户端增加了三个方法，用于取得队列、非阻塞读取、释放队列。原生预取的字节目标按 Topic 总分区数分摊；单次 broker fetch、活跃批次、V8 和原生库都会另外占用内存。生产依赖和发布镜像继续走现有配置。[librdkafka 的分区队列说明](https://github.com/confluentinc/librdkafka/wiki/FAQ#what-are-partition-queues-and-why-are-some-partitions-slower-than-others)

Rust 的 rust-rdkafka 已公开同类队列 API。Pi Managed Agents 的 Projector 现有事务会把原生 group member 传给生产者，单独加一个消费进程会改变这条授权链。实验选择在既有 Node 客户端暴露队列，并同时验证只靠这个 member 能完成接管和事务发布。后续若上游 Node 客户端提供同等接口，可替换实验绑定。[rust-rdkafka 分区队列接口](https://docs.rs/rdkafka/latest/rdkafka/consumer/struct.StreamConsumer.html#method.split_partition_queue)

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

## 复现

在仓库根目录按当前提交构建 #52 基础角色镜像。以下构建只替换隔离环境里的 Projector。传入的编译镜像需要 Debian Bookworm、g++、make 和 Python 3，Node 24 的头文件和 npm 随本地 Node 安装提供。试验使用本机三副本明文 PLAINTEXT Kafka。生产 TLS、认证、压缩能力及多平台打包须单独验证。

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
node --import tsx scripts/run-independent-session-serving-check.mjs "$tag" --load --mixed
node --import tsx scripts/run-independent-session-serving-check.mjs "$tag" --load --large-answer --native-partition-queues
node --import tsx scripts/run-independent-session-serving-check.mjs "$tag" --load --stream-owners --native-partition-queues
```
