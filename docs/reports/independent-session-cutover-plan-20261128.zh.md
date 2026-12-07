# #52 独立 Session 上线实施方案

## 按 Session 统一观察与派发

2026 年 12 月 7 日定案，待在 v64 之后统筹实施。观察器是一种可横向扩容的服务，每个副本托管多个 Session 循环。同一逻辑 Session 同一时刻只有一个循环。Projector 按分区准入和投影，投影事务关闭 `synchronous_commit`。PG 返回提交成功后，Projector 发布可重新取得的观察上界，并以 Session 和位置提醒观察器。观察器内部的处理函数接管原 Tool host、会话管理控制器和控制观察器的工作。资源管理器负责物理分配、撤销与回收。固定 Guest 负责运行 Bash 等本地工具，HTTPS 完成入口负责交付原回包。 [ADR-0397](../adr/0397-session-observation-and-dispatch.md)

### 观察什么

以 **逻辑 Session ID、来源日志身份、分区、offset、批内序号** 定位。Projector 只交出已通过准入的事实。同一 Kafka 记录可能同时包含输入采用、多个工具意图或控制回执。按原批次的语义顺序分出稳定槽位，重放得到同样的槽位。现有意图行够用的字段直接复用。缺失的原回包 Topic、截止时间、路由授权和版本等只补到对应的内部分派记录。参数可引用同一笔投影中原来的 Pi 提议，图片和文件字节沿现有引用交付。

| Session 日志来源或已投影证据 | 观察器的处理 |
| --- | --- |
| `durable_commit.workspaceOperations` 中的 `execute`，包括 `read`、`write`、`edit`、`bash`，对应 `pma.tool-intent` | 同步登记领取，再按原授权取得或创建沙箱绑定，向固定 Guest 提交。收到 Guest 接单确认，或按明确未开始、结果未知向原 Topic 回报失败后，继续同一 Session。正式结果照常由 Guest 经完成入口回给 Pi。 |
| `durable_commit.workspaceOperations` 中有原生 abort 证据的 `cancel` | 按原操作 ID、原绑定和 Guest boot 处理取消。聊天 Stop 保留此前约定的行为，已获准操作沿自己的期限收尾。 |
| `durable_commit.tools` 中的个人或组织 **MCP 调用**，对应 `pma.tool-intent` | 核对当前连接授权和该工具的版本。以已登记的操作向原连接尝试一次。进入发送流程或处理完派发失败后继续观察，最终结果另行回包。连接变更、授权撤回和不确定结果沿用现有错误语义。 |
| `durable_commit.tools` 中的普通平台工具，含 `skill(read/list/inspect)`、`publish_skill`、`show_image`、`generate_image`，对应 `pma.tool-intent` | 按已选发布版本路由到同一进程的处理函数，继续检查版本保留和显式禁用。Skill 读包使用模型请求选定的版本。需要沙箱的操作走绑定，外部或有副作用的调用采用先登记再交付。平台工具新增时一并声明自己的交付边界。 |
| `durable_commit.tools` 中的 `subagent`，对应 `pma.delegation` | 按原操作 ID 复用回执。在同步事务里创建 child Session，按 fresh 或 branch 建历史范围，登记父调用位置、目录快照引用和开场信。事务提交后即可回孩子标识。 |
| `durable_commit.tools` 中的 `send_message`，对应 `pma.tool-intent` | 按原授权投递到目标 Session，投信、操作回执和发送方观察位置同事务提交。受理规则沿用现有 steer、follow-up、暂停和开轮逻辑。 |
| `durable_commit.tools` 中的 `schedule`，对应 `pma.tool-intent` | 原计划查询及写操作进入同一处理函数。计划变更、操作回执和观察位置同步结算。计划到期仍由服务内的定时模块投信，遵循原重叠策略。 |
| `durable_commit.tools` 中的 `skill(install/uninstall)`，对应 `pma.tool-intent` | 按目前的调用授权更新安装设置，目录修订、回执和观察位置一起提交。用户级及会话级安装范围、运行中目录刷新及旧版本 GC 仍按各自议题评审。 |
| `durable_commit` 中的 `source_input_id` 与匹配的原生 `placed` 提交 | 核对原信件 ID 和回执，同步结算采用、附件保护交接及已读通知。来源包含用户、Agent 和定时计划。 |
| `durable_commit` 中的 `pma.compact-request` 与 `compact_request_id` | 同步结算手动 `/compact` 的信箱采用。选区、重试和摘要继续由 Pi 历史记录重建。网页依据正式摘要或原生任务的终局证据显示压缩结果。 |
| `work_finished` 的完成或失败，形成有效 `pma.writer-seal` | 同步结算 Turn、释放租约、按信箱资格接续工作。沿用缺失目录、开发机确诊故障及弹性沙箱回收计划的处理。 |
| `execution_seal` 的故障封口，形成有效 `pma.writer-seal` | 关闭原代际，释放旧租约，同步安排同一 Turn 的接手。继续保留原工作环境授权和已获准工具的结果未知语义。 |
| 可信 Stop 以 `execution_seal` 刊登，携带 `turn.cancelled(user_request)`，形成有效 `pma.writer-seal`，或故障封口后的有效 `pma.late-seal` | 按原工作和信箱截止结算 Stop、退回未采用的用户信、暂挂 Agent 信、跳过对应计划信。正常结束后的迟到 Stop 沿用原裁决。诊断性的迟到封口留在历史，事件选择器只取有效的控制事实。 |
| `history_prune`，形成目标 Flow 上的 `pma.history-prune` | 同步切换可写 Flow，退休受管后继子树，登记历史 GC 和成功回执，解除裁剪预留并复核待发信。GC 继续核对共享引用、七天宽限和 Kafka 最早可读位置。 |

表内依据为 [Worker 消息封装](../../scripts/experiments/minimal-session-storage/workspace-operations.mjs#L98)、[工具意图投影](../../scripts/experiments/minimal-session-storage/ready-projection.mjs#L590)、[会话命令路由](../../scripts/experiments/minimal-session-storage/independent-session-runtime.mjs#L989)、[输入和压缩结算](../../scripts/experiments/minimal-session-storage/seal-settlement.sql#L12)、[Stop 结算](../../scripts/experiments/minimal-session-storage/ordered-stop.sql#L89)及[裁剪接入](../../scripts/serving/independent-session/migrate.mjs#L143)。

聊天正文、原生任务和文档记录、正式 Tool Result、目录选版提示及流式草稿仍走历史、恢复和展示路径。Tool Result 由 Pi 采用后成为正式正文。通用运行时还定义 `agent_event`、`path_probe`、`session_activity` 和 `control_change`，以 v64 独立消费入口实际支持的外层消息作为切换合同。计时到期、附件回收、目录管理 API、网页手动 Fork 和同步入信保留各自入口。手动 Fork 可以复用观察器服务里的分叉逻辑。 [独立消费入口](../../scripts/experiments/minimal-session-storage/independent-session-runtime.mjs#L722) · [通用日志协议](../../packages/runtime-core/src/kafka-accepted-fact.ts#L66)

### 循环、持久化与故障接手

```text
while 当前副本拥有 S 的观察权:
  从已证实的投影范围取 S 的下一条观察事实
  没有可办理事实时归还观察槽位
  switch 已获准事实类型:
    case 工作区工具、原操作取消、MCP 或普通平台工具:
      同步登记派发资格并推进游标
      等到该类工具的接单边界，或完成派发失败回包
    case subagent、send_message、schedule、Skill 安装或其他 PG 命令:
      同步办理命令、登记回执并推进游标
    case 输入或压缩采用、正常或故障封口、Stop、裁剪:
      同步结算控制事实并推进游标
```

1. **按 Session 唤醒。** 合并同一 Session 的通知，并把其他 Session 交给池里的其他循环。启动、重连和低频补查时，从分区的可证上界内分批找出尚未处理的 Session。使用消息的选择索引和各 Session 的持久化位置重建待办集合。发现扫描可在内存中合并，发现进度不能让一条未处理事实在重启后失去候选资格。空闲循环归还容量，绑定缓存留在副本里。
2. **领取时核对所有权。** 由 PG 持有分区观察器任期，正常移交或异常接管时变更。同一同步事务内以与换手互斥的方式核对任期，并比较 Session 位置。存储位置须等于循环所读的旧位置，且严格小于逐条选定的新位置。位置允许有间隔，并保留完整批内序号。条件失败，结束该 Session 的旧循环。通过后根据动作选择提交边界。
3. **PG 动作一起办结。** 采用信件、创建孩子、投信、登记计划、封口和裁剪等，业务变更、已有幂等回执及观察位置在一个同步事务提交。跨 Session 的动作复用固定锁序。回包丢失可按同一操作 ID 重发已保存结果。
4. **外部动作先登记后派发。** 持久化原操作身份、派发决定和位置，收到同步提交确认后再做外部交付。库内事务在网络等待前结束。Guest 接单或失败已处理才取下一条。MCP 适配器区分进入本地队列、提交到传输和收到远端结果。观察循环等到提交到传输或明确失败的边界，最终结果沿原回包路径返回。确认未交付和无法确认交付继续使用各自的错误码。接单后执行可以重叠。
5. **换手采用已定的尽量派发语义。** 正常换手等待旧循环处理完正在交付的一笔。异常换手先更换任期，旧副本此后无法取得新的派发资格。原已领取的调用从旧副本中途恢复、已发后无确认，或根本未发的情况一律按结果未知处理。新副本接着读下一条，未改派原操作。Guest 在接纳新任期的第一笔有效操作时更新该 Session 任期，之后拒绝旧任期的迟到请求。旧操作可能先到，或先到一个尚未看到新任期的目标。该窗口已接受。跨目标的 MCP 调用同样保留不确定性。

同一 Session 的 Stop 结算可能排在一次慢接单之后。派发等待受原调用截止时间约束，接单后的进程耗时独立于这个边界。控制面受理 Stop 后尽快通知 Worker 中断的路径继续提供即时反馈。验收分别量受理到中断、受理到观察结算这两段。

执行处理函数从已经获准的意图取原调用身份，按租户、工具版本、实际资源和业务权限复核。迁移时退役旧服务入口重复验证 writer 或租约来确认工具准入的路径。封口结算仍会在其控制事务中锁住待释放的租约。

### 实施与验收顺序

1. **先固定合同。** 将表内事实的来源、批内顺序、必要载荷、终局与重试规则落成一份 #52 测试矩阵。准备好原意图与回包位置的回读，复用已有消息引用保护。先确保封口、裁剪和 GC 在观察器滞后时仍保留未处理事实。无有效观察上界时等待 Projector 的当前分区恢复证明。Projector 断开 PG 或重新分配时使旧上界失效。
2. **一起打通观察循环和执行边界。** 提取现有控制事务、操作回执和执行适配器到服务内处理函数。并行观察时，Guest 的 SQLite 接单顺序按逻辑 Session 和来源日志保存任期与 `(offset, 批内序号)`。现有 Tool host 的 `202` 只确认其队列接收，验收使用实际 Guest 接单或明确失败。绑定缓存沿用有界执行侧缓存，派发前的绑定修订核对按既有撤销合同处理。执行分支直接使用受控 Guest、MCP 和资源适配器。测真实 Cube、BoxLite 和固定 HTTPS 回包。
3. **整版替换旧路径。** 从同一 #52 分支构建配套镜像。排空旧 writer、外部派发、回包和分区观察，记录可以证明已处理的旧源边界，再迁移为 Session 进度的起点。旧的已批准外部操作不得因迁移被重新领取。完成新角色切换后，移除 Projector 的旧派发连接和外部效果确认，退役独立 Tool host、旧会话命令进程与其控制观察游标。同步更换部署、权限和路由。投影恢复与 Kafka 源位置仍按自己的协议工作。历史共享、已有回执、账号、配置和工作区保留。
4. **故障验收通过后测吞吐和长尾。** 先交错同一 Session 的 Bash、MCP、subagent、schedule、已读、封口和裁剪，再让同分区另一 Session 的 Guest 接单刻意变慢。验证同一 Session 的派发边界有序，其他 Session 能继续，停止和裁剪的控制结算正确。复现最后一次提醒丢失、PG 崩溃及异步投影回滚、旧副本延迟唤醒、领前崩溃、领后未发、Guest 已接单但回执丢失、旧新任期的两种到达顺序、同记录多次调用以及独立 Fork 的共享引用。覆盖 v64 排空升级和回收临界点。用现有配套基线比较可见消息每秒、同分区健康会话的 P95/P99、PG 同步事务与 CPU 成本，以及恢复时需要重扫的范围。验证后再进入 #52 的匹配发布流程。

### 观察器基础的首批验收

隔离 PG 已验证 Session 游标的条件更新、批内序号和旧观察器任期拒绝。业务处理失败时进度随事务回滚。一个 Session 等待工具接单时，同分区的另一个 Session 能继续提交。正常移交先让原循环交付当前调用，新任期从下一条继续。Guest SQLite 已验证按租户与 Session 保存任期和来源位置，同一 offset 的不同调用按批内序号接单，旧任期在新任期接单后被挡住。资源执行端提供等到 Guest 接单或失败回包处理完成的调用入口。子 Agent、发信、计划及 Skill 安装处理可在调用方的 PG 事务里结算。双 Worker 的配套镜像回归通过 Skill 目录更新、子 Agent 继承及 MCP 撤权。

投影上界的获取已从原控制观察入口提取，丢弃来自旧 PG 实例或与当前分区所有者不符的响应。定时投信回归通过两种重叠策略、正式回包、重复暂停和回执写入失败回滚。

### v65 工具意图与按 Session 补查

新获准的工具意图与原生任务在同一关闭同步提交的事务写入。意图只增加作用域、原回包位置、截止时间及版本引用。原生任务保有参数。取消和子 Agent 恢复使用各自的来源位置。v64 的旧意图通过升级和重放保留原样，已有派发描述的 v65 记录拒绝相同位置的内容变更。

副本在 PG 登记短期成员资格，再分配 Kafka 来源分区。换手时原副本停止领取，等待已有交付，再释放任期。补查直接用当前 Projector 证实的范围和每个 Session 的观察位置。隔离联调有意漏掉 Bash 提醒，并锁住旧观察器的游标表。新循环仍找到已投影的 Bash，用原 Topic、调用 ID 和截止时间交付结果，再结算同一 Session 的封口。Guest 接单的 HTTP 合同区分本地排队和实际交付边界。副本换手已用真实 PG 验证。

Kafka 最早可读位置推进后，观察器继续按各 Session 游标查 PG，从切换位置扫描到当前 Projector 确认的上界。回归用真实 PG 游标模拟换副本后 Kafka 从 103 起可读，待办的 102 和 103 仍按顺序结算。生产切换还要接上普通工具与 MCP 的发送路径，验证整组控制及工具处理，再停用原派发入口。v65 目前仍由原角色服务，实际观察循环在隔离验收中启用。

### v66 统一观察器配套运行

安装器在排空的安装上登记一次切换位置。Projector 与控制进程在启动时读取同一条 PG 配置。启用后，Projector 继续投影、发送网页事件和合并的唤醒提示。统一观察器通过原 Tool host 的进程运行，同时承载命令清单、目录管理、计划触发及命令回包。会话派发从已投影事实读取，原 Projector 派发和旧控制观察入口退出运行路径。

观察器本地执行当前普通工具。MCP `tools/call` 请求体完整交给传输端后，同一 Session 可以继续观察下一条。Workspace 工具等 Guest 接单或故障回报。已领取操作出现不确定结果时沿原回包标识结算，接替副本从 Session 游标续读。隔离的配套进程已通过 Bash、Skill、子 Agent、MCP 权限、定时计划和并行 MCP 的回归。第一个 MCP 回包被刻意扣住时，第二个调用仍能抵达远端。旧入口有活跃 Worker 时切换被拒绝，排空后写入切换位置，同一会话由统一观察器处理下一轮。隔离远端只收到切换前后各一次 MCP 调用。

隔离入口使用 `run-independent-session-serving-check.mjs <tag> --load --unified-observer --workspace-first-binding`，`--scoped-directories` 可复验目录与子 Agent，`--unified-mcp-order` 验证同一 Session 的发送边界，`--flow-history` 验证裁剪、子树、邮件和 Kafka 轮转后的物理回收。排空切换入口在同一候选镜像上运行 `--load --verify-observer-cutover`。迁移程序仅在显式设置 `PI_CLOUD_ENABLE_SESSION_OBSERVER=1` 时登记切换。统一进程的命令端口使用 `PI_CLOUD_SESSION_COMMAND_PORT`，默认 4320，工具清单继续使用配套 Tool host 端口。生产切换仍待完成。

`7953a5e9` 构建的配套镜像通过 `--load --unified-observer --owned-cube-files` 实机验收。通过 `PI_CLOUD_RUNTIME_DIRECTORY` 使用现有 K3s 部署配置，由 `PI_CLOUD_CHECK_COMPLETION_ADDRESS` 指定一次性 Guest 可达的测试 HTTPS 接收地址。观察器为真实 Cube Guest 派发 write、edit、read、bash，读回修改后的文件。按 Stop 后，已接单的第五个 Bash 继续完成。共收到五份 HTTPS 工具回包，测试确认 VM 删除、临时卷和测试 Workspace 清理完成。该验收使用临时物理绑定和隔离 PG、Kafka，正式资源管理器的分配和生产切换另行验收。

### v67 退役旧派发与结算

独立 Session 的新版安装统一从 PG 观察并派发。Projector 移除了旧的工具派发分支，工具进程移除了旧 Workspace 转发入口，独立命令 HTTP 接单角色退出构建清单。打包时一并移除基础镜像中的旧入口文件。历史版本的普通工具仍按固定版本调用。配套服务验收运行统一观察器。旧架构的回环实验源码留在 [Git 提交 1a3ec83e](https://github.com/cookerpapa/pi-managed-agents/tree/1a3ec83e/scripts/experiments/minimal-session-storage)，迁移验收通过上一版镜像复现。

匹配迁移利用排空的 v66 安装验证切换位置，再移除旧 `control_seal_positions` 表和分区结算函数。此前已结算的 Agent 输入在保留的历史及 Fork 中仍可展示。新版同时处理临时回包错误和确定的投信拒绝。前者沿原 Topic 与操作 ID 重发同一结果，后者把错误回包与观察位置一起提交。已预留故障封口 ID 的 Turn 仍可结算排在实际封口之前的命令。

升级验证使用 `run-independent-session-serving-check.mjs <v67-tag> --load --verify-observer-cutover` 和 `PI_CLOUD_CHECK_OBSERVER_PREVIOUS_IMAGE=<v66-tag>`，在隔离环境先运行 v66、排空并升级，再启动 v67。新版并行 MCP、计划和拒绝回包使用 `--load --unified-mcp-order`，PG 崩溃后的控制结算使用 `--load --control-seal-observation`，真实 Cube Workspace 工具使用 `--load --owned-cube-files`。

隔离验收在升版后核对旧表与旧结算函数已删除。旧入口和新观察器分别完成一次 MCP 调用，远端共收到两次。两次 PG 崩溃后，正式采用和封口仍从 Session 游标结算。另验证了回包重试时工具只执行一次，以及预留故障封口时投信拒绝能够先落库。真实 Cube Guest 收到 v67 观察器派发，完成四种 Workspace 工具及 Stop 前已接单的第五个 Bash，共交付五份 HTTPS 回包。

## v55 用户投信与侧栏顺序

在同一笔 PG 事务里，新插入的用户 input、steer 或 follow-up 用信件的 `accepted_at` 推进 `public.sessions.last_active_at`。带附件和纯文字的用户投信都先锁公开 Session，再锁逻辑 Session，和裁剪的锁顺序一致。重试复用原回执。裁剪观察仍更新 `updated_at`；活动时间只由用户投信维护。升级根据保留的用户信件及创建时间初始化已有行。

隔离的 v54 → v55 配套服务验收覆盖了列表排序、并发重试、拒绝及回滚、Agent 与定时投信、有附件与无附件的并发锁顺序、正常封口、裁剪和手动压缩。复现用 `run-independent-session-serving-check.mjs <v55-tag> --load --sidebar-activity`，从旧版升级时设置 `PI_CLOUD_CHECK_QUEUE_UPGRADE_FROM=<v54-tag>`。[字段盘点与目录快照](independent-session-schema-review-20261203.zh.md#v55-侧栏排序与-session-字段总览)

## v54 会话目录、工作区与沙箱选版

**会话目录。** Agent 的 Skill 安装与卸载只作用于发起调用的 Session。市场支持选择一个会话或设置用户默认。Worker 提交创建子 Agent 的工具意图时，先持久化一份按内容复用的目录快照，再在意图中携带摘要键。控制器与孩子的首信同事务登记快照引用。用户调整全部会话的默认后，未在孩子本地覆盖的包跟随变更；父 Agent 后续只改自己时，孩子沿用提交时的选择。MCP 的远端连接独立存在，用户明确允许委派的连接才随父目录传给孩子；执行端在远程调用前重新检查当前授权。

**工作区。** 文件浏览、上传和传输的授权读取逻辑 Session 授权，缺少授权的会话在网页标记为未分配。Fork 回执、工作区统计及删除计数使用有效设置，执行视图按 Turn 的工作区取项目。整工作区删除走已有公开入口，忙碌判断仍按在途 Turn 的授权。文件原件处理和项目外键的后续设计另行评审。

**沙箱。** 建 Turn 时不选版。资源管理器发布该资源域的当前镜像版本，需要新建弹性 VM 时在预留事务记录环境，重试与复用读回原分配。托管开发机使用机器自己的环境。先观察到封口时按逻辑计算身份保留回收期限，物理分配出现后与原计划关联。升级先识别仍在用的旧分配，保留其实际环境，再清理旧 Turn 授权里的版本字段。本次保留公开 Session 的状态、时间及行版本和现行侧栏排序。用户默认从 V1 切为 V2 时，孩子随默认切换；孩子自己明确禁用后，后续默认变更持续尊重本地选择。

复现入口为 `run-independent-session-serving-check.mjs <tag> --load --scoped-directories`（两台 Worker，每台一个槽）、`--load --prune-upgrade --workspace-ownership`（从 v53 配套镜像升级）及 `turn-allocation.integration.spec.mjs`。真实 Cube Guest 文件通路使用 `--load --owned-cube-files` 和隔离的测试工作区。

**提交验收。** 对代码提交 `a8c59067` 从干净工作树重建六个配套角色镜像。隔离 PostgreSQL、三副本 Kafka 和两台各一槽的 Worker 实测：创建孩子的意图已落库、注册仍被阻塞时，父 Agent 修改本地 Skill，孩子随后取得原版本。用户将全会话 Skill 从 V1 变为 V2，孩子跟随；孩子自行禁用后再改全局默认，孩子仍禁用。获准的子 Agent 使用测试 MCP 远端，撤回委派后授权消失。换机重放时只创建一个孩子，继承截止为原请求的第 9 条 Entry，重新投递得到同一回执。

同一组镜像通过 v53 排空升级和跨项目改绑，工作区列表、删除回执、Fork 回执与文件请求地址一致。资源回归覆盖正常、换 Worker 和封口先到三种时序；新分配选当前发布，已有可复用分配保留其实际版本。另在独占测试 Cube VM 上执行 write、edit、read、Bash 并收到五份 HTTPS 回包，Stop 时没有取消路由查询。BoxLite 在这轮覆盖客户端契约，未进行真实 BoxLite VM 联调。本轮未切换生产入口。

## 会话管理控制器的分工

v54 的已验收分工见下文。后续匹配切换的角色归属见[按 Session 统一观察与派发](#按-session-统一观察与派发)。会话管理控制器接收子 Agent 创建与发信、定时投信、Session 的 Skill 安装卸载和 MCP 启停。创建意图引用父 Agent 提交调用时的有效目录。控制器在同一 PG 事务登记孩子、孩子的初始目录引用和开场信，再返回孩子身份。重试复用既有结果。孩子随后独立管理自己的 Skill。MCP 只传递用户准许委派的连接引用，执行时仍核对当前授权。远端 MCP 请求交给 MCP 执行器，Skill 需要工作区文件时交给工作区执行端。v54 的 Session API 将管理命令送到同一会话管理控制器，MCP 凭证在入口加密。

沙箱选版已定。T17 开始时默认 V1，首次 Bash 到达时默认 V2：需要新建弹性 VM 就用 V2；命中仍可复用的 V1 实例就沿用 V1。版本由资源管理器在预留物理资源时记录；Turn 只冻结逻辑执行授权，工作区提供文件和目录。v53 仍在开轮时选版。迁移须一起改首次绑定、幂等重试和依赖旧版本字段的回收判断。[绑定时选版](../adr/0394-observed-compute-and-session-defaults.md#environment-selection-at-binding)

v53 物理删除公开 Session 上的展示和信箱计数，网页以当前可写 Flow 的正文进度拼接草稿。状态和行版本的审查已分别验证了封口观察窗口与旧信箱通知。[升级与审查记录](independent-session-schema-review-20261203.zh.md#v53-公开-session-的展示与信箱计数)

v51 将裁剪事实保存在目标 Flow。v50 把“删除后继”接入 Session Kafka 分区和控制观察器，回收已裁历史前核对 Kafka 的实际保留边界。资源撤销、Session 其余字段和 Skill 版本回收的评审另列。[设计决定](../adr/0394-observed-compute-and-session-defaults.md)

2026-11-28 · #52 候选实施中，目标存储尚待整体验收 · 分支 `integrate/independent-session-runtime` · [GitHub #52](https://github.com/cookerpapa/pi-managed-agents/issues/52)。早期运行基线为 `fcae7dee`。11 月 29 日修订了分区恢复、封口与流式输出的实施顺序，以及第 5 节的个人目录规则。

v52 已为每个来源 Flow 使用一个截止位置，冷读、缓存及 GC 已切换，`flow_segments.last_entry` 已移除。网页点击和原模型请求均定位到原始历史行。[Pi 追加顺序与分支截止审查](independent-session-schema-review-20261203.zh.md#branch-子-agent-的继承截止位置)。

## v51 裁剪记录与整会话删除

裁剪受理时，控制面验证用户选中的完整位置，准备目标 Flow 的共享前缀，预留源 Session 和将被删除的受管子树。用户重复提交已受理的信仍可读回原回执，新用户输入和手动压缩在裁剪期间返回冲突。Agent 和计划给保留会话的来信可以先入信箱，观察结算后才在新 Flow 开工。已运行的孩子使本次裁剪在发布前返回冲突。未领取的孩子在预留期不能被 Worker 领取。手动 Fork 可以继续持有旧历史。

Projector 在 F2 追加内部裁剪行，记原 Flow、逻辑 Session、含锚点的保留位置、已关闭代际、操作 ID 和原 Kafka 坐标。分区观察器以同步事务切换可见 Flow、删除已预留的子树、登记 GC 并解除输入限制。冷准入、草稿恢复及封口使用当前 Flow 的裁剪记录，表中移除了 `retired_flow_fence`。排空升级时，有原始裁剪行的当前分支沿用原记录与来源坐标；只剩旧下限时写一条明确标注导入的内部记录，来源 offset 留空。旧版仍待结算的请求在升级事务中准备新分支，已投影的位置保持不变。

整会话删除通过控制面的同步事务移除逻辑和公开 Session 行，同时登记旧 Flow 的回收工作。已启动的执行必须先封口，独立 Fork 保留自己的引用。GC 只领取已登记且到期的 Flow。用户新建但从未说过话的 Session 和它的可写 Flow 可以一直存在。删除后的地址不接受普通 Kafka 消息，即使旧 Worker 在新的 Kafka 位置发来一个新操作。历史正文保留期间，网页已经不能打开该地址。[契约](../adr/0380-session-history-retirement.md#destination-history-and-intake-during-pruning)。

对应的镜像验收入口为 `--load --flow-history` 或 `--load --cursor-gc`。配上 `--prune-upgrade` 和 v50 镜像可验证排空升级，`--browser-positions` 验证网页位置。测试用的是隔离 PG、三副本 Kafka、真实服务进程和模拟模型；GC 的七天宽限通过调整测试库到期时间推进。

验收中，观察器暂停后 F2 已有裁剪行，网页仍显示 F1，另一个页面发来的用户信返回 409，信箱没有新增这封信。观察器恢复后，原先排队的 Agent 信和定时信都在 F2 被采用。运行中的孩子阻止整笔裁剪，随后重试只删除被裁的孩子，保留从它手动 Fork 出来的会话。整会话删除还覆盖了三个真实地址：从未写过正文且保留的空会话、刚删除的空会话、已完成过一轮再删除的会话。GC 清理后，冷 Projector 拒绝最后一个地址上在 Kafka 新位置出现的 Bash 意图。该项检查未切换生产流量。

## v50 有序裁剪

公开裁剪接口锁定空闲 Session，预留一个维护代际和目标 Flow，然后向该 Session 的 Kafka 分区发布同一操作 ID。维护代际不占用 Worker。请求进程在发布前退出时，会话命令服务接着发布。Projector 用普通异步提交把裁剪事实写入原 Flow 的内部历史；同一操作的再次发布仍指向原来的事实位置。控制面在原有分区范围观察事务里固定共享前缀、切换 Flow、保存已关闭的代际、登记回收和成功回执。客户端重试原请求键可以取回该回执。匹配安装的数据库拒绝绕过观察事务的直接切换。

后台回收读取实际 Kafka 集群和 Topic 的标识。每次扫描针对有到期工作的分区取一次最早可读位置。假设裁剪在 101，最早可读位置等于 101 时仍保留；达到 102 且七天宽限已过才检查可回收内容。共享历史继续按引用保留。多个裁剪触及同一 Flow 时，保留每个来源分区各自的门槛。v49 直接裁剪没有命令位置，排空升级时对尚在队列的回收任务保存各非空分区当时的日志末端，作为保守边界。

验收入口为 `run-independent-session-serving-check.mjs <tag> --load --flow-history`，从 v49 升级另加 `--prune-upgrade` 和旧镜像标签。验收使用隔离 PostgreSQL、三副本 Kafka、公开 Session API 和真实 Worker，模型使用测试服务。保持观察器的进度行上锁，可以分别检验投影落库、网页仍见原历史以及 API 返回成功这三个时刻。真实 Kafka 最早位置等于裁剪位点时回收仍被挡住；超过后回收了旧 writer 和裁剪记录。重启 Projector 后，把同一旧 writer 的记录作为新 Kafka 消息写入，随后新 Worker 在新 Flow 正常续聊，新 Flow 中旧代际的正文为零。给旧代际一条带全新操作 ID 的 Bash 意图，冷启动投影器也在取得派发许可前拒绝了它。另在没有本地 Turn 的 Fork 上模拟 API 只登记请求就退出，会话命令服务完成补发，维护代际为 1，Turn 数仍为零。该项验收不切换生产流量。[裁剪与回收契约](../adr/0380-session-history-retirement.md#accepted-52-amendment-for-pruning)。

## v49 默认设置与弹性计算回收

v48 到 v49 的隔离镜像升级在旧 Worker 在线时被拒绝，排空后通过。模型和工作区经设置接口变更后，会话列表、详情、环境接口和下一 Turn 都使用新值。环境版本和沙箱规格保存在开轮快照。新 MCP 地址拒绝旧调用。故障接手时 Pi 可能仍持有先前模型任务的工具说明；Worker 在 Models 入口给当前目录中已换地址的工具补充提示，保留原参数。镜像验收中接手模型的第一笔请求看到了提示，旧服务收到零次调用，新服务收到一次。地址和凭据不进入模型提示。

资源管理器在首次预留时登记实际使用关系。控制观察器在最终封口的结算事务里按来源范围查找已批准的普通沙箱意图，设置三十分钟的回收期限。故障接手沿用原 Turn 的绑定，连续工具调用不写续期。回收器重新取得工作区锁，检查同一物理分配和计算环境的其他使用者，再关闭分配。已有预留或回收计划可以先于另一方提交，未确认物理消失的资源继续由资源管理器处理。

验收使用真实 PG、隔离的三副本 Kafka 和模拟模型。资源竞态测试走 Tool host 的 HTTP 入口、实际资源预留和控制观察 SQL，Guest 与物理 VM 创建使用测试替身。两个不同 Kafka 分区共用计算环境时，第一份计划到期仍保留 VM，第二次封口的宽限结束后只关闭一次。测试通过调整隔离库里的截止时间推进时钟。公开 API 的设置回归可用 `--load --session-defaults`，v48 镜像升级同时使用 `--resource-upgrade`。这一轮未切换生产。

提交 `d68f6244` 的镜像另用一次性 Cube VM 运行 `--load --owned-cube-files`。真实 Guest 顺序完成 write、edit、read、bash；读取的文件包含修改后的内容。第五次 Bash 获准后按下聊天 Stop，Guest 最终成功返回，合计收到五份 HTTPS 工具回包。回收计划的三十分钟边界由前述 PG 竞态测试验证。

按 [ADR-0394](../adr/0394-observed-compute-and-session-defaults.md#deferred-review) 保留三个评审点。同一 Turn 在故障接手后连续派发 100 次 ls，复用执行进程最多 256 份的完整路由缓存，未再次建机、读取完整绑定或发起续期。每次交给 Guest 前仍有一条只核对绑定版本、开放状态及工作区可见性的 PG 查询。零 PG 热派发须与最终撤销协议一同验收。

## v47 历史、Agent 已读、管理子树及 Worker 回收

独立会话详情和 SSE 快照携带 `timeline.records`，每条正式消息用本分支可见位置翻页、搜索、跳转。开场输入只用于界面分段。完整文字、图片和工具仍沿用原来的消息投影。活动显示段从已提交的历史找到，每个 writer 在内存复用已定位的开场；历史读取器不再从信箱反查控制 Turn。计划页获取原次投信在可见正文中的位置；已经裁掉的位置不再提供打开入口。浏览器滚动、刷新和 Fork 使用同一个位置协议。

Agent 信在控制侧同步观察正式采用后才显示。历史和导航同时检查来源分区的观察范围，仍存在的原信也须为 placed。普通用户投信继续显示已送达、已读。Agent 投递的实时通知包含来源、输入身份及正文位置，晚于当前画面的采用通知会触发一次重新订阅，按正文原顺序显示。具有 Agent 投递的活动 Flow 在断线重接时重新读取一致快照；纯聊天仍可重放保留的流式后缀。独立 Fork 保留来源、正文和位置。

管理菜单提供停止子树、恢复子树，以及只恢复本会话。固定范围与本次动作登记在同一同步 PG 事务里，只递归同租户及同会话族的管理后代。未开始的排队工作跳过；故障后待接手的工作仍可停止。每个停止目标复用已有的持久发布意图，命令执行器可在 API 重启后补发。现有 outbox 只为管理动作保存原清单与受理回执，单会话聊天 Stop 沿用位置协议。恢复只解除用户暂停，由原入信规则检查能否开工。没有信就保持空闲；重试同一已完成恢复不能解除未来的暂停。

Worker 验证丢失直接通知和不可返回的 Pi 回调。Stop 已发布或本地租约失效，控制侧照常收尾；本地槽位只有执行真正退出才能归还。默认中断后 30 秒仍未退出，Worker 停止领取并进入排空。其余 Session 先自然完成，最多再等待 60 秒。达到上限时终止故障进程，仍在执行的同机工作按原租约和有序故障封口接手。两个时间可分别通过 `PI_CLOUD_WORKER_ABORT_GRACE_MS`、`PI_CLOUD_WORKER_DRAIN_MS` 配置。长模型请求或长工具执行本身不会触发监督器。

隔离 PG 和三副本 Kafka 的验收覆盖两种持锁顺序、两个同时受理的批量请求、只发布一个子目标时重启 API、晚到的恢复、无信恢复、源删除与 GC 后的 Fork、控制观察被阻塞时的在线和刷新视图。真实 Chrome 读两轮、刷新、换 Worker，并点击侧栏停止和恢复。模拟 Worker 丢弃定向 Stop 通知并让其中一个回调永不返回，健康同伴自然结束只使用一次租约；强制排空试验中同伴用第二次租约完成，停止的工作保持 cancelled。[管理与观察验收](../../scripts/experiments/minimal-session-storage/check-session-management.mjs) · [卡住的 Worker](../../scripts/experiments/minimal-session-storage/check-wedged-worker.mjs)

## v46 会话位置与单会话 Stop

12 月 4–5 日复核。控制面在空闲收信时建轮并冻结配置，Worker 领取已有工作。未采用的 Agent 开场信经 Stop 和恢复可以再次开场。故障先到时 Stop 仍可结算同一次工作，正常终局先到保留正常结果。已放行工具可以继续，后续模型看到未确认的执行结果为未知。以上行为沿用 v44/v45 的实现。

v46 替换聊天和计划页 Stop 的公开请求、回执和运行状态。快照把运行状态和 Kafka 位置放在同一次 PG 读取中，SSE 的实际来源位置可以继续推进网页游标。点击捕获当前实时位置，向上翻页不会改变它。一个 Flow 开始前的位置为 -1。当前部署中一个逻辑 Session 固定映射到同一源分区。控制侧按前一个工作终局（含）、本轮终局（不含）解释位置。工作结束已投影且尚未同步结算期间，状态为 settling。投影的 writer_lost 不结束该区间。裁剪后的 Flow 身份防止旧位置重新生效。API 只在真实流式位置可能领先 PG 时读取 broker 的分区末端；网络读取在 Session 锁外。故障与重试复用原服务端命令。升级退役逐点击索引和旧回执里的点击键。

| v46 时的待办（v47 实施见上节） | 核对结果 |
| --- | --- |
| 网页历史完全按消息位置呈现 | Stop 已独立。历史读取器仍为运行中的展示分组回查 `starts_turn` 映射；现有 SSE 历史合并和部分跳转仍使用 Turn。 |
| 子 Agent 信仅在控制侧确认采用后出现在父页面 | 待发队列已过滤 Agent 信。当前实时 `input.placed` 只分发用户与计划来源，历史分页读正式投影。仍须统一在线显示与观察器有延迟时的刷新行为。 |
| 手动恢复、侧栏子树停止和恢复 | 信箱已有暂停开关，主动用户信可续聊。独立 Session 的公开子树命令、侧栏按钮、跨重启固定首次目标及显式恢复与投信的竞争仍待实施和验收。单会话无需为每个点击保存回执。 |
| Worker 停不下来的资源回收 | 已覆盖 Worker 退出、租约接手和在线本地中断。仍须验能够续租但卡住的 Worker、管理通知丢失、本机其他 Session 与槽位释放。 |

隔离 RF3 Kafka 和 PG 验收覆盖旧页首次点击、两个页面重复点击、Worker 丢失且控制观察延后、裁剪后的同 Session 以及 v45 排空升级。一次真实流式停止时，PG 最新位置是 4，客户端已经应用到 7；Stop 用 7 成功冻结半句。Chrome 中实际点下 Stop，公开请求只有 Flow 和 offset，未发送点击键；控制侧结算后按钮切回发送。计划页验证了日报插入正在工作的会话时拒绝停止整轮，日报独立开轮并删除计划后仍可按原位置停止。另一次验收阻塞控制观察，已投影的正常封口让迟到的首次 Stop 返回冲突；PG 故障恢复后，控制侧仍结算原封口，模型请求总数为 1。[双页面与裁剪测试](../../scripts/experiments/minimal-session-storage/check-immutable-opener.mjs) · [流式位置测试](../../scripts/experiments/minimal-session-storage/check-stream-handoff.mjs)

## v45 单会话有序 Stop

Session API 的 `POST /v1/sessions/{sessionId}/stop` 使用工作 UUID 和本次点击的幂等键。API 同步固定这次工作的 writer 代际、命令 ID 与退信上界，然后向 Session 的 Kafka 分区发布控制封口。HTTP 成功回执要求 Kafka 持久确认。若 API 在两次提交之间退出，会话命令执行器重发同一事实；尚待确认的同一工作不能另领新的代际。管理连接在确认后按原租约实例通知 Worker 释放本地等待。普通工具和模型输出不增加操作回执写入。[控制发布](../../scripts/experiments/minimal-session-storage/stop-publication.mjs)

Projector 只追加历史。Stop 先到时直接关闭开放代际，并冻结仍有效的公开文字。正常结束先到时其结果优先。故障先到时，第二条控制 Stop 使用现有迟到封口历史终结原工作，控制观察器在同步事务中结算信箱、工作和观察位置。网页从 SSE 快照和运行状态更新取得原工作 UUID，第一条 Pi 输入尚未采用时也可以停止。已停止的工作无需启动新 Worker 收尾。冷加载按原生截止从现有历史生成模型可见的中断文字和未收到正式结果的工具说明，复用原记录，原工具不会重发。[有序结算和上下文读取](../../scripts/experiments/minimal-session-storage/ordered-stop.sql)

隔离三副本 Kafka 和 PG 的实测中，正常结束在 offset 7，故障封口在 8，随后到达的 Stop 没有覆盖正常完成。另一次故意阻塞控制观察，Worker 已经退出，故障之后的 Stop 自行结束工作；网页只显示一份 32 字节中断文字，后续模型请求包含它，从中断文字 Fork 并删除来源后仍能恢复。两条独立的网页订阅分别在领取前和领取后打开，首条输入尚未采用时看到同一工作，Stop 生效时都收到关闭状态。[故障与 Fork 验收](../../scripts/experiments/minimal-session-storage/check-stream-handoff.mjs) · [双页面验收](../../scripts/experiments/minimal-session-storage/check-immutable-opener.mjs)

v44 安装升级时仍有 Worker 在线，迁移被拒绝；排空后重试，原 Session 的投信暂停状态保留，旧的 `turns.stop_on_resume` 字段已删除。控制观察器结算 Stop 后以该封口的分区位置提示网页订阅者读取正式历史。

**v45 当时的取舍（单会话点击回执已在 v46 取消）。** 对同一工作，两次点击已经归并为一次有效停止。v44 隔离 PG 的反例是：第一个标签页用 K1，第二个用 K2，均停止 T17；将 K2 改配 T18，原存储只认出 K1，错误接受。单纯重试原 K2/T17 不会停错。侧栏批量操作还需在失败后识别首次选中的管理后代及暂停原因。复用现有 outbox 记录这些控制动作的目标与结果尚待确认。该设计不涉及浏览器所在设备的执行能力，候选沙箱继续仅支持托管 Cube 和 BoxLite。

## v44 控制面建轮与配置冻结

控制面在同一笔同步事务里入信、锁逻辑 Session，并在空闲且有合格输入时登记唯一的待领取 Turn。首信、Turn 和冻结的模型、逻辑工作目录、计算类型及项目环境版本同时可见，租约和开始时间此时为空。忙碌、待领取或故障待接手的 Session 仅收信。正常终局结算和解除 Agent 收信暂停同样调用这个入口，有信才建下一轮。调度器仍定向通知，Worker 只签领已有的 Turn，故障接手保留其身份和配置。[控制事务与安装 SQL](../../scripts/experiments/minimal-session-storage/control-turn-admission.sql) · [Worker 签领](../../scripts/experiments/minimal-session-storage/independent-session-leases.mjs)

配套升级移除 Worker 的信箱挑选和建轮代码、Turn 的 `idempotency_key`、`ready_at`、按旧信箱头通知和提升排队后继的数据库函数。信件幂等由信箱负责，`starts_turn` 和 `turn_id` 用于开场关联。数据库约束同一 Flow 只能有一个未结束的 Turn。v43 已投递但尚未领取的合格信按原顺序建轮，暂停的 Agent 信留在信箱。已有多个未结束工作，或旧待领取工作缺失应当冻结的环境版本时，升级事务要求先排空旧工作，保留其数据。

公开入信回执可立即给出独立开轮的 Turn ID。本轮中的普通后续信入队时仍可没有 Turn ID。聊天中的“待领取”仅表示该工作尚无 Worker。空闲手动压缩也有 Turn ID，领取前撤回会保留已取消的控制记录。后续上下文与缓存跳过从未执行的这类工作。若用户 Stop 抢在第一笔 Pi 提交前，冷启动也能按有序封口确认本代原生截止为零；已保存的中断文字仍保留。用户改变默认模型只影响以后建立的 Turn，待领取时也已锁定工作目录和计算目标。实际弹性 VM 继续按需分配。项目配置、信件和租约各保留原有持久化归属。

配套实测覆盖了入信后、首次领取前切换模型或激活新环境版本；已登记的一轮沿用旧配置，下一轮采用新配置。v43 升级测试保留暂停信，给合格旧信只建立一轮，重跑安装不重复。集成测试用同一封未读 Agent 信停止再恢复，控制面建立第二个 Turn，旧 Stop 仍指向第一个。在真实 Worker 和三副本 Kafka 上验证了首信附件退回和换机原信仅采用一次。计划在已登记的用户 Turn 期间触发时只写信箱，steer 与 follow-up 按各自边界进入同一轮。空闲手动压缩、领取前撤回、真实摘要和随后续聊从配套 Session API、历史与 SSE 验证。[升级与服务检查](../../scripts/run-independent-session-serving-check.mjs) · [开场与恢复](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/segment-inputs.integration.spec.mjs)

## 12 月 4 日 Stop 实施与验收

**v43 候选进展。** 已在 v42 安装上用 Agent 首信建轮，在 Pi 正式采用前预留并停止，观察封口后同一行变成 `held`，解绑 Turn。隔离实验将开关解除、仅将该信恢复为待投，再经真实 Worker 领取。PG 在创建第二轮时返回 23505：两轮的租户、Flow、领取幂等键完全相同。即使修正领取，两个页面同时用 M17 发起首次 Stop 仍然可能指向两次不同开场。第 0 项需要评审领取键及按钮身份；故障接手同一 Turn 时保持原身份。

v43 已切换四态信箱。调度初选、锁后的领取复核、运行中取信与通知读取相同的投递资格。控制观察器结算生效的用户取消才暂停 Agent 信，先到的正常封口保留待发信。隔离 PG 检查了 v42 异常暂停归属触发事务回滚、修正后升级及重复安装，核对原信 ID、到达和投递顺序、正文和去重键。真实服务的竞争测试中，正常结束在 offset 7、同代故障封口在 8，重放故障封口后仍只有一个生效边界。Stop 的控制面 Kafka 发布和侧栏批量动作仍待接通。

同一候选 Worker 收到聊天中断时取消本地等待，保留既有的显式工具取消路径。Cube 实机顺序完成 write、edit、read、bash；第五个长 Bash 在聊天已停止后仍以同一操作 ID 回报成功，Guest 收到的聊天取消次数为零。复现使用配套服务验收的 `--load --owned-cube-files`、`--load --terminal-order --with-stop` 以及 PG 信箱集成测试。[信箱验收](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/segment-inputs.integration.spec.mjs) · [真实 Guest 验收](../../scripts/experiments/minimal-session-storage/check-serving-cube-files.mjs)

v42 已通过按消息位置读取网页历史、托管 Cube Guest 执行，以及按分区同步结算已读和封口的候选验收。Stop 自身还没有进入 Session 分区。隔离测试中，正常结束已经在 Kafka，稍后点击 Stop，结果是 Turn 正常完成，待发用户信却被退回。仅改变 PG 投影到达时间，信又可以开启下一轮。下面各项使用同一个 #52 候选安装。[复现与入口](independent-session-schema-review-20261203.zh.md#12-月-4-日复核-stop) · [行为约定](../adr/0391-session-mail-adoption-and-work-scoped-stop.md#停止当前工作)

**公开协议草案。** 首次开场的寻址方式如下，同一封未读信再次开场的约束见第 0 项。拟将 #52 聊天 Stop 改为 `POST /v1/sessions/{sessionId}/stop`，请求体带 `openingInputId`，沿用 `Idempotency-Key` 请求头。点击时固定两者，超时重试原样重发。受理回执包含 Session、开场信、稳定操作号和受理状态。计划页沿用原计划归属检查。浏览器的历史位置继续服务翻页、Fork 和跳转。v44 的[控制侧建轮事务](../../scripts/experiments/minimal-session-storage/control-turn-admission.sql)已经设置开场信关联；[网页读取器](../../packages/control-plane/src/conversation-reader.ts)仍从读到的运行中正文分组补查 Turn ID。[公开入口](../../scripts/experiments/minimal-session-storage/segment-input-api.mjs)、[共享客户端](../../packages/session-client/src/api.ts)、[聊天按钮](../../packages/web-ui/src/ChatApp.tsx)和[计划页](../../packages/web-ui/src/SessionSchedules.tsx)须配套切换。

| 实施顺序 | 修改与验收 |
| --- | --- |
| 0. 两次开场的目标身份 | v44 已移除会阻止 M17 再次开工的唯一键。同一未读信恢复时由控制面建出 T18，原 T17 的 Stop 保持原目标。共享信件 ID 仍不能独立标识两次开场；新 Stop 公开协议须携带区分这两次工作的条件，见下文。 |
| 1a. 从领取产生按钮目标 | 从已提交的开场信关联生成“正在运行”状态。SSE、首次打开、刷新和重连快照一并携带同一 `openingInputId`。把 Stop 目标从历史分页移到这份状态中。首信尚未被 Pi 采用时即可 Stop，查看旧页时按钮仍指向本 Session 当前显示的工作。迟到的旧回执和 SSE 事件按目标及既有流顺序处理。 |
| 1b. 校验开场信，可靠发布 | 在控制事务中按租户、Session、输入 ID 和开场关联查目标，核对可停止状态和权限。已完成的 M17 请求即使首次在 T18 才到，也只报告 M17 的结果。固定操作 ID 与信箱到达上界，共用同一工作的回执。Kafka 持久确认后回“已收到”，经管理连接通知目标 Worker。配套替换请求和回执 schema、聊天和计划调用及测试夹具，移除旧 Turn 路由和 `targetRunId` 回执。 |
| 2. 按分区顺序投影和结算 | 将 Stop 接入已有的封口、草稿和控制范围观察路径，沿用裁剪所需的 Session fencing。Projector 异步提交历史，控制侧在同步事务里结算生效结果、信件、租约和观察进度。若依次收到 offset 6 到 10 的提醒，观察器从上次结算位置读到已投影且可安全结算的上界，同一 offset 的事实整组处理。测丢提醒的补查、PG 重启、同一命令落在两个 offset、故障后同工作换代。裁剪也接这个观察器，继续保有自己的历史切换和 GC 条件。 |
| 3. 分开收尾，删旧入口 | 生效 Stop 冻结可见半句一次，拒绝后续旧输出和新的工具意图。Worker 收到匹配的通知中断 Pi、撤下模型请求和本地等待，本地退出后还槽。去掉靠 Worker 再发取消封口、聊天 Stop 转成 Guest 取消、投影前就按 cancel_requested 退信的旧路径。逐项核对 stop_request、stop_on_resume 的剩余读者，验证幂等、待发布恢复、信箱截止和接手保护后再退役旧字段。保留执行端按原操作显式取消的能力。 |
| 4. 切换信箱读写与升级 | 同时更改投信、空闲判定、待领取候选及其“更早来信”子查询、定向唤醒、领取后复查、运行中 Worker 的 steer/follow-up 选择和预留恢复。统一用四种信件状态与 Session 暂停开关。检查附件回收、退信确认、监控和旧触发器。排空旧写者后，核对每个旧 `held` 的暂停归属，在同一次迁移中将它转为 `pending`，保留顺序、原身份和附件引用，去掉旧约束分支、专用索引及读写路径。归属不符先查明。新装与 v42 升级都测，故意中断升级后须可安全重试。 |
| 5. 接侧栏两条命令 | 由控制面沿已有管理父子关系选取目标。批量停止复用单会话 Stop；批量恢复在各 Session 锁下解开这次用户暂停。共享 SDK 和侧栏使用同一接口。验收授权、跨分区、本次目标清单、部分成功后的幂等重试和旧恢复迟到。确认现有命令记录能否承载稳定清单与进度，再决定存法。 |
| 6. 同一套服务入口联验 | 用真实 Kafka、PG、Worker、网页和托管 Guest 验证下表，补做 BoxLite 实机检查。打开页面、刷新、SSE 重连都以控制侧已结算的状态显示“已停止”。在相同构建上通过功能与故障验收后，再做可见消息/s、封口、恢复调度和释放槽位的延迟测量。 |

| 人为安排的次序 | 应观察到的结果 |
| --- | --- |
| 首次运行在 Worker 已领取、Pi 尚未采用首信处暂停；此时另开网页、刷新、断线重连 | 三种入口均能取得同一 M17 并立即停止。用户、Agent、定时信和空闲时的手动 compact 分别作为开场输入验收。忙时加入 T17 的 compact 沿用 T17 的原开场信；未领取的 compact 仍可撤回，若与领取竞争，只处理该命令的实际归属。 |
| 在 T17 的页面点击，扣住 HTTP 请求；完成 T17 并用 M18 开始 T18，然后才放行首次点击 | M17 返回“本轮已结束”。T18 的模型请求、信箱和网页按钮照常。对未开轮的 follow-up、另一租户或 Session 的开场信，以及 Fork 继承的原会话输入提交 Stop，均无控制效果。 |
| 两个页面对 M17 同时点击，分别丢掉响应；在 Kafka 发布前后重启 API，再到 T18 重试 | 同目标只产生一次有效停止，两次点击各自得到原操作号，退信截止固定。同键改带 M18 被拒绝。用两代 Worker 接同一工作重复此测，M17 始终可定位原工作。 |
| 同一工作正常结束先入 Kafka，Stop 后入，观察故意延迟 | 正常完成，待发信照常。针对这次工作的旧 Stop 重投对下一轮无效。反过来让 Stop 先入，则按已停止结算。只退回截止内未采用的用户信，暂挂 Agent 信，跳过本次未采用的计划信。已采用的信保持已读。 |
| A 的故障封口已到，针对同一工作的 Stop 在接手前到，或恰在 B 开始后到 | 旧代关闭和本次工作停止分别结算。待接手的工作被拦住，已开始接手的 B 收到针对该工作的中断，另一轮不受影响。中断文字按源位置去重。 |
| Bash 已获准，Stop 生效，Guest 延迟接单或返回 | 页面可先停止，Worker 可释放槽位。观察 Guest 实际仍能完成原命令，聊天 Stop 发出的物理取消次数为零。核对停止后的上下文只记录已知结果，重放不重发命令。另行显式终止具体进程时仍按原目标执行。 |
| Kafka 已确认 Stop，Worker 失联，或收到了通知但本地调用卡住 | 告知用户已停止只取决于控制观察的结算。验证通知丢失、重连、旧通知晚到、租约本地过期，以及一个卡住的 Session 对同机其他 Session 的影响。本地仍占用的槽位不能提前计入空闲。 |
| M17 的采用在 100、Stop 在 101；对调两条记录并重复。观察器分别一次读完、中途重启再读 | 顺序一得到 `placed`，网页保持已读。顺序二关闭同一代，迟到采用被挡。截止内用户信可取回，Agent 信待投，计划信本次撤回。控制侧按顺序使用已结算状态，故障封口后同一工作仍可接受 Stop。 |
| Stop 后投多封 Agent 信，再投用户首信；另测无用户首信，显式恢复与投信同时发生 | Agent 信都只入队。用户首信可以先开启下一轮。显式恢复时有合格信则建轮等待领取，无信则只清暂停，之后投信正常唤醒。两个事务的锁顺序各测一次，再测提示丢失、重复唤醒和并发领取，确认无漏信、无空 Turn、同次工作只领一次。 |
| A 派 B、B 派 C 和 D，B 空闲、C 正运行、D 从未被领取；另有 A 的手动 Fork G | 在 B 点批量停止只给 C 的原工作发 Stop。另造 B、C 均已被用户停止，B 有三封待发信、C 无信。批量恢复后 B 获一次调度机会，C 解除暂停且保持空闲。A、D、G 以及自然结束的同级会话照常。固定清单后新增孩子、某个目标重开或再被用户 Stop、API 重启重试，都不扩大影响范围。 |

**同一封信两次开场。** 单凭 `sessionId + openingInputId`，两个页面分别对由同一封 M17 开始的旧工作、新工作发起首次点击时，服务端无法从各自首次出现的幂等键判断页面所见的轮次。v42 的领取唯一键冲突已在 v44 修复；原信重开、冷加载及旧工作 Stop 均已用真实 PG 验证。建议优先比较复用控制侧已有的本次开场标识作为按钮的条件值，网页随运行快照原样带回。它在同一次故障接手前后稳定，两次开场之间不同。另一种办法是在二次投递时产生新的输入身份，需核对原信的采用与去重。保持原信内容、已读语义及网页正文位置；由实测明确所需协议或存储改动后再审定。该处尚未作为已实施的字段或接口。

**信箱资格与恢复入口。** 开关只约束 `source='agent'`。旧库五态，目标为 `pending / sending / placed / withdrawn`，网页只显示已送达、已读。Agent 信被预留后遇到先到的有效 Stop，释放旧预留回到 pending。未被预留的 Agent 信保持原行。控制观察器同步结算暂停、退信和游标。终态 withdrawn 支持原文、附件退回和重试识别。检查[投信与空闲判定](../../scripts/experiments/minimal-session-storage/segment-inputs.mjs)、[队首与建轮复核](../../scripts/experiments/minimal-session-storage/control-turn-admission.sql)、[运行中取信](../../scripts/experiments/minimal-session-storage/segment-mail-reader.mjs)及[附件引用](../../scripts/serving/independent-session/turn-references.sql)。恢复操作只解锁投递资格，已有工作的 Session 复用定向信箱提醒，空闲且有可投递信的 Session 复用调度提醒。用户主动以一封新信续聊时，控制面为这封用户信建轮，再开放原 Agent 信。

**管理子树与发布。** 控制面按租户、`family_id` 和 `parent_session_id` 选中当前节点及全部委派后代。普通 Stop 只及本轮，侧栏批量 Stop 的目标固定为受理时已开始的工作。恢复仅选仍由用户 Stop 暂停的会话，包含没有信的会话。每个目标保留原工作的身份或当时生效的暂停依据，重试只续办未完成项。控制侧按 Session 检查与投信、领取并发的情况。验收里加入分批操作中途 Worker/API 失联和“旧恢复重试发生在新的暂停之后”。升级回放旧 Stop 不得再次 abort、解开新暂停或重复派发。对双请求键、可靠发布、批量操作进度优先验证已有记录；需要增加持久化信息时先审最小差异。能续租却卡住的 Worker，隔离与回收时限及同机影响仍须实测。[管理树原设计](../research/session-fork-design-review-20261125.md#6-原生-piworkspacestop-和删除) · [现有子会话登记](../../scripts/experiments/minimal-session-storage/fork-storage.mjs)

手动 `/compact` 沿用信箱里的维护命令，工具批次或回答结束后在 Pi 空闲时串行压缩。网页从历史和 SSE 观察采用及结果。候选已实现的已读范围结算、follow-up 预留和手动压缩，作为这次联验的回归基线。[手动压缩](../adr/0390-serial-manual-compaction.md)

## v42 托管执行范围

执行侧仅支持 Cube 和 BoxLite。设备注册、选择、设备命令、外部回包入口、设备绑定与设备授权快照已退役。先排空旧执行，核实托管模拟器停机并保留 userdata，再清除登记。工作区和计量历史继续沿用原存储。[ADR-0393](../adr/0393-managed-execution-only.md)。

v40→v42 回滚保护、新装、旧表及字段零残留和托管 Guest 的验收详见[本次数据库复核](independent-session-schema-review-20261203.zh.md#v42-复核结果)。

## v40 普通首信与 Turn 字段

网页 Enter 的忙时偏好只在 Session 忙碌时生效。空闲时接收普通首信，信箱保存文字和附件，Worker 领取后通过该信的 ID 创建 Turn。已送达的首信保持原样，后续待发的 steer/follow-up 仍可取回。Stop 仍能将未采用的用户信连同附件退回。已有信件在升级时保留原投递方式。

v40 物理删除 `turns.initial_input`、`input_text`、`input_uploads`、`root_input_receipts`、`root_human_inputs`、`root_input_seq`。开轮时沿用现有幂等键和信箱关联。验收入口为服务镜像检查的 `--load --immutable-opener`、浏览器队列检查及真实 PG 的 Session 信箱集成测试。

在三副本 Kafka 演练中，A 领取首信、Pi 尚未采用时终止 A，B 接手同一个 Turn 后只产生一条采用记录。另一次在采用前按 Stop，原始文字和附件可从退回接口取回。实测从 v39 排空升级后保留了原排队 Turn、首信和后续信，PG 目录中的六个字段全部移除。

## v39 的消息位置与分支

信箱用 `session_id` 指逻辑会话，Turn 和正文的 `flow_id` 指当前写入的物理分支。v38 排空后可在一个事务中改名、重绑存储函数并升级读取接口。普通网页位置使用源 Flow、Pi 提交号和批内行号；中断文字使用源 Flow 和封口的 Kafka 位置。两种地址均绑定打开页面时的 Session 和可写 Flow。裁剪改变可写 Flow，旧页面地址失效。

详情页以 `at` 跳转、以 `before` 和 `after` 翻页。导航按钮使用对应输入的位置，Fork 和裁剪提交 `{position}`。历史分组由已采用的开场输入标识。活动工作的控制 ID 另供实时显示和取消使用。服务端在同一事务中复核权限、可见范围与封口状态。继承的分段记录上界；选中的半句从原封口行引用，分支冷读时仅将其呈给模型一次。正常停止及 Worker 故障均沿用原有的中断文字保存规则。

两项联合验收使用 `--load --flow-history --browser-positions` 和 `--load --stream-handoff --stop-after-loss --fork-at-stop`。前者通过网页和 HTTP 测试正常回答、跳转、裁剪、旧位置拒绝及原会话删除。后者在真实 Worker 已输出半句时终止进程，等待交接与 Stop 后选中保存的文字，检查 Fork、回收和下一次模型请求。冻结文字没有对应 Pi 条目的情况另用真实 PG 测试二次 Fork 和冷加载。输入副本已在 v40 移除。Stop/裁剪指令顺序及整版发布继续按其余审查项推进。

在三副本 Kafka 演练中，A 失联前网页已看到 32 字节，当时 PG 有一条冻结记录，尚无包含该文字的原生 Entry。B 接手并完成 Stop 后，网页只显示一次。删除源 Session 并执行实际回收函数后，从 Fork 发出的模型请求仍包含这段文字一次。另在 PG 中以同一提交的 70 条记录跨页读取，确认批内游标与跨页 Bash 调用参数、结果配对。带历史的 v38→v39 演练还核对了旧 Fork 来源链接迁移后仍命中原 Entry。

## 单个 Turn 标识与故障接手

按 v38 新装库整理的[数据库表、字段与职责审查](independent-session-schema-review-20261203.zh.md)列出了网页和 Fork 的旧定位方式、Turn 的输入副本、控制事件顺序及仍随候选安装的旧对象。

独立 Worker 领取、Kafka 解码、Pi 模型绑定、工具获准和沙箱取消都用 Turn 的原 UUID。共享家族运行方式使用真实根 Run 来标记子工作；独立 Session 的对象和原生来源记录在内存中只带 Turn ID。已落盘的执行引用、历史模型标识和资源预约摘要沿用原字节规则。此改动沿用 v38 的表和传输格式。

配套镜像的三副本 Kafka 试验中，A 留下委派提议、执行意图尚未产生时失联。B 用原发布代际 2 创建了一个孩子，后续发信使用新代际 3。另一组在 MCP 模型请求期间杀掉 A 并替换连接地址，B 新产生的调用只到新地址一次。已有操作的回包仍按操作 UUID 匹配。

网页实时工具块按调用编号更新。翻页仍需将调度票据锚点迁到可见 Flow 和消息位置。

Skill 的原始提议可以只带名字。Worker 在 Pi 提交执行意图前，从该次模型请求的 `pi.system` 目录选择具体版本。正常执行时直接取发给模型的 Skill 提示段。换机后，从原工具任务找到产生这条提议的模型请求，再从该请求的历史截止位置读出同一份提示段。执行侧按租户和版本的发布状态读取包。这条路径复用现有历史和存储格式。

配套验收命令带 `--load --skill-proposal-handoff`。测试在只含名字的提议投影后停止 A，通过市场 API 安装 V2，随后启动 B。接手后的第一笔执行意图和读取的原文都是 V1，同一 Turn 下一次模型请求的意图和原文都是 V2。卸载后的新请求收到工具错误。原件通过对象存储读取，全程没有分配 VM。

## v38 的 Turn 标识和个人目录

Worker、Projector、工具执行端和完成服务在独立 Session 的传输上使用一个 `turnId`。Pi 提交的对象编号、模型的调用 ID、工具的操作 ID 和 fencing 代际仍有各自的用途。共用的 Pi 和资源执行代码在进程内部转换其归属对象。已有的模型回执和幂等依据保留原内容。新回执使用第 2 版归属格式。

排空 Worker、关闭已有 Turn 并停止旧分区消费者后，升级器验证主库 WAL 可恢复，为已结清的分区确认空草稿，再按分区末端调用 Kafka DeleteRecords。保留原 Topic 身份、PG 正文和数值位置。一次 v37 → v38 的三副本试验删除了两分区的三条旧记录，两个新起点分别为 1、2；第二分区的新消息落在 2。在 DeleteRecords 完成后人为拒绝 PG 的版本提交，重试升级仍保留相同边界、原封口行和可冷恢复的空草稿。

个人 Skill 安装的当前值存在安装表。市场更新经 Worker 管理通道提醒，Agent 自己修改个人安装时，工具回包携带目录 revision。手动发布一个新版本仍与安装分开。MCP 使用连接的可见范围、当前凭据和具体工具的版本判断调用能否执行。两台 Worker 的联调验证了市场更新；管理通知延迟的测试验证了回包提醒。工具安装后的紧接一次实际模型请求看到了新 Skill，同一 Turn 卸载后列目录也反映了变化。真实 CLIProxyAPI 镜像的一次模型请求产生 4 条使用新 Turn 标识的源回执。Pi 1.0.0 在准备模型请求时将工具声明和提示段变化写成 `pi.system`；这些历史可以解释某次调用看到的目录，在会话空闲期间发生的账户修改由目录存储负责。

## v37 的投影和控制结算

Kafka 投影连接切换到专用 PG 角色。正文、工具获准、工具结果、普通封口和故障封口都使用这个角色。会话命令服务从分区所有者取得已投影的范围，核对数据库启动时间，在自己的同步事务里更新已采用的信、Turn 和租约。投影权限测试让 PG 实际拒绝对 Turn 和租约的 SELECT、UPDATE、DELETE，然后继续投影。故障封口已提交、观察器尚未运行时，测试读到的 Turn 仍是 running。

新装和 v36 排空升级都删除了正文的 `run_id`、Turn 的 `projection_tools`、四个旧重放字段、`cancel_positions`、`workspace_allocation_id` 和物理环境快照。旧版网页收尾事件在升级时合入对应封口行，随后删除独立的收尾事件表。弹性沙箱的实际分配由资源服务登记。新命令可使用同一逻辑工作区的替代实例，工具的规范回包保存不含地址的实例标识。执行结果可以同时包含非零退出码和环境更换提示。取消按操作编号匹配原 Guest。执行端丢失本地记录时，先要求目标 Guest 核实该操作。

三副本 Kafka 的两次 MCP 接手中，原回包分别早于和晚于 B 接手。两次远端各执行一次，B 各生成一条结果未知。旧网页接口仍在按调度票据拼分页、导航和实时事件。实际会话详情请求返回了 HTTP 500。这个版本尚未进行生产切换。网页验收需要覆盖继承历史、打开页面后正在运行的工具、按消息跳转以及 Stop。

## 当前实施顺序与设计取舍

1. **Session 拥有信箱、可写分支和 fencing。控制面创建待领取的 Turn 并冻结配置。** 故障接手续领更高代际，继续原 Turn 及其冻结配置。新代际从第一条真实输出开始。待发输入归 Session 信箱，正式采用有对应的历史回执；Pi Inbox 不另存整份待发列表。历史可以被多个 Fork 共享，裁剪或回收旧 Flow 不得使逻辑 Session 忘记已关闭的代际。
2. **按 Kafka 分区顺序接纳事实，按职责产生外部效果。** Projector 按 fencing 投影正文、封口和中断文字，使用异步 PG 提交。已读、租约释放、接手、下一轮调度由控制侧按范围观察并同步结算。重放正文不得重复派发工具或再次停止新工作。
3. **按读者保留事实。** 正式消息供恢复、网页和 Fork 共享；流式片段只进入有界草稿及 Kafka 变更日志。网页先订阅再读 PG；Worker 从可见压缩点及保留原文恢复。普通正文不更新 Turn 展示进度。续聊和故障接手分别读取必要的上下文和执行事实；已退役的 `history_head`、`pi-cloud.run` 和 `native_work_handoff` 不再作为恢复来源。行政历史不充当投影游标，热缓存和设备连接不成为持久权威。
4. **在同一服务入口验收。** 先退役冲突的旧路径，再一起测新装、升级、重放、接手和 Fork；性能用可见正文、工具调用和工具结果每秒，以及封口长尾衡量。源码试验、配套镜像和生产切换各自记录。

执行目标的物理地址归执行端；Worker 使用逻辑工作区和工具，Tool host、会话命令执行器、Skill/MCP 各自负责执行与回包。故障接手遇到没有正式结果的普通外部工具，给出状态未知；已经确认过的意图不能因重放再执行一遍。

v50 已接通裁剪与冷 fencing；单会话 Stop 的验收见 v45。Kafka 官方原生模块的安装和依赖审计已通过；原生分区队列仍是显式试验开关，两项进度分别记录。附件传输按用户要求暂缓，保留“随会话保存原件、模型按需读工作区路径”的讨论结果。Skill 文件落盘、生产执行端和最终混合负载验收继续列入整版切换条件。

**弹性实例变化的通知时机（修订，待联验）。** Agent 启动时收到逻辑工作目录和沙箱类型。资源管理继续负责绑定、续期和回收。对已获准且尚未投递的新工具操作，执行侧在派发时解析同一授权工作区的实际实例；若发生替换，作为本次操作的元数据随 Guest 回包交给 Worker，由 Worker 在正式工具结果中说明。命令正常退出、报错都应携带有依据的变化说明。回包不确定的原操作保持未知，取消仍针对原操作和原 Guest。本条取代早期验收中要求在首个模型请求通报物理代际的部分。当前不可变的 Turn 物理绑定和按 writer 缓存的取消目标尚需一起调整。

## 12 月 3 日可独立实施的入口

**统一验收基线。** 服务代码和依赖锁取自 `de49142ef86af9bfcd83e2d2e5ab405811860962`。从干净检出执行 npm ci、原生模块重建和 `npm run check`，Vitest 汇总 2,986 项通过，22 项按条件跳过。三副本 Kafka／PG 套件 31 个文件、57 项全部通过。故障矩阵在同一个干净检出分 132 组执行，455 项全部通过；这些是受控故障验收。相同源码的正式 Dockerfile 镜像本机 ID 前缀为 Control `0066ee879d4c3a1f`、Worker `2e82f579def87763`、Web `a36676d5a06e5e10`。三者配套运行通过实际 Chrome、PG 两次重启、跨 Worker 接手、图片 Fork 授权、Skill 读入/卸载及真实 Cube 操作与取消。单独的源码扫描和 npm 依赖审计仍按原门槛执行，发布阻塞项见下文。最终峰值吞吐与长尾调优留到储存归属和执行接口完成之后。

### Stop 回执与附件保留

Session API 在原工作的锁下归并两个浏览器不同的 Stop 请求键，复用第一次点击确定的操作 ID、接收时刻和退信上界。计划页在归并前检查计划是否独立开启了该轮。原工作结束且新的 Turn 正在执行时，两端重试旧地址都沿用原回执。隔离 PG 的公开 API 并发试验确认只有一次新受理，下一 Turn 的 Stop 字段仍为空。Kafka 中 Stop 与正常封口的顺序判定另行联调。

附件实测复现了一项与 Flow 代际回收无关的丢失。对象已上传，来源是仍在运行的物理 Turn，正式正文尚无引用。提前执行附件回收，旧查询只看旧业务库的 Run，删除了该对象。修正后先查同租户的物理 Turn；同轮接手等待阶段继续保留，最终结算后无引用的对象可以释放。匹配部署里的 Session API 负责附件回收，会话命令执行器负责定时投信。资源管理进程在该安装上关闭其旧版两项后台任务。切换时须排空并重启旧资源管理进程。保留原文件和共享 Fork 引用仍有独立的引用检查。

### 固定文件工具、图片与真实 Guest

独立 Worker 使用 Pi 同一套固定工具定义，在 Turn 已获准的集合内提供 read、write、edit、bash。四个工具共用原操作 ID 的派发与取消路径。接手时逐项匹配已执行阶段的原生任务号、Conversation、调用 ID 和工具名。实测 A 的 write 已获准且没有结果时终止 A，B 给模型一次结果未知，继续后面的 edit、read、bash。整个 Turn 的 write 仅派发一次。

Pi 和本机热缓存保留模型可用的图片。Worker 在写 Kafka 时用已有的租户附件编码器替换图像数据；冷加载在 PG 读取结束后解析引用，再把相同字节交给 Pi。热缓存按解码后的字节计入容量。受控执行端给正式 read 返回 4,321,918 字节的 PNG，实际 Worker 通过对象服务读图。该次实测 Session Kafka 最大单条记录为 13,375 字节，PG 中正式 Tool Result 为 518 字节；杀掉 A、删除原会话并让真实回收器处理到期历史后，Fork 的公开图片接口仍可下载同一份字节，新 Worker 的首个模型请求也带有这张图。删除最后的 Fork 并再次回收后，原对象从库存中消失。该项检验使用真实 SeaweedFS 和本机模拟模型上游。运行 `--load --workspace-image-reply` 和 `--load --workspace-files-handoff` 可复现。

真实 Cube 的另一次检查使用专门创建的测试 Workspace、挂载卷、一次性 VM、独立 TLS 接收器和隔离 Kafka。模型依次调用 write、edit、read、bash，收到四份 Guest HTTPS 回包，后两项读取的文件内容都是 edited-line，公共会话历史一致。执行入口复用获准工具执行器和实际 Turn 环境查询，由测试夹具提供物理绑定。只建空目录的首次演练被 Guest 以 workspace_attach_invalid 拒绝；通过正常卷注册和挂载后验证成功。结束时确认 VM 物理删除、卷注册和测试 Workspace 清理完成。该项覆盖 Guest 文件和回包路径，正式资源管理器的首次分配和换主须另验。`--load --owned-cube-files` 需使用现有操作员验收配置、`PI_CLOUD_RUNTIME_LOAD_CHECK=1` 及 Guest 可达的临时 HTTPS 接收地址 `PI_CLOUD_CHECK_COMPLETION_ADDRESS`。

104 张图片另做了冷读、本机内存和 SSD 的内容一致性检查。保留大量旧内联图片的兼容样本冷读 PG 正文 107,092,448 字节。改用全部对象引用的样本，冷读 PG 正文仅 59,055 字节，对象接口读取 104 次、81,861,208 字节；命中本机 SSD 时读取 109,191,143 字节模型就绪内容，PG 正文读取和对象读取均为零。不同路径组装的模型消息一致。这个大样本使用真实 PG、Pi 和 SQLite，对象字节由测试内存存储提供，所以时长不能当作远端对象存储的延迟。上面的单张图另用了真实 SeaweedFS。复现时设置 `PMA_WARM_LARGE=1 PMA_WARM_REFERENCE_IMAGES=1`，运行 `segment-warm-history.integration.spec.mjs` 的 SSD 场景。

### 热取消按原操作寻址

执行侧在一次已获准的工具派发前记下原 Guest 的目标与启动 ID，最多保留 4,096 个绑定，按最近使用顺序淘汰。只有取消读取这个缓存；缺失时查该代原绑定，新的执行仍检查授权。真实 Cube 接下一个长 Bash 后按 Stop，取消到达同一次操作与同一个 Guest boot，这次取消对绑定库的读取次数为 0。检查了 Worker 最终记录已停止；物理进程的最终状态不能从用户 Stop 回执单独推断。该缓存不涉及 Session 历史回收或 fencing 准入。

### 资源管理接手原绑定

在已有物理绑定的运行中 Turn 上执行资源管理的 adopt，以前查旧 Run 表时真实 PG 返回 closed=true。该结果会让管理器将一条仍在使用的绑定送去关闭。在独立安装上，管理器按现有 active_execution_scopes 的租户、工作、writer 及逻辑 Session 匹配活动绑定。管理进程重启只重建内存中的活动绑定。已关闭的原操作路由继续按绑定 ID 可查，显式资源撤权和物理消失后的清理沿用原流程。测试核对了活动绑定恢复、显式关闭后不重新启用、按原地址仍能定位、物理回收后清除。该查询只在资源管理接手时执行，未改 Pi 正文投影或每条工具调用的授权。

### 网页、目录与回包复验

同一集成版以公开 Session API、SSE、两台 Worker 和 Chrome 跑完两轮。第一封在 Worker 启动前显示已送达，采用后变为已读；刷新两次并更换 Worker，第二轮的模型请求仍带上第一轮原话。隔离上游只按第一次投信中的固定指令返回校验码。运行 `--browser-fixture --audit-turns`，检查期间公共旧 runs 表已改名。浏览器组件回归另验 60 条输入最多显示 20 个导航按钮；先进入子会话再返回父会话，迟到的子会话导航响应不能覆盖当前页面。

个人目录变更通过两台 Worker 已有的管理连接生效。 从市场 API 上传并安装纯文字 Skill 后，Worker 按选定的版本读取真实对象库中的 SKILL.md，工具结果与原件一致，整个 Turn 没有分配 VM。随后通过同一个 API 卸载，新 Turn 尝试按原名读取得到错误，原说明没有再次发出。复现使用 `--load --skill-read`。冷接手保住原平台工具版本，重复创建和发信仍返回原回执；显式禁用或已过期版本在执行前拒绝。在途 MCP 回包晚于 B 接手的测试中，远端调用、正式工具结果各一次。共享草稿从 broker 冷恢复后继续接片段。在 Worker 丢失并收到 Stop 的检查里，B 领取前已冻结 32 字节的半截文字，下一轮模型能读到。后续输入按网页实际使用的 follow_up 入信，允许封口刚出现在 SSE、控制侧尚在同步结算的间隙投递；严格 input 仍要求控制侧空闲。

### v35 网页附件与正文使用同一可见范围

旧附件授权查询会经 flow_read_ranges 读取调度表，即使浏览器已能看到含附件的输入。隔离角色能读取消息、会话分支和附件引用，禁止 SELECT turns，实际得到 PG 42501。v35 将附件授权改为正文分页共用的 chat_history_ranges。工具返回的图片匹配可见正文行的 attachment_refs；用户上传的原件沿既有 flow_input_assets 找到采用该输入的正文行。两者都受 Flow、Conversation、条目区间和提交截止位置限制。保留历史首信按原 Turn 键关联的旧格式。没有增加投影写入、数据列或索引。

v34 同 topic 升级后，无 Turn 权限的读者可以翻页和读取已删除源会话在 Fork 中保留的上传原件。图片之前那一轮的有效最终回答也做了独立 Fork，下载后面才出现的图片得到 404。包含图片的 Fork 在原会话回收后仍可下载同一原件。新装和旧库升级都从唯一的分支范围 SQL 定义安装相同函数。复现使用 `PI_CLOUD_CHECK_QUEUE_UPGRADE_FROM=<v34-tag>` 配合 `--load --attachment-read-upgrade --schedule-behaviors --schedule-history-only`。独立旧库清理演练另验排空写者、精确库存、回滚、保留账号和工作区、按原件引用清理与重试，测试前置的旧任务属于 public.runs。

### 统一回归中的历史夹具

控制面并发收尾测试曾在约两秒后进入接手流程。实测底层异常是 lock timeout。老夹具把两个并发事务写到完全相同的 Kafka 分区位置，同时在写入分区进度以后互等；同一分区的生产消费会串行处理。修正夹具后，两轮仍共用同一个 Worker，在两个分区同时进入事务，两笔封口各写一次，两个分区分别推进到 1。这个结果解释了该用例的恢复行为。

同时校准了旧模型切换、MCP 撤权回包和从旧 schema 准备测试数据的预期。更改会话模型可与先登记的工作同时成功，已经冻结的模型保持原值。MCP 权限拒绝与工具版本变更分别校验：未经授权的调用拒绝进入执行，已撤下工具以普通工具错误回包，远端调用次数保持不变。旧 schema 的测试数据使用对应年代的造数入口。发布镜像矩阵检查现存 9 个镜像的名称。 故障矩阵也已对齐：退休的 Workflow 脚本通道用例移出当前发布清单，固定工具超大回包、撤权后热取消、已终止调用的迟到结果、普通工具换机结果未知、设备接回原等待和 Kafka 信箱轮转都由现存入口验证。用量回归检查网关原始回执的幂等性与独立性。

### 同批领取的租约隔离

一轮三副本回归在已提交领取、Worker 首次从 PG 确认执行权时收到 stale ExecutionReference。原代码将同批全部本地句柄一并释放。用隔离 PG 的延迟触发器在领取事务提交时只过期其中一张租约，复现了这个行为。修正后只有失效的工作留待故障封口；同批的有效工作可以马上运行。未投影故障封口前，第二台 Worker 领不到过期工作；封口结算后领取原 Turn 的下一代。连接故障等共享错误保留原处理方式。没有改变实际租期或给过期租约补发工具。原压力环境那次首次读究竟耗在何处没有逐段采样，不能据此推算线上续租容量。

### 正式构建入口与依赖审计

本次直接使用 control-plane、supervisor-host、web-ui 的正式 Dockerfile 生成本机验收镜像。Worker 文件工具模块改名后，旧 .dockerignore 排除了新文件，正式 COPY 失败；已修正白名单并在镜像源检查中校验显式 Session 例外路径。验收脚本指定 PI_CLOUD_CHECK_CONTROL_IMAGE、PI_CLOUD_CHECK_WORKER_IMAGE 和 PI_CLOUD_CHECK_WEB_IMAGE 运行同一组制品。真实浏览器两次换机续聊、带图片的 Fork、早于图片的分支拒读、四个真实 Guest 文件操作、原操作取消均已通过。物理 VM 和独立卷测试使用临时测试资源，正式资源管理全链路仍待匹配发布联验。

12 月 3 日的 npm 高危／严重发布门槛初次报告 4 个包。保留 Pi Durable 和 Pi MCP 1.0.0、Confluent JS 1.10.1，更新 ws 至 8.23.1、cross-spawn 至 7.1.2、tar 至当前兼容的 7.5.24。独立空目录 npm ci、原生模块重建与正式 Docker 镜像核对皆得到预期版本；加载的 librdkafka 为 2.15.1。轻量角色镜像也检查基础镜像中的这些依赖，避免同一锁文件误配旧的已安装模块。当时的高危门槛仍报告 tar 一个包。

现已接入正式安装。修复版 tar 8.0.5 通过文件接口解包；Confluent JS 1.10.1 与 librdkafka 2.15.1 沿用上游原件。先按平台和 Node ABI 校验官方归档的 SHA-256，仅提取原生模块到临时目录，再校验模块并原子替换。Linux x64/glibc 的 Node 22 与 24 均经加载验证。仓库安装、Control 和 Worker Dockerfile 共用此入口。两份正式镜像内的模块摘要一致，两条依赖链均使用修复版解包器。修改下载内容的测试在解包前失败并保留已有模块。仓库审计报告高危 0、严重 0，未增加例外；三副本 Kafka 和 PG 套件 31 个文件、57 项全部通过。[官方发行件](https://github.com/confluentinc/confluent-kafka-javascript/releases/tag/v1.10.1)。

### 裁剪、冷启动与物理回收

v50 已接入候选服务。静止会话的裁剪命令和该会话的输出走同一 Kafka 分区。控制侧在命令待处理期间拦住新领取。Projector 按顺序投影裁剪并关闭新的维护代际。控制侧观察到后，在一笔同步事务里切换可见 Flow、保留逻辑 Session 的已关闭代际并登记回收。同一操作重试沿用原回执。此时网页即可看到裁剪结果，手动 Fork 仍可见原先保留的历史。

物理删除沿用七天宽限与共享引用检查，且须确认原 Topic、原分区的最早可读 offset 已越过裁剪命令。每轮回收按分区批量取下界。验收用裁剪位置 101：下界为 101 时即使宽限已到也不得回收，下界为 102 且已无引用时才可回收；无法取得下界时继续保留。再让空缓存的 Projector 换机，在更高 offset 投入旧代际的工具意图，验证既无正文也无派发，新代际仍可工作。同一切片验证裁剪重试、独立 Fork 和控制侧重启，再退役旧的 Turn/租约准入。正常写正文的事务不增加分区游标。[架构决策](../adr/0380-session-history-retirement.md#accepted-52-amendment-for-pruning)。

v36 已接入裁剪后冷准入的部分。控制侧换 Flow 时沿用本次已锁定的 Session，从发号记录保存已关闭的最大代际；普通消息零额外写。冷 Projector 先读消息边界；现有封口足以拒绝旧消息时立即返回，否则读取逻辑 Session 的 Flow 和已关闭代际，普通准入不再查 Turn 和租约来定位分支。换机实测在物理清理旧正文后重新发布第 2 代的原始提交，当时 Kafka 新 offset 为 23。旧 Turn 的正文维持零条，第 3 代在新 Flow 正常写入。在禁止读取 Turn、租约及编辑审计表的 PG 角色下再次冷读，旧提交同样被拒。原有直接 PG 裁剪与按时间触发的 GC 仍待有序命令、范围观察与真实 broker 下界一起切换。封口事务里的 Turn/租约检查也仍待退役。 v35 升级演练先拒绝活跃 Worker；排空后，从已发号的逻辑 Session 恢复第 9 代上界。另验只继承历史、自己零 Turn 的 Fork 可以裁回父会话的较早回答，父会话仍能看到后面的回答。复现使用 `--load --cursor-gc`，升级另加 `--retired-fence-upgrade` 和 v35 镜像。

### 暂缓的附件与其他执行端

聊天附件已暂缓接入。已确认的方向是：发送时确认工作区的文件路径，“随会话保留”另外保存私有原件，Agent 自行调用 read。已有的图片工具结果、冷读和 Fork 验收仍有效。旧提案中的首信自动视觉输入和独立解码池不作为上线前置设计。云端开发机走已绑定的 Guest，弹性工作区上传走卷网关。

有文件的 Skill 需要落到工作区，这项产品语义已定。现有执行处理接收绑定 ID 与环境分配，独立 Worker 不持有这两项，不能仅用一次目录订阅验收宣布包文件已可用。Skill 落盘需核对执行端怎样取得已授权的包与目标，并保住原操作取消。目录安装、卸载与模型可见性已有独立实测。

旧 GitLab 接入继续退役。另对保留的 GitHub App 做了只读盘点，当时线上没有 GitHub 仓库连接或未结束的 GitHub Issue 任务。旧的 Issue 启动协调器调用旧 Run 登记入口；若要在独立安装启用这条可选入口，应接 Session 投信，再按领取结果关联 Turn。此次没有更改 GitHub 用户配置或发送外部评论。

## 12 月 2 日统筹实施顺序

本节记录 12 月 2 日的方案和当时的实测。建轮与冻结时机已由 [v44 控制面建轮](#v44-控制面建轮与配置冻结)取代。

[ADR-0391](../adr/0391-session-mail-adoption-and-work-scoped-stop.md) 记录本次复核后的合同。沿用 `integrate/independent-session-runtime` 集成分支。A0 表示当前回答，F1 表示后续来信。四组读写改造使用同一个候选安装，在统一验收通过后切换流量。下文带版本号的章节保留实测时的行为。

| 顺序 | 一起替换的生产者和消费者 | 可判定的完成条件 |
| --- | --- | --- |
| 1. 入信、领取与预留身份 | 改 Session API、会话命令执行器、定时投递、Worker 批领和信箱 SQL。普通待发信只寄给 Session，按七种来源/方式组合校验。停用“忙时绑定全部待发信到 T17，结算时再解绑”的选择条件和触发器。保留队列顺序、幂等、编辑、附件和延后开启。 | 同时发两封仅空闲可收的用户 input，仅一封成功。三种来源的可用信均能唤醒空闲 Session。领取者锁定当时最早仍有效的信才创建 T18。[fresh 子 Agent 首信](../../scripts/experiments/minimal-session-storage/fork-storage.mjs) 目前使用 agent/input，迁移到允许的模式后仍与子会话登记同事务，保留 fresh/branch 的上下文区别。 |
| 2. Worker 采用、恢复与封口 | 保留工具边界的 steer。用 onYield 预留 F1，A0 提交后 waitForIdle，仅 submit 已预留的 F1。替换当前空闲后重新扫描普通信、故障一律清除预留的路径。与手动 compact、正常结束、Stop、首个输入及冷接手共用原生采用证据。 | 在截止点两侧投信，核对独立 requestId、顺序、回执和 Turn 归属。分别在预留后、A0 提交后、F1 的 Kafka 确认不明或投影后杀 A。B 在 A0 的正确位置采用原 F1 一次。若 A0 已完成且无需继续，只补封口。正常或取消收尾在 Kafka 确认及本地清理后归还 Worker 槽位，控制侧随后结算租约。Stop/撤回/无 onYield 的工具终止与恢复走相应出口。 |
| 3. 历史投影、控制范围观察与网页回执 | Projector 保持异步 PG 提交，只写可重放历史证据。移出投影 SQL 内的信箱 placed 更新、投影提交后直接对外报已读的路径。沿用现有分区观察器，覆盖采用、Stop 和封口，当页决策与进度同步提交。改 API、队列快照、SSE、重连和信箱撤回读取。检查 [输入展示来源触发器](../../scripts/experiments/minimal-session-storage/history-input-display.sql) 对旧 turn_id/sending 的隐含依赖，保住 Fork、计划标签与附件导航。 | PG 在证据可见后、控制事务前或后立即重启，网页已确认的已读不倒退。长 Turn 不等封口才显示已读。同一 offset 多封回执、乱序/丢提醒、观察器换主、断网重连、裁剪/GC 都能对账。Worker 接手、退回和重新调度须等待覆盖旧封口的已结算前缀。 |
| 4. Stop、代际准入和旧依赖退役 | 对接 API、Kafka、持有当前领取权的 Worker 和控制观察器。Stop 只针对原工作、同一工作一个有效操作。采用现有定向连接快速通知当前执行者。去掉 Projector 用在线 writer/Turn/lease 裁决准入、锁控制行以及读取 PG Stop 标志改判在途正常完成的路径。连同冷加载的 Flow 定位、工具取消、历史读者和控制侧接手一起替换。Stop 记录可观察，执行历史仍只有一个有效的代际边界。 | 两设备同时点、同 ID 不同 Kafka 位置、正常封口在途、Stop 与故障换主交错，以及原请求已绑定 T17 后重试时 T18 已启动，均只影响原目标。首次请求在换轮后才到达的情形见 12 月 4 日方案。暂挂 Agent 信和退回用户信各一次，已采用输入不退回。迟到普通输出和工具不能重新产生效果。拒绝投影身份读取控制表，另开事务锁住租约行，普通输出和封口仍能完成历史投影。 |

**已核对的基线。** 原生 Pi 1.0 在 onYield 中 submit 忙碌会话会产生 queued 回执和非空 Inbox。方案④的 SDK 对照中，赶上边界的 F1 在 A0 提交后直接 placed，迟到的 F1 留在队列。这验证了正常时序，跨机器预留恢复仍待联验。独立 PG 崩溃对照复现了同一异步事务更新“已读”后回退为 sending，同主库控制事务同步确认的已读在重启后保留。已有候选在隔离 PG 的正常、停止和故障三种收尾仍会等待租约行锁。三项证据分别对应上表第 2、3、4 项，不能作为新入口已上线的证明。

**实现前的存储与协议审校。** 普通新 Turn 沿用已有冷加载范围，旧 Task/Submission 可独立查询。同轮接手保留执行对象。先以信箱预留的 input ID、领取的 Turn 和原生 generation task 定位回答边界，按正式回答和采用回执判断是否续办。对照选中后撤回、命令抢占和选空后崩溃的恢复轨迹再定列或索引。Stop 的公开入口用 Session 和开场信寻址，由控制面校验并解析内部工作 ID，见 12 月 4 日方案。以原目标去重（重试、两个浏览器、同工作跨 fencing），定义 Kafka 确认不明时的查询/重投、待退信截止位置、允许的中断收尾和重放后通知边界。Stop 先于目标工作的正常完成时，控制侧按已停止结算，网页遵守 Stop 的普通输出可见截止。晚于已生效正常封口的 Stop 对 T18 无效。有效 Stop 覆盖的未采用定时信由控制侧置为 withdrawn，计划下一次照常按日历和重叠规则判断。保留计划页停止资格。检查已采用的信箱来源与 Flow 在重放、Fork 和删除后仍然可定位。需要新增常态持久化信息时先评审。

**升级与并发条件。** 现有观察游标只证明封口结算，不能直接当成旧信件已读或 Stop 操作的覆盖证明。排空旧写入后，以已采用证据、旧信箱状态和未结算工作核对迁移起点，或按已批准的开发数据清理方案重建。单个原始操作只有一个结算方。覆盖旧状态码、写触发器、权限、公共回执和 UI 的所有读者，再用同一组角色镜像做新装、升级及故障测试。

**沿用已验的 Pi 和草稿边界。** Worker 把 PG 的有效历史重建为原生 StorageWrite/MemoryStorage。允许提交序号有间隔，用有序封口的原生截止与已分配对象编号恢复。执行历史保存 Entry、Conversation、Submission、Task 及恢复所需的文档事实。前台对话与对象号要一致。已结束任务和输入回执的 PG 历史仍然保留，下一 Turn 冷加载只取续聊所需的数据。分别比较续聊与同 Turn 接手的模型上下文、活跃任务和回执。流式草稿缓冲区及共享 Kafka 草稿日志已在 `131c52b2` 交付。冷 Projector 继续重放保留的原始 Session 日志以恢复包括无文字提交在内的 writer 进度。草稿只保留可见文字，纯流式片段不写 PG。保留助手 message.usage 供上下文与阈值压缩。原生提交继续完整进入 Kafka。pi.agent 配置历史和 pi.system 的模型可见声明分别验证，Stop 的半句在恢复后的模型上下文仅出现一次。

**v33 信箱与回答边界。** 普通信入队时不再绑定活跃 Turn。领取只绑定首信，afterTools 和 onYield 只预留符合条件的一封；已就绪的 Session 通过现有定向连接唤醒。使用同一 PG 预留的 input ID、Turn 和 Pi generation task，不在原生 Inbox 复制正文。用户重排改变投递顺序；Stop 使用在 Session 锁下确认的不可变入信顺序区分旧信与新信。fresh 子会话的首信走 follow_up，branch 首信保留 steer。Worker 继续通过原生 waitForIdle 收尾。

在配套服务镜像中由 Worker A 领取，对同一个 Turn 的 F1 分别在预留后但 A0 发布前、A0 已发布、F1 已发布三处终止 A。前两次 B 接手时 F1 仍为 sending，最后一次已 placed。三轮均只出现一条 F1 正文和一个 Turn，模型调用分别为 3、2、2 次（A0 尚未发布时重做请求）。复现命令为 `run-independent-session-serving-check.mjs <tag> --load --followup-before-answer`，另两处用 `--followup-after-answer` 和 `--followup-after-placement`。独立 PG 信箱、迟到来信、显式 Stop 退信/暂挂与领取回归已通过。当前的异步采用投影到同步已读观察仍是单独的下一步。

### v34 控制侧结算已读

Projector 收到采用回执后，在异步提交的投影事务中写下正式输入和原生回执。控制侧按分区范围读取这两份证据，在同一笔同步事务中更新信箱、结算封口、推进观察进度。每页按 Kafka 位置划界，同一位置的事实一起处理。网页的已读通知由控制事务提交触发，重新连接时可查已结算的信箱状态。切换安装器要求先排空旧写入，再对账旧游标之前尚未结算的输入。Stop 命令的有序观察和去除投影的租约依赖继续列在第 4 项。

在配套镜像中锁住观察器，等待原生输入和封口都投影完成。此时 Session API 仍显示待采用。立即重启隔离主库，释放锁后控制侧结算已读；再次重启，原信与封口仍在，模型只调用一次。首次演练发现 PG 断连会使 API 进程退出，已给空闲和借出的数据库连接接入断连处理。复现用 `--load --control-seal-observation`。此测试核对可见结果，并不要求首次崩溃恰好丢失未刷盘 WAL。

同一候选还验证了手动压缩换机、F1 已经采用后换机，以及错过工具边界的子会话 steer 由下一次领取开新 Turn。三副本 Kafka 与真实 PG 的整组回归 31 个文件、57 项通过。

**网页与旧库升级。** 在公共 SSE 已完成订阅的情况下，单独锁住封口行的插入。页面在放行封口之前就收到了本次输入的 `input.placed`，共一次，API 信箱快照也查到了同一个 ID。用 v33 镜像建立旧库后升级，旧观察游标为 15；offset 12 中有两封信各有原生采用回执，两封均变为已读，只有预留而无原生回执的第三封继续为 sending。复现分别使用 `--load --input-read-before-seal` 和同一选项加 `PI_CLOUD_CHECK_QUEUE_UPGRADE_FROM=<v33-tag>`、`--receipt-upgrade`。

**裁剪对投影路由的影响。** 同一会话依次完成第 1 代和第 2 代，再通过 Session API 裁到第 1 轮，保留网页会话 ID 和独立 Fork。在隔离库中将回收任务提前到期，用真实回收器清理。此时当前 Flow 已切换，PG 可见最高代际为 1，原始 Kafka 分区里仍有第 2 代的提交，当前记录携带逻辑 Session、Turn 和代际。冷 Projector 使用现有 Turn 和 Flow 查询成功拒绝了整段旧提交。若移除这次查询，单比较现存历史的代际不足以判定新旧。后续改动须让同一个用例在禁止读取 Turn/租约后仍通过，并覆盖新 Flow 第一条输出与空输出故障封口。复现使用 `--load --cursor-gc`。

**相邻服务验收。** 定时 steer 赶上人类 Turn 时，计划页被拒绝停止这轮工作。如果下一次触发独立开启工作，删除计划只允许停止计划自己开启的那一轮。公开输入 API 对冲突返回客户端已支持的结构化错误。用候选 CLIProxyAPI 镜像和模拟模型上游重新验收，1 次请求将 started、attempt、usage、finished 四条回执直接写进 PG，计量服务未启动。延迟首次沙箱绑定时，同分区的另一个 Turn 正常完成，工具取消仍指向原操作。后者使用受控的执行端，真实 Guest 的最终联验另行进行。

**累计用量投影暂缓。** #52 保留每份助手回复的 `message.usage`，并沿用模型网关的独立用量回执。当前无需单独查询原生 Conversation 累计值，PG 对 `pi.usage` 最新值的投影移出本次切换。日后出现具体读取需求时可复用[已有累计值实验](minimal-projection-usage-20261120.md)。

**整版上线。** 接好真实 Guest/各受影响执行后端和目录回包，联验原始模型回执与沙箱用量源、Fork/裁剪、热续聊和网页导航。复用[第 6 节的固定轨迹及发布门槛](#6-性能故障矩阵与发布)，串行对照可见消息/s、末次输出至收尾的 p95/p99、Kafka 积压及排空。另测大量真实文字片段、网页翻页/重连、双 Projector 换主和 PG 崩溃。对 SQL 长尾检查实际读写、锁和执行计划。持续跌出基线或需要更改存储边界时，先定位再讨论。最后由同一提交构建、核对镜像 digest，排空与迁移后走真实公共入口验收。管理员账单汇总留给独立的计量工作。

## 网页分页、上下文与热缓存的配套切换

[ADR-0389](../adr/0389-retire-gitlab-and-interactive-workspace-access.md) 纳入同一切换。优先处理正文范围、压缩恢复和封口观察。会话左缘最多展示 20 个短横标记，跟随正文滚动定位。悬停或键盘聚焦时预览开头 60 字，点击跳到对应输入。用可见范围内的双向窗口覆盖长会话、Fork、裁剪和子会话。GitLab 内置凭据和 Issue、网页 SSH、工作区终端退役在最终制品复验前完成，同时检查 GitHub、文件浏览、预览和 Guest 工具。后续 Connector 单独设计。

### v20 候选进展

导航输入范围查询已改为读取当前 Flow 和冻结段的已采用输入。真实浏览器验证 60 条输入的滚动窗口与 20 个标记上限，并通过 PG、Session API 和浏览器验证子 Agent 逐层进入与返回。Fork 和裁剪操作的资格校验仍独立执行。本次仅替换导航读取，聊天正文分页和模型上下文索引仍在后续清单。

已从候选代码和 Helm 移除 GitLab 项目接入、Issue 回调及同步、GitLab 沙箱凭证下发、网页 SSH 票据及网关、工作区终端入口。保留已有安装凭据与 Workspace 文件。共享数据库迁移 235 清理退役的短效 SSH 票据、GitLab 同步队列及触发器。GitHub 和开发机隔离 PG 用例共 24 项通过。

分区恢复查询已解除对 `session_history_edits` 的依赖。候选安装版本 20 移除 GC 的 Kafka 位置触发器，保留行政操作记录和引用检查。三副本 Kafka 与 PG 演练中，同分区的投影位置在物理回收后从 26 回落到 9。仍在 Kafka 的旧会话记录重放后没有复活正文或获得派发许可。Kafka 下界进入 23 后，冷启动从 23 读最后三条记录。后续的共享草稿与独立控制结算验收见下节。

### Kafka 共享草稿的安装与接手

沿用 v32 PG schema。在源 Topic 所在的 Kafka 集群创建 compacted Topic，其名称绑定源集群及 Topic ID，分区数、副本数和最小 ISR 与源的要求匹配。只接收通过 fencing 的可见文字。每个草稿按租户、逻辑 Session、历史 Flow、Turn、writer 代际和消息 ID 隔离；分块以 16,384 个 UTF-16 单元为上限，只更新变化的尾块。完成或替换按原消息收回，封口清除原 writer 的草稿。物理空间由 broker 压缩回收。

同一分区把改变的块、删除键及覆盖位置 S 在一笔 Kafka 事务中提交。S 是已处理的原 Session 日志位置。读取者只读已提交事务，并核对源身份、存活键数和键值摘要。写入复用当前消费者组成员的派发边界，草稿事务不提高派发许可。文字变更从第一条起约 200 ms 合批。只有源位置前进时，按约 2 秒合批。缓冲达到字节或记录数上限时有背压。稳定回答或中断封口引起的清理先观察当前 PG 主库的 WAL 已刷到包含该次提交的位置。流式片段不写 PG。

Pi 的原生提交序号和 Kafka 源位置是两套编号。验收轨迹的第 2 次原生提交同时含用户正文 Entry 6、引用它的 Submission 7、新建的生成 Task 8 及一次 live 文档变更。第 3 次提交只把 Task 8 从 pending 改到 running。PG 的 `messages` 分开存 Entry 和同批 `role='pi.native'` 的内部写入；后者保留各写入的批内位置。组装模型请求时，Pi 按 Conversation 可见范围和压缩边界读取 Entry。执行恢复还能读 Task 和 Submission。空草稿本身不能推算 Pi 的提交序号。[Pi 1.0 上下文组装](https://github.com/earendil-works/pi/blob/a13d35a742c6ef8462812a28fbe1d8c8b7431c32/packages/durable/src/harness/context.ts)。

换主先从 broker 取回草稿，仍从可读源日志重建 Pi 执行状态，包含只改变生成尝试次数的安静提交。原始前缀验证保存的文本，采纳共享块后继续追加。草稿不保存每个 writer 的 Pi 提交号。保留窗口内的已提交键集合不完整时，不使用其 S；若完整源从 0 可读，可从源重建。已轮转且缺乏足够的原始执行历史时，保持受影响分区的恢复保护。没有声称整条执行链可以无条件从 `min(P,S)+1` 启动。

- 隔离 PG 与三副本 Kafka：旧所有者的共享草稿只到源 offset 1，保存“支付”。另一会话使 PG 的下一位置到 4。新所有者恢复 1，追加“成功”。故障封口与“支付成功”同事务落盘，下一任读到的活跃草稿数为 0。两段流式文字没有新增 PG 正文行。
- 在匹配角色中暂停 Worker，杀掉原 Projector 并启动另一个容器。独立 HTTP/SSE 订阅在没有新 token 时取回快照；原订阅可以按自己的游标续流。两个订阅的验收各用其正常协议。自动重连的老标签可能只收到 `stream.resume`；早期验收错误地要求其必定另收一个快照。
- 有效封口在 15，同一封口再次投递在 16。验证过的共享记录能证明缺口中只有已处理的重复封口。将真实 Kafka 分区下界推进到 17 后，控制侧可以结算 17 的新故障封口。无证明的对照仍暂停该范围；重复或换主没有再次启动外部工具。
- 状态测试覆盖大于 4 MiB 的多字节文字、带多个块的重建、替换与删除隔离、退休时 WAL 暂未刷盘、缺块及源可重建/不能重建的两种情形。超出单 writer 的内存预算时继续使用保留源恢复完整中断正文。

同机串行回放相同的 64 Turn（1,280 次工具调用、1,280 份结果、64 个完整回答），4 分区、64 槽、PG 2 核。第一组按原 v32、共享草稿候选的顺序运行，分别为 399.1 和 162.7 条可见消息/秒。反向加分段计时，候选为 188.0、原 v32 为 179.0 条/秒。四轮最终 Kafka lag 均为 0。反向测试中，两版最慢封口的大部分时间均发生在 Kafka 确认至进入 Projector 本地队列之间，候选为 5.84 秒、原版为 4.94 秒；进入处理函数至封口写入 PG 分别为 3.6 和 6.5 毫秒。这两对短测不足以确定持续容量或固定回归幅度。

该混合轨迹在共享 Topic 写入的文字字节数为 0，能量到维护覆盖位置的成本。仅推进 S 从约 200 ms 改为约 2 秒合批后，完整角色验收期间的草稿事务由 251 笔降为 37、27 笔。这些数包含测量窗口外的角色验收。大量并行文字流、持续高峰和主动分区迁移仍列入整版容量验收。

使用 `check-projector-partition-transfer.mjs shared-drafts`、`shared-rotated-seal` 和 `quiet-native-cut` 重现分区交接。使用 `run-independent-session-serving-check.mjs <tag> --load --stream-replay` 测量新容器与网页，`--control-seal-observation` 重启真实 PG。共享草稿已进入同一个 #52 服务分支；真实生产执行端、整版容量和生产切换仍待验收。

### v32 首次沙箱绑定移到执行侧

独立 Session 的 Worker 接受已授权的 Bash，先在自己的 Kafka 回包通道登记等待者，再把 Pi 已校验的工具意图和原操作号发出。Projector 异步投影，等该位置取得 Kafka 派发许可后，将逻辑操作交给 Tool host。准入请求携带租户、会话、Turn、writer、操作、原回包地址和源位置。Tool host 通过已认证的执行端口取得接单回执；VM 的准备和 Guest 接单在执行侧继续。HTTP 投递结果不明时保持原回包等待，不重发。取消引用同一个操作，执行器只查原绑定。Projector 不再选择沙箱、写入或清理 `workspace_route_spans`，排空升级从候选库物理删除该表。Worker 没有物理路由。

资源预留现在从同一个只读视图核对原 Turn 的计算身份。旧部署由自己的 Run/子会话提供，独立安装由冻结的 Turn 工作区授权提供。原有租户、Workspace、Worker 代际、有效期、撤权和物理所有权约束继续生效。此前测试直接插入预留行；改走真实资源管理器后，v31 对合法弹性 Turn 也返回 ownership_lost，修复后合法预留成功，替换计算身份仍被拒绝。实际物理代际由资源管理器在确认绑定的同一事务中写入 Turn。

- 隔离 PG 与实际的 HTTP 接单、资源预留、绑定登记和固定 Guest 执行适配器测试中，人为卡住虚拟机准备。在卡点上，Bash 意图已经提交，Turn 的物理绑定为空，同分区另一个会话继续投影。放开后只登记一次原绑定；重读已投影意图没有再派发。该项替代供应商创建和 Guest 设备传输。
- 使用配套 API、Worker、Projector、Tool host 镜像与三副本 Kafka，通过公开会话接口发起真实 Pi Bash。受控执行端扣住原回包时，在同一分区提交的另一条聊天完整结束。原操作的结果随后入历史，第二次调用的 Stop 到达同一操作号。第三次在获准后杀掉 Worker，接手者把原 Bash 结果记为 unknown，没有再次派发。新装和 v31 排空升级均通过。此项替代物理执行端，尚未验证生产 VM。
- 数据面请求继续使用现有执行服务的凭证和固定 Guest 传输。Tool host 通过 `PI_CLOUD_SESSION_EXECUTION_BASE_URL` 访问独立安装对应的执行端口。实际供应商冷启动、各后端的撤权与匹配发布拓扑仍待联调。当前 Worker 放开了工作区授权中的 Bash；其余固定工具的 Worker 接线及恢复另行验收。
- 本轮首次领取时，已有的 Turn 状态更新同时把项目环境版本 ID 冻结在工作区授权里，不新增一笔 PG 写入。开发机沿用其已固定的环境版本。实测在领取与首次 Bash 之间启用 V2：原 Turn 从已停用的项目版本选回 V1，同一会话下一 Turn 选 V2。在第二轮运行中再启用 V3，故障接手改变 writer，Turn 仍使用 V2。物理代际与项目环境版本各自独立；一旦确认过物理分配，另一分配不能通过预留检查。

在包含版本冻结的 v32 镜像上回放同一份 64 Turn 记录，2,624 条可见消息为 183.7 条/秒，最终分区积压为零，收尾 P99 为 2.24 秒。角色统计的 1,511 笔原生投影事务均为异步。这是固定输入的短时回放；慢绑定实验另行运行，未测真实 VM 集群的容量。

复现使用配套镜像执行 `scripts/run-independent-session-serving-check.mjs <tag> --load --workspace-first-binding`，迁移对照设置 `PI_CLOUD_CHECK_QUEUE_UPGRADE_FROM` 并加 `--binding-upgrade`。资源所有权与延迟准备使用 `turn-allocation.integration.spec.mjs`。

### v31 控制侧观察封口

Projector 以事务级 `synchronous_commit=off` 投影原生提交、有效封口和迟到的封口诊断。未被正式回答覆盖的可见文字随有效的中断封口一起写入。原生投影 SQL 已移除直接结算 Turn 的入口。控制侧沿用现有 scheduler，同分区 Projector 发布封口后触发约 200 ms 的合并提醒。scheduler 独立每 1.5 秒拉取已就绪的分区，即使最后一条提醒丢失也会再检查。两者在现有部署里同进程，观察使用控制侧连接池和单独的事务。

每次观察用 `one_seal_per_position` 索引按源顺序读最多 64 个有效封口。同步事务复核 PG 启动时间、原租约与 fencing 代际，把旧租约的释放、Turn 和信箱的变更与本分区最后已结算的封口位置一起提交。新租约仍由领取事务签发。普通消息和流式片段不推进这张控制侧进度表。正常封口已生效时，迟到的 Stop 返回冲突；故障封口等待结算时可接受 Stop，接手者继续处理同一 Turn。网页可以先读到封口，续聊缓存和下一轮领取要等同步结算。

- 新装、排空后 v30 → v31 升级及原生回归均已在隔离环境运行。控制事务注入失败后，封口仍可读，旧租约、待领状态和进度未改变。用一页一条的实测验证分页、中间停顿以及重复观察较早上界。四种 17 MiB 图片历史的内存、SSD 和 Stop 续聊均通过。另一次锁住控制进度，在网页显示 32 字节后同时杀掉 Worker 和 Projector，等替代 Projector 写入故障封口才按 Stop。解锁后 B 处理了同一 Turn 的 Stop，下一轮实际模型请求含原文。
- 在实际角色间锁住控制进度表，让 Pi 完成回答。另一个连接已能读封口，Turn 仍在运行，旧租约仍开放。此时请求 Stop 被拒绝。立即停止 PG 后重启，调度器经恢复后的所有者重新取得上界并结算；第二次立即停止并重启后，同一条已观察封口和进度都在。模型总请求数为 1。这项试验验证跨数据库重启的结果，未断言第一次崩溃一定丢了未刷盘 WAL。
- 相同的 64 Turn 原生轨迹，包含 1,280 个工具调用、1,280 个结果、64 份回答，4 分区，PG 限 2 核。v30/v31 顺序回放分别为 145.7/117.9 条可见消息每秒，端到端收尾 P99 为 3.02/8.42 秒。v31 的历史插入 P99 为 8.22 秒，从插入封口到控制结算的 P99 为 0.33 秒。两轮均排空。v31 这一轮角色统计的 1,657 笔原生投影全部异步。第一组期间这台机器还在运行独立故障验收。
- 反向按 v31/v30 再测，逐条采集封口分段时序，分别为 164.2/172.6 条可见消息每秒，端到端收尾 P99 为 5.66/1.39 秒。v31 最慢的一个 Turn 从 Kafka 确认到进入 JS 队列等了 5.42 秒，其中 2.74 秒与同分区前序 PG 请求在途重合；进入处理函数到插入封口 8.5 ms，封口到控制结算 199 ms。v30 最慢的一个 Turn 在 JS 队列内等了 1.11 秒。采用同一轨迹不能固定随机 Session 在分区上的分布。这两轮均排空，尚未证明持续容量或一个固定的性能退化原因。

轮转的验收还发现一条上线限制。15 是已结算的封口，16 是它的重复投递。Kafka 最早可读位置变成 17 后，空内存 Projector 正常就绪；新 Turn 的故障封口出现在 17。控制侧保存的位置仍是 15，缺少证明 16 已处理的连续前缀，拒绝释放新租约。旧工具实际执行一次。正常分区可独立结算；这个分区需要共享 changelog 给出可验的前缀，才能跨过已过期的间隙。本次未用管理操作或覆盖游标放行。

共享 changelog 还有一个实测的存储取舍。两个活跃 writer 同分区，PG 中各自最近一次 Pi 提交都是 4，两者的可见草稿都为空。A 另有一次原生提交 5，仅设置正在等待模型的状态，之后 B 的稳定记录推进了分区位置。新 Projector 从保留的 Session 日志重放，随后故障封口原生截止号分别正确地写为 5 和 4。若要从共享草稿直接快进，应明确如何恢复这些没有改变可见文本的原生提交号。当时待验证的共享草稿与重复封口轮转已在上节完成。真正过期的原生状态仍需保留恢复保护，生产执行端、附件和匹配发布仍待验收。

复现使用配套镜像和 `scripts/run-independent-session-serving-check.mjs` 的 `--load --control-seal-observation`、`--finish-takeover --after-empty-compact`、`--mixed` 和 `--mixed --profile-terminal-queue`。真实换主、重复封口和安静 writer 的对照分别运行 `check-projector-partition-transfer.mjs after-seal` 与 `quiet-native-cut`。

### v30 从封口前的历史接手

候选安装物理删除 `turns.native_work_handoff`。故障封口继续记录原 writer 的截止序号和中断正文。Projector 停止在每次原生提交时维护整份交接状态。接手方在 PG 的同一个只读快照中定位生效封口，按原生对象 ID 取本 Turn 截至该处的任务和采用回执，按压缩标记、原模型请求截止点和未决工具读取正文。本轮冻结的模型配置、有效工具目录版本、原操作与回包引用继续来自各自的已接受事实。恢复没有新增常态 PG 写入或另一份封口快照。

- A 已写最终回答但没来得及发 finish，B 在同一 Turn 直接结束。模型共调用一次，只有一份回答和一个对用户生效的终态。交接时追加 follow-up 的对照共两次模型请求、两份回答，输入只采用一次。
- A 在 32 字节文字已经显示后失联，用户点 Stop。在 B 领取前，冻结的半截正文和故障封口已一起落库；下一轮实际模型请求包含这段文字。恢复仅还原已显示的普通文字及其阶段。Pi 的中断消息使用空用量结构；平台的用量证据仍是模型网关回执。独立 Worker 的原生累计用量文档沿用普通续聊的初始化策略。
- A 的 MCP 调用被远端接单后终止 A。分别让原回复在 B 启动前进入 Kafka、在 B 挂回原等待之后才发送。两次 B 都核对了同一操作、Topic、分区、读取位置和截止时间；远端各调用一次，PG 中各有一个正式结果，B 的下一次模型输入含原回复。
- 用真实 Pi Bash 定义和受控执行器截断工具序列。已获准的命令没有结果时，B 给模型一个状态未知的结果；已有正式结果时，模型直接读到原结果。两种情况下 B 都只派发后一个尚未获准的命令。这个实验覆盖 Pi、投影与执行准入，不代表已接通生产 Guest。
- A 选好压缩范围后在摘要请求失败的退避期退出，B 仍使用任务 18、同一段原文和指令，等原期限，只重试一次。另一个在选择之前中断的用例由 B 执行选择。父子各自的租约和多次换机通过三副本 Kafka 回归。

同机按 v29、v30 顺序回放相同的原生 Pi 记录（SHA-256 前八位 `2f906ba6`）。PG 限制为 2 核，4 个 Kafka 分区，64 个 Turn 各产生 20 条工具调用、20 条结果和一条回答。下表从开始投信计时，直到观察到全部 Turn 封口。吞吐分子是 2,624 条可见消息。两次均写入 10,560 批原生记录，最终 Kafka 积压为零。模型响应使用同一份录制输入。

| 候选版本 | 可见消息/秒 | 总时长 | 封口投影 P99 | PG CPU 时间 | WAL/Turn |
| --- | ---: | ---: | ---: | ---: | ---: |
| v29 | 180.8 | 14.51 秒 | 2.09 秒 | 27.05 CPU 秒 | 298.0 KiB |
| v30 | 167.8 | 15.64 秒 | 2.37 秒 | 29.16 CPU 秒 | 297.6 KiB |

此前单次 v30 回放为 158.5 条/秒、封口 P99 2.85 秒，同一份输入的上次 v29 样本是 215.9 条/秒、1.66 秒。这些短时突发数据不衡量大历史 Turn 冷接手的耗时。

反过来先跑 v30 再跑 v29，两次都打开 `--profile-projection-sql`。v30、v29 分别为每秒 181.8、185.2 条，封口投影 P99 为 4.58、2.53 秒。PG 的 `append_source_messages` 在两版各调用 10,560 次，跨连接累计执行 23.87、24.06 秒，其中 `INSERT INTO messages` 分别占 18.10、18.92 秒。这些是有包含关系的语句耗时，不能相加。v30 在第 10.8 秒的四个分区积压分别为 11、501、943、67，v29 同时点为 607、13、22、143。最后一次 Kafka 写入确认到观察到全部封口相隔 2.89 秒和 1.09 秒。长尾与末段不均匀的分区积压同时出现，还需在最终匹配版本分解排队和提交时间。这批负载没有杀 Worker，不经过新增的故障读取 SQL。

普通接手 Worker 只从 PG 读取会话历史。MCP 依约接回原操作的 Kafka 回复。Projector 的异机草稿追赶和控制侧独立结算另行验收。本版尚未切生产。

复现使用 `scripts/run-independent-session-serving-check.mjs <tag> --load --audit-handoff`，分别加 `--finish-takeover --after-empty-compact`、`--stream-handoff --stop-after-loss` 或 `--mcp-inflight-handoff`（先到回包另加 `--early-reply`）。Bash 对照由 `check-unsettled-send-source.mjs --bash` 和 `--bash --known-result` 执行，压缩退避由 `check-compact-recovery-source.mjs --during-backoff` 执行。

### v29 原生记录与 turns

同一次 Pi 提交里的用户正文沿用原来的 `messages` 行。任务、采用回执等原生写入以一批一行的 `pi.native` 记录进入同一投影事务。记录保留原生对象、批内位置和 Kafka 来源，文档创建保留地址与编号。空闲续聊按有效封口的提交序号，从当前 Flow 的条目索引和原生对象编号索引取得下一可用号。流式文本片段与用量文档更新仍沿原路径。网页、导航与子会话继承正文均跳过内部记录。

复现“已采用，尚未请求模型就 Stop”时，原生第 3 批的用户条目 6、采用回执 7、生成任务 8 可在 PG 中核对，下一号为 9，网关的请求数为 0。随后在同一会话手动压缩成功。通过逐批比对三副本 Kafka 检查任务内容、原生写入顺序和来源位置。Worker 故障前已经提出创建子 Agent、尚未获准时，接手方按原生生成任务保存的请求截止条目继承上下文。

候选安装删除 `turns.history_head` 和 `pma_segments.runs`。排空升级时只从旧表头迁移已经使用的编号下限，历史中没有过的原生任务不会被编造出来。Worker、故障接手、定时投信、资源路由和 Fork／裁剪／回收分别读取物理 Turn 或执行历史。故障交接包、控制侧独立结算及草稿恢复仍按各自的切换门槛验收。

在 `--audit-turns` 验收中，先确认候选 schema 没有旧视图或引用旧关系的存储函数，再临时改名隔离库里原本已停写的 `public.runs`，让误用搜索路径的查询显式失败。删除和裁剪走同一套子树锁和 Turn 封口校验；独立租约处理器发出故障封口，Supervisor 管理连接及退役，等待已领取的 Session 完成封口。生产库未做临时改名操作。

混合负载使用同一份原生 Pi 记录，4 个 Kafka 分区、64 个 Worker 空位、PG 限制 2 核。64 个 Turn 每个包含 20 次工具调用、20 个结果和一次回答，共 2,624 条可见消息。新布局另外保存 10,560 个原生对象批次，内容 3,790,272 字节。两次 v28 对照分别为每秒 215、250 条可见消息，WAL 约 99 KiB/Turn。两次使用数值编号索引的 v29 运行分别为每秒 177、183 条，WAL 约 297–298 KiB/Turn，收尾投影 P99 为 1.85–2.77 秒，v28 为 0.26–0.34 秒。这些是同机短时突发回放，各次均排空。差异与记录更多原生任务生命周期引入的写入量一致。完成视图退役和命令回包改造后，在 `--audit-turns` 下复测同一份输入，12.15 秒内投影全部 2,624 条可见消息（215.9 条/秒），最终 Kafka 积压为零；收尾投影 P99 为 1.66 秒，WAL 为 300.4 KiB/Turn。短测吞吐有波动，三个新版样本都观察到了额外的写入量和更长的收尾 P99。

复现用 `scripts/run-independent-session-serving-check.mjs <tag> --load --audit-turns`，分别加上 `--settled-allocations --stop-at-placement`、`--command-releases --branch-proposal-handoff`、`--schedule-behaviors --schedule-history-only` 或 `--cursor-gc`。混合对照使用 `--mixed`、`PI_CLOUD_CHECK_TURNS=64` 和指向同一份输入的 `PI_CLOUD_CHECK_MIXED_TAPE`。

### v28 独立 Worker 的绑定与原生编号

独立 Worker 从领取的 Turn 绑定模型和运行配置。原始 Kafka 提交中不再创建或更新 `pi-cloud.run`。旧线上家族执行入口仍使用原有适配。在三副本 Kafka 和 PG 的验收中，A 的模型读到条目 9，条目 10 提议创建继承上下文的孩子。停掉 A 时，命令尚未获准，子会话数为零。B 接手后完成登记，只有一个孩子。它的 Flow 截至条目 9，并成功向父会话发信。已获准命令重复投递仍返回原回执。

Fork 的内存与 SSD 缓存通过源 Flow、有效封口版本和 PG 选出的可见条目坐标匹配。将测试库的源 Turn 表头清空后，热分叉加载约 17 MiB 的上下文仍与冷读一致，PG 正文读取为零。普通续聊的提交序号和压缩范围来自有效封口与压缩标记。v28 仍有编号与缓存校验的旧表头读点，v29 已移除。

首次输入采用前按 Stop、空 compact、等待模型首字时 Stop、正常回答、已有历史再次在采用前 Stop，PG 可见编号推算和原生下一编号分别为 6、10、15、21、21。在另一次独立验收中把 Stop 移到 Pi 接受首条输入之后。原生第 3 批同时创建了用户正文 6、采用回执 7、模型任务 8，模拟网关收到的模型请求为零。PG 可见的最大对象是 7，而实际下一号是 9。现有表头继续保护这个边界。仅在真实编号超出已保存记录时推进 Flow 的编号下限，属于待评审方案。

在独立 PG 中用候选表结构创建 100,000 个 Flow，四轮各更新 5,000 次已有行。单条按主键更新编号下限的平均服务端执行时间为 0.071 至 0.110 毫秒，平均 WAL 为 271 至 284 字节。每轮共用一笔事务，测量不含独立网络往返、每行提交或线上抢锁。缺口在真实流量中的出现率仍未知。[写入测量脚本](../../scripts/experiments/minimal-session-storage/allocator-floor-study.mjs)。

隔离升级从 v27 进入 v28，先验证活跃 Worker 阻止迁移，再在排空后确认 Topic 和原有视图接口。

复现时用同一组角色镜像运行 `scripts/run-independent-session-serving-check.mjs <tag> --load`，分别追加 `--command-releases --branch-proposal-handoff`、`--settled-allocations --stop-before-adoption` 或 `--settled-allocations --stop-at-placement`。测试使用模拟模型与真实的 Worker、PG、Kafka、Projector 和命令执行器。

### v27 故障接手和分叉的历史边界

在空会话手动压缩，第一轮有真实封口和 5 次 Pi 提交，正文有 0 条。第二轮 A 完成回答后失联。v26 的 B 无法接手；旧读取器把“上一轮至少有一条正文”当作恢复条件。v27 从控制侧已结算的上一轮查找同租户、同历史流、同封口编号及 Kafka 位置的有效封口；原窗口仍在时核对已释放的 writer 与确认位置。原窗口已删除时，其租约登记可随之清理；保留的控制记录和匹配的有效封口仍可证明共享历史的截止点。从封口读取原生提交上界，从已有索引取其范围内的最后一个压缩或重置标记。故障封口的写端、接手的 Worker 和重开的 Projector 共用该边界。没有新增持久化行。

独立角色验收中，在 A 发出最终回答后清空**测试库**里上一轮的旧表头，再让 A 故障。B 接手同一 Turn，用户补一条 follow-up 时模型一共调用 2 次；改为 Stop 时一共调用 1 次。原回答均保留一份，最终各有一次对用户生效的结束事件。此检查只消除了对**上一轮**旧表头的依赖，当前 Turn 未完成的原生任务仍有交接包使用方。[真实接手验收](../../scripts/experiments/minimal-session-storage/check-finished-takeover.mjs)

网页 Fork 以选中回答所在 Turn 的有效封口作提交上界，并取可见范围内实际已提交的最大条目编号。若下一轮已有正式起始输入，使用它新分配的编号缩小索引查找范围。子 Agent 以父模型请求的原条目和提交上界截取。该历史实验在存储层构造了不同的编号顺序。例中较早提交的编号 80 可见，选中的回答编号 60 可见，晚于封口才提交的编号 42 不可见；孩子在自己的流中使用新的文档编号。保留了 25,000 条更晚的正文，再做 12 次旧位置的网页 Fork，隔离 PG 中每次仅创建分支描述；本机中位约 4.1 毫秒，未测线上容量。裁剪和删除继续拒绝未结算的工作。[当时的双坐标实验](https://github.com/cookerpapa/pi-managed-agents/blob/a69207b8/scripts/experiments/minimal-session-storage/check-fork-seal-boundaries.mjs)

**v27 旧适配器的编号反例，v28 已拆除该文档。** 在真实 Worker 绑定之后、首次从信箱采用用户消息之前按 Stop。模型调用为 0。新会话的第 2 次 Pi 提交中，Worker 适配器创建内部 `pi-cloud.run` 文档 6，同批在 `messages` 中保留 `pi.agent`。仅用候选保留记录中显式可见的对象编号计算，得到下一编号 6；原生提交和现有旧表头均记录 7。在单独的隔离反例中让下一轮用 6 起步，真实 Worker 再次创建文档 6，保留上一轮记录的原生 Pi Storage 拒绝这次重复创建。默认实现继续使用正确的分配值。已有聊天后重做同一个 Stop，得到 25 与 26 的同类差异；空压缩、已发模型请求才 Stop、普通最终回答三组对照中两种计算一致。这个结果排除了简单的“最大 ID 加一”；没有证明必须保存完整的旧表头或整份运行文档。[分配核对](../../scripts/experiments/minimal-session-storage/check-settled-allocations.mjs)。该文档由平台适配器定义。已创建的 branch 子 Session 由自己的 Flow 分段保存可见范围；获准待创建的委派已有含原始范围的命令。是否移除适配器文档取决于它的其余读端，特别是提议已形成而工具尚未获准时的接手。这个阶段没有新增常态分配水位。

### v25 网页读取会话历史

Session API 从逻辑会话定位当前 Flow，按祖先段的原生条目范围和提交上界逐段读取正文。游标绑定到可见 Flow、来源流和原提交位置，单页仍使用记录数与字节数预算。按本页选中的 Turn ID 将正文组成客户端原来的响应格式。用户和 Agent 已采用的消息、原附件引用和定时计划标签属于消息本身。运行中工具使用已批准的调用事实；正式结果出现后接替其展示。对正在显示工具的旧游标仍可继续查历史。故障封口的半截文字由同位置的有效封口定位，原生中断回答补齐后同一段文字只显示一次。

输入被 Worker 取走时，已有的信箱事务顺带带回本轮序号和时间。这两个原有的客户端字段随首条被采用的消息保存，投影无需再查 Turn；信箱在原有确认更新中清除临时值。压缩命令保留投递时的 Flow 用于观察。普通模型文本、工具结果和流式片段均不写这些表头信息。Guest 和 MCP 需要给刷新页面展示已获准、尚未结算的工具；复用既有工具意图格式，在原事务保留任务和原调用的对应关系，展示参数仍从原提议读取。

验收使用隔离 PG、三副本 Kafka、实际角色服务和模拟模型。无权读取 `turns` 或 `runs` 的 PG 身份能读取列表、导航、首屏和导出。定时计划独立开启一轮并完成 32 次 MCP 调用；中途刷新能看见正在执行的调用，随后继续使用原游标能读到其结果。分叉后删除原会话与原计划，双向翻页仍能找齐 32 项工具结果，保留计划来源与更早的附件。裁剪使原游标失效。关闭旧 Worker 和 Projector 后，接手前的页面也能从 PG 显示已冻结的 32 字节片段。旧版基于 Turn 的两个翻页函数在本次配套升级中移除。另验证旧候选库缺少来源信件时，定时首条消息的标签仍能从保留的 Turn 一次性回填。运行中的控制操作使用原有的调度事务。

### v26 长 Turn 的分页代价

在隔离的两核 PG 中生成一轮 25,000 条正文，另一个 Flow 有 2,048 个已封口 Turn 和 256 行残留草稿。分别从最新位置和中间游标读取 64 条。旧读法先合并正文与残留草稿，再排序截取；取关联工具提议时，执行计划还可能按整轮扫描，再匹配提议 ID。新读法让两条来源各取至多 65 个索引位置，合并后只为选中的坐标取正文和可见提议。仅为残留草稿增加按租户和 Flow 查找的部分索引，既有 v25 安装可并发建立它。按 Turn 跳转先定位其物理流，仍核对分支的截止点。

| 位置 | v25 整页中位数 | v26 整页中位数 | v26 选位置的 PG 执行时间 | v26 取正文的 PG 执行时间 |
| --- | ---: | ---: | ---: | ---: |
| 最新页 | 411 ms | 18 ms | 0.32 ms | 0.50 ms |
| 中间页 | 451 ms | 22 ms | 0.55 ms | 0.55 ms |

每种位置预热一次、连续测 12 次。整页指读端函数返回，包括数据库连接往返和构造客户端响应，不含浏览器渲染。SQL 执行时间取自另一次 `EXPLAIN ANALYZE`。回归检查每个实际消息扫描节点的行数；未测生产高峰容量。配套镜像也复验了物理回收与 Kafka 轮转：同分区保留的 PG 位置从 26 经 18 回到 9，Kafka 下界为 23，冷启动从 23 读取余下的 3 条、4,037 字节。[执行计划验收](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/check-visible-message-plan.mjs)。

### v24 用户 Stop 后的续聊

用户主动 Stop 时，Worker 等 Pi 中断当前操作并保存半截回答，发出结束记录后可提供本轮的内存或 SSD 缓存。每次领取顺带返回上一轮已生效的封口编号，与读取上一轮工作目录共用同一次索引定位。续聊只复用与该编号、Flow、原生提交和正文范围吻合的缓存。若控制侧将迟到的正常结束改判为 Stop，或封口时仅 Projector 握有额外文字，则选择冷读。调度通知用封口编号定位候选 Worker，Fork 仍核对来源段的可见范围。

隔离 PG、两个独立槽池和真实 Pi 的图片会话测试包含 17 张图，用户在一段回答只输出一部分时按 Stop。两种缓存得到的模型上下文分别与强制冷读逐项计算的摘要相同，均保留一条中断说明。冷读返回 17,850,258 字节正文；内存和 SSD 命中读 PG 正文均为 0 字节，SSD 读取本地 17,850,258 字节。这里度量正文传输；领取等控制查询仍然存在。在隔离的完整角色镜像中，A 已生成回答但其结束消息尚未发布，随后先投影 A 的故障封口，B 接手时收到 Stop。最终只发生一次模型请求，查得 B 的有效封口编号与 A 准备发布的编号不同。另验证 v23 配套迁移到 v24 与重复迁移。普通恢复、Fork 的提交上界和原生编号仍有旧字段使用方。

### v24 网页分页的定时来源核对

通过会话 API 创建一个会话，让模拟时钟到达真实计划的触发时间，Worker 领取其输入并回答。在回答处手动 Fork，通过 API 删除原会话，再读取保留的分支。原会话的信箱记录与计划记录各剩 0 行。分支仍显示原计划名和原定时间。此时保留的首条正文有 `input_display.source`、`text` 和 `initial`，没有结构化计划标识或到期时间。候选版的 Session API 还读 Turn 的 `scheduled_origin` 并返回给浏览器。ADR-0388 已要求将普通翻页切换至可见历史。是否保留完整计划标签由产品确认，复现本身不增加任何业务存储。[真实路径验收](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/check-schedule-behavior.mjs)。

### v21 分支冷读

正式 Entry 的投影在原 INSERT 带入 Pi 已确定的 `context_head`，只有带标记的行占用定位索引。分支读取器先在可见段及提交上界内查标记，再取保留范围内的正文。升级时在排空后从既有原文一次性填充标记。隔离 PG 对照中，512 条历史在压缩后取回 9 条正文、910 字节。Fork 的可见位置早于同一压缩点时，取回它应继承的 506 条、4,244,286 字节，其中包括旧图片大小的测试文本。此结果度量正文传输量。普通续聊和缓存的其他 `history_head` 使用方仍待配套切换。

[ADR-0388](../adr/0388-reading-visible-session-history.md) 与下节的 compact、删除记录改造在同一 #52 候选上实施。v19 普通续聊仍读前一轮 `history_head`，Fork 冷读按 64 条倒取，网页按 Turn 选页，Worker 目前只为正常完成生成缓存。

1. 先确定每个读端使用的权威坐标。用多次 Fork、裁剪和源会话删除的同一组数据核对可见段、条目范围和提交上界。对照 Pi 的提交序号、对象分配、压缩选区和中断输出，覆盖空压缩与故障接手。逐项迁移 Fork、裁剪、唤醒和缓存对 `history_head` 的依赖。
2. 网页沿可见段按正文分页。已采用的首条输入、steer、follow-up 及附件随历史可读，长 Turn 可以跨页，压缩之前的历史仍可上翻。分别计数正文查询和状态、导航查询。Worker 先用索引定位当前分支可见的压缩或重置标记，再取实际需要的正文。用摘要前保留的原文、Fork 截止后才出现的摘要，以及读取边界外的大图核对结果和传输字节。
3. 调度继续按来源 Flow 和版本定向唤醒，Worker 只复用完整匹配的内存或 SSD 缓存。覆盖普通领取、缓存淘汰、Fork 命中及缺页、用户 Stop 后续聊、故障封口与本地结束竞争。新 Worker 必须得到与权威冷读相同的模型上下文。待读写双方和旧数据处置配套完成后删除 `turns.history_head`。
4. 统一验收覆盖 Web、Session API、Projector、调度器、Worker 和 PG。对比可见消息吞吐、长尾、翻页查询、冷读传输字节和热缓存命中时的正文读取次数。下节 20 次工具调用的组件测试只验证订阅交付。

## 手动压缩和删除记录的配套切换

### v23 手动压缩的执行边界

用户在聊天中投递的压缩命令留在信箱。工具执行期间，提醒只标记本地有信。整批工具返回后，Pi 收尾当前采样任务，再在空闲的对话上执行压缩。纯文字回复在最终回答之后检查；回复中的片段或过程说明不触发查库。空闲会话照常由 Worker 领取维护 Turn。摘要和采用结果进入原有 Kafka 提交，接手复用命令、选区和退避记录。PG 仅保留 Pi 空 Inbox 的文档编号与版本，新安装没有草稿载荷表。参见 [ADR-0390](../adr/0390-serial-manual-compaction.md)。

验收覆盖同一模型回复先显示过程说明再调用工具、纯文字回复后处理信箱、无工具空会话、正常压缩后立即重复压缩、丢失通知和更换 Worker。选区前、选区后以及摘要模型返回 503 后接手均完成。v22 迁移验证先以未处理的草稿拒绝切换，排空后升到 v23；再次运行迁移保持同一状态。

### v22 手动压缩

候选安装把手动任务和摘要放置状态追加在 `messages`，保留真实的 Pi 提交序号、对象分配位置和 Kafka 来源。压缩指令由命令回执持有，摘要等待放置时沿用 Pi Inbox，正式采用后保留原生摘要条目。只追加压缩状态的投影批次允许异步提交。公开命令查询、接单去重、维护轮收尾和 Worker 接手读取这套历史。普通任务的旧交接状态仍有使用方。配套升级在排空后一次性保存旧命令的最后已知结果，迁入的观察记录不填写虚构的原生写入或 Kafka 位置，然后移除 `turns.root_compacts`。

网页以投信回执显示送达，通过开流快照和既有管理连接上的 SSE 更新状态，申请恢复游标时也能收到最新结果。其他标签页可在 Worker 尚未启动时观察排队和撤回。一次真实摘要生成后立刻再压缩，新命令返回无需压缩，模拟模型调用计数保持为一次。Chrome 验证等待放置、迟到状态和正常展示路径的压缩查询次数为零。

隔离 PG、三副本 Kafka 和真实 Pi 接手覆盖三个断点。选区前崩溃由 B 选择。A 已选范围时，随后新增的聊天正文不被纳入原摘要范围。A 已定好退避时，B 沿用原任务和最早重试时间。缺少任务或必要字段的记录拒绝恢复。单独手工删掉最新一整行可能暴露更早的有效状态，按已确认的故障边界不增加独立副本。

另在摘要生成后、聊天仍占用当前轮次时交接。用户命令通过 `user_or_agent_messages` 采用。Pi 将生成的摘要作为内部待放置的 write，非空时由 `native_inbox_payloads` 保存。此时还没有正式摘要条目。B 挂回同一任务，继续原聊天并放置摘要，额外的摘要模型请求为 0，最终只有一条摘要。空原生 Inbox 通过 Flow 上的文档坐标表示。

[ADR-0387](../adr/0387-compaction-history-and-audit-only-history-edits.md) 是 v19 之后的实施口径。旧版本的实测数据保留其版本含义。

1. 在同一候选迁移内切换压缩投影和全部读端。沿用同步投信的命令 ID、原生接收回执、已选范围、重试时间和正式摘要。在 `messages` 追加与原命令关联的任务状态，保留提交序号和下一可用对象 ID。第 4 批停在选择范围，第 5 批空结果终结时，分别在另一个 Worker 恢复。故障封口沿用原有语义。同步切换重复接单、维护 Turn 收尾、冷接手和按命令 ID 查询，然后删掉 `turns.root_compacts` 的读写。
2. 网页从信箱回执显示已送达，从已提交的接收记录显示已读取。摘要进入可见历史后才显示已压缩。无需压缩、失败、过期和取消均能按原命令结束。切换首屏快照和既有 SSE 的状态更新后移除压缩轮询。覆盖网页关闭期间完成、生成后等待放置、两条相邻命令及 Fork 继承摘要。普通工具持续执行时，分别计数快照加载、主动翻页、目录刷新和正文投影。
3. 同批切换 GC、分区恢复查询和留存测试。`session_history_edits` 仅供审计，保留可见范围切换和七天 GC 队列。已验证的草稿状态使用包含源位置的连续覆盖点，按 ADR-0387 计算起点。演练 PG 最高位置从 28 降到 9、broker 下界已到 29，以及 GC 已执行但 Kafka 仍保留原记录两种情况。验证旧历史不会重现，原工具不会再发，仍需恢复的草稿有完整来源。
4. 在同一组服务制品验收后再比较吞吐和长尾。回归普通续聊、Fork 前后可见的压缩点、热缓存和新旧 Worker 交接。其余 `history_head` 使用方单独核实，尤其是 Fork 的提交上界和缓存校验。

## 第一条真实输出与 Session API（已定案）

[ADR-0384](../adr/0384-first-output-and-session-stream-multiplexing.md) 是这两条链路的现行设计。历史章节中的显式开始行与逐会话上游 SSE 仅描述当时的实测版本。

1. 同时拆掉 Worker 单独写开代消息、Projector 等开始行才收正文、冷恢复从该行回放、交接 SQL 凭此行验权和测试人为把 offset 加一的依赖。可信 Worker 第一次真实发布携带领取的 Turn 和代际。第一片为草稿时不写 PG，覆盖草稿的重放下界必须可证明，故障接手可以仍然是同一 Turn。
2. 公共 SSE 保留。替换内部逐浏览器 HTTP/SSE 请求和字节管道；同一 Session API 与 Projector 的双向连接承载多个逻辑订阅。先订阅再取快照，按租户和会话分发，逐观看者维护接续位置。
3. 重启、换主、断线时按来源位置补齐；同一 Kafka 记录用事件序号区分。恢复到观看者位置即报告就绪。慢观看者的积压、历史裁剪或来源缺口只影响相应订阅。串行验证四分区、双 Projector、多观看者不同进度、首片跨机恢复及实际对上游的连接数，随后再计吞吐。旧负载数据只用作对照。

### v17 集成状态

| 路径 | 已替换与实测 |
| --- | --- |
| Worker → Kafka → PG | 普通提交直接开启代际，每代第一条本来就要保存的真实记录带源身份和起点，其余记录沿用原来源位置；不为写入身份增加正文行。移除专用 Kafka 类型、开始行、开始行索引和交接验权对它的依赖。同一代有效封口保持唯一。 |
| 首片冷恢复 | 原生 PG + 三副本 Kafka 测试将会话 A 的草稿放在 0、会话 B 的持久提交放在 1。PG 的下一位置为 2，A 的 PG 行数为 0。空内存所有者从来源重建了同样的 8 字节文本。缺少已验证的共享 changelog 时，移动的分区保守回放 Kafka 留存区间。长留存分区的恢复时间仍需单测。 |
| 会话 API → Projector | API 通过同一 Fastify WebSocket 入口按租户及会话复用订阅；内部逐会话 HTTP/SSE GET 已移除。8 个真实 SDK 观看者打开 4 个会话，两个 Projector 各持两个分区。观看者从 4 增至 8，API 到所有者端口的实际已建立连接数始终为 2。浏览器保留 SSE；只有完整应用的事件或快照才推进接续位置。 |
| 故障、换主与功能 | 两位观看者分别从同一 Kafka 记录的不同事件序号补齐。丢掉所有者后，即使没有新的 token 也能报告就绪。Worker 和 Projector 同时退出后 Stop 保住 32 字节半截回答。故障前已完成的回答在新 Worker 上正常收尾，全程一次模型请求。 |
| 数据升级 | 配套升级要求排空旧 writer，改用新的 Session 源 topic，避免重放已退休的协议。实测同 topic 被拒绝，旧安装中的真实回答和封口行源位置保持不变，独立开始行移除。旧 topic 的已结算历史可以保留在同一 Flow；GC 仅推进当前安装 topic 的回收证据。 |

v17 使用相同的 960 Turn、四分区、64 个 Worker 槽、2 核 PG 和原生分区队列，重放固定 Pi 轨迹。每轮 39,360 条可见消息，移除 960 个无业务内容的开启记录。首次把源身份重复附在每条稳定记录时，含排空 346.4 条/秒，WAL 为每 Turn 116,655 字节。改成只在每代第一条稳定记录上保存后，核对 960 个 Turn 恰好 960 个源身份；含排空 **365.8 条/秒**、WAL 为每 Turn **104,791 字节**、收尾投影 p99 **1.27 秒**、最后投放后 **11.63 秒**排空，最终积压零。早先 v16 两轮同上限为 374.8、401.0 条/秒。每种 v17 写法各一轮，不能视为最大容量或稳定提速。回放没有请求真实模型，也没有测试十万观看者。


本轮分别运行 55 项 PG/Kafka 传输集成和 32 项定向流式/客户端测试，另有真实角色组合验收。替换测试中的旧 SSE 配置和重复安装公共计量函数后，原有 Fork 历史和子 Agent 结果断言继续通过。生产切换仍需完成控制侧观察结算、Worker 冷恢复对旧交接包的剩余依赖，以及共享草稿 changelog 在真实保留窗口下的恢复验证。

[线上式角色验收](../../scripts/run-independent-session-serving-check.mjs) · [冷草稿与分区交接](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/check-projector-partition-transfer.mjs) · [新 API 链路测试](../../packages/control-plane/test/session-live-service.test.ts)

## 控制侧读取已处理的封口位置

Projector 在现有私有管理端口提供 `GET /internal/session/seal-bounds`。每次拉取对本主库确认一次 PG 启动时间，可合并并发读取。返回当前就绪分区的领取标识、重放下界，以及已按源顺序处理的最后一个有效封口位置。尚无有效封口时该值为 `null`；仍在追赶或已交出的分区不出现在结果中。领取标识只对该次分配有效。此接口只读，当前仍由原事务结算租约。

隔离 PG 与三副本 Kafka 的故障验收中，封口 1 在库中可见，位置 0 的处理被 SQL 锁阻塞，新所有者未发布该分区。解锁后它报告 1；迟到或重复的记录 3、4 没有推进有效上界。无后续 Kafka 消息时，立即停 PG 再恢复、以及单独切断空闲 LISTEN 连接，均使原领取失效，并在重新追平后恢复到 1。协作式交接 A → A+B → A 中，未移动分区保留任期，移走又领回的分区取得新任期。旧所有者的普通正文 SQL 在新所有者封口之后才返回时，最终各有一份回答、一次外部工具执行、一个有效封口。

三轮均按每秒 10 个 Turn 投放同一份 Pi 轨迹。每轮 960 个 Turn，每个 Turn 对应 20 次调用、20 个结果和一份最终回答，共 39,360 条可见消息；4 分区、64 槽、PG 限 2 核，计入排空。每轮单独经管理端口拉取 65 次，间隔约 1.5 秒。前两轮和第三轮的 Projector 逻辑相同，第三轮使用修复了目录发布的配套角色镜像。

| 轮次 | 实测时长 | 可见消息/秒 | 投放结束至排空 | 收尾投影 p99 | 拉取 HTTP p95 | 最终 lag |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 98.66 s | 398.9 | 2.73 s | 1.37 s | 15.9 ms | 0 |
| 2 | 99.52 s | 395.5 | 3.57 s | 0.25 s | 10.0 ms | 0 |
| 3 | 98.70 s | 398.8 | 2.77 s | 3.74 s | 31.9 ms | 0 |

第三轮最慢 1% 封口从 Kafka 确认到进入 JS 队列平均 3,587 ms，队列到批次开始平均 259 ms，批次开始到该条返回平均 60 ms。按分区看，可见消息从确认到入队的 p99 从 43 ms 到 3,591 ms。两次启动期间出现的目录 409 均发生在投放之前，未算作压测轮次。固定速率回放未测出最大容量。

另用事务在途探针重跑同一负载，得到 395.6 条/秒、收尾 p99 654 ms、最终 lag 为零。按端到端时长选出同一组最慢的 10 个 Turn，从生成封口到该记录进入 JS 队列平均 372 ms，其中 342 ms（92%）与该分区前序消息的 PG 请求在途时间重叠。进入 JS 队列后至批次开始另等了 373 ms，轮到封口后至 PG 记下结算时间平均 18 ms。在途耗时含等待，并非 PG CPU 时间。

PG 语句统计单独一轮为 401.0 条/秒、收尾 p99 671 ms、最终 lag 为零。外层 `project_ready` 执行 14,544 次，累计执行 66.52 s，平均 4.57 ms/次。其内的 `append_source_messages` 执行 42,240 次，累计 56.76 s；再往内的正文 INSERT 执行 42,240 次，累计 43.58 s，平均 1.03 ms/次。两条内层语句的 shared block reads 均为零。这些是包含内层调用的执行时间，不能相加。结合分区计时，目前证据指向同分区大量短写累加，在本轮数据上没有定位到要补索引的慢查询。

验证还包括 31 个测试文件的 55 项 PG/Kafka 传输集成、3 项目录发布回归，以及配套角色中的命名子 Agent、MCP 回包、Stop 和定时信箱验收。

控制侧接结算时须在同一主库事务内核对 PG 启动时间，并覆盖尚未结算的全部范围。若控制进度早于证明的留存下界，中间仍需单独核对。线上式双 Projector 验收通过鉴权接口核对实际 PG 封口与所属分区；八个观看者仍共用两条上游连接。

[处理和恢复入口](../../scripts/experiments/minimal-session-storage/independent-session-runtime.mjs) · [PG 故障和换主验收](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/check-projector-partition-transfer.mjs) · [角色联调](../../scripts/run-independent-session-serving-check.mjs)

### 压测启动时的目录冲突

两次隔离角色启动在投放前遇到 `tool_catalog_activation_unconfirmed`。复现时确认错误来自目录发布确认。Tool host 已选定目录，恢复循环又用保存在 JSONB 中的子 Agent 命令声明计算该目录。JSONB 读回的对象键顺序可以变化；旧实现对序列化文本取哈希，为同一份声明选了下一代，原发布因代际改变而收到 409。回归测试在原代码上稳定得到同一错误。现在比较保留命令的实际定义并沿用已选发布；真正变更命令版本依然产生新代际，旧确认依然会被拒绝。[目录实现](../../packages/control-plane/src/tool-catalog-authority.ts) · [发布与恢复交错的回归测试](../../packages/control-plane/test/tool-catalog-authority.postgres.test.ts)

### 留存边界的复现

同一个 Turn 在 Kafka 的 14 是最终回答，15 是已生效的封口，16 是完全相同的封口再次投递。旧、新 Projector 都已经处理完；PG 只有一份回答、一个有效封口，工具只执行了一次。在隔离 Kafka 中将这个分区的可读下界推进到 17，模拟时间轮转的结果，然后从空内存再启动一个 Projector。此时 PG 可推导的下一位置是 16，Kafka 最早可读位置是 17，服务拒绝放行该分区。这个现场没有丢失正文，也无需假设 PG 积压了一周。实验通过 Kafka 的删除记录接口推进下界，未等待真实的七天。

以上是早期候选的行为。v31 已验证 Projector 可以从保留下界重新就绪，但独立控制结算仍会保护无法解释的空档。需评审的协议选择是让已有草稿 changelog 的完整批次同时证明「源已处理到 16，最后一笔必要 PG 投影在 15」。恢复时须核对对应的持久 PG 事实、当前日志身份和完整草稿覆盖；若检查失败，继续从仍可读的源补或暂停受影响分区。该补充目前尚未实施。[与真实换主共用的复现](../../scripts/experiments/minimal-session-storage/projector-record-race.mjs)

### 先投影历史，再结算控制状态

早期候选先在旧 writer 仍持有租约时准备终态历史头、保存需要冻结的半截文字、插入有效封口，然后结算租约和 Turn。同一事务保持对其他连接的原子可见性。原来依赖 Turn 先写成 completed 并预填封口 offset 才能计算历史头的顺序已从独立 Session 的服务入口移除。控制侧仍在同一事务内结算。

接手 Worker 取有效封口的原生序号；恢复 Pi 内存时，使用已应用的提交恢复展示文档和活跃模型任务的位置。工具层只接收要挂回的原调用引用。当前底层适配器仍需旧交接包中的任务等状态。

隔离 PG/Kafka 下 5 个测试文件共 13 项通过。测试触发器要求每条生效封口插入时 Turn 仍开放且租约未释放；在后续控制结算中注入故障，封口一同回滚，原租约仍在，重试同一 offset 后可以接手。实际角色镜像中，上一轮曾失败、A 已完成回答但缺 finish 时，两代的截止号都为 15，只调用一次模型；故障后的 follow-up 从 8 续到 14，原 Turn 内有两份回答；网页显示 32 字节后失联再 Stop，下一轮模型请求实际读到了中断正文。按本次安排，吞吐和长尾调优在统筹集成完成后进行。

### 并行发信的接手取舍

固定 Pi Harness 在同一条助手回答提出两次 `send_message`，发「红」和「蓝」。让两次工具校验以相反顺序完成，每次在首个意图已交给派发链路、收件方尚未处理时截断。两个对照从相同的已领取 PG 库复制，使用相同的真实服务投影入口、同一封口和源 offset，模型与执行端为受控替身。本实验在消费者解码之后直接送入回调。两组的 5 条 messages（扣除各自入库的墙钟时间）、原生截止序号 8、Turn 行（扣除待退役的交接包）、输入及回执一致。

| 崩溃前可能已派发 | 另一封 | 空内存的接手 Worker 用现有交接包实际补发 |
| --- | --- | --- |
| 红 | 蓝仍待校验 | 蓝 |
| 蓝 | 红仍待校验 | 红 |

原生 Pi 将两项工具分别标为 `execute` 和 `call`。当前发信工具没有承诺安全重发。若保留这种行为，发送侧需要能从已接受的执行历史识别获准的具体调用；只查询收件方不能区分「还没发」和「派发途中」。其他可评审的语义包括跨 Worker 使用稳定的投信编号并在收件方去重，或把未得到结果的两次调用都交由 Agent 查证。收件方现有去重键使用操作 UUID，且指纹包括原执行者的信息；跨 Worker 重投需要调整该合同。此处记录的是上线前的设计选择。

复现命令为 `TSX_TSCONFIG_PATH=packages/control-plane/tsconfig.json node --import tsx scripts/experiments/minimal-session-storage/check-unsettled-send-source.mjs`。[对照与冷接手断言](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/check-unsettled-send-source.mjs)

### v18 工具获准记录和定时命令

上述 v17 的并行发信对照已经定案。v18 在发送方保存获准时已有的调用 ID、操作 ID、原生任务和 Kafka 位置。普通宿主工具、发信和定时命令使用内部 `pma.tool-intent`；子 Agent 创建保留已有的 `pma.delegation` 和继承截止点。MCP 与 Guest 复用已投影的操作和回包引用，启用 Bash 追加布局时沿用原意图行。候选按以上来源分流，一次获准只写一份。目标执行器的接单和工具结果有各自的语义。

对普通宿主工具和会话命令中不可自动重发的调用，冷接手从封口前的发送方记录恢复 Pi 的执行阶段。红蓝两种顺序各只有一条新增获准记录；故意拿掉该记录会阻止接手。其他 Pi 任务及文档仍有依赖旧交接包的部分。

会话命令执行器发布根会话的 `schedule` 定义，直接执行计划的读写、回包和原有到期投信。计划变更与原回包同事务提交，以原操作 ID 处理重复投递。已结束的 Turn 保留定时操作的回执至历史物理回收。Tool host 发布目录时合入命令执行器的版本，匹配发布须同时激活新目录；已存在的计划保留原 ID、修订和行为。升级前排空旧 writer 并切换 Session 源 topic。

同步回执验收覆盖根会话创建两种计划、暂停后并发重投、不一致参数和未获准的操作 ID。在隔离数据库使回执 INSERT 失败，已执行的暂停跟随事务回滚；重投原请求才让修订号增加一次。工具目录按当代声明的发布者验证实现，旧版本的普通计划工具和新版命令可分别定位，显式禁用作用于被撤销的代际。v17 到 v18 使用新源 topic，保留旧回答和封口。

历史清理器也检查当前 writer 的生效封口是否已由控制侧结算。PG 故障与分区移交测试中，封口在历史里但原租约仍开放，已到期的清理工作保持挂起；结算后同一工作可继续。控制侧独立按范围结算仍是后续切换项。

[设计决定](../adr/0385-sender-tool-admission-and-schedule-execution.md) · [冷接手对照](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/check-unsettled-send-source.mjs) · [定时命令与投信验收](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/check-schedule-behavior.mjs)

### v19 空闲会话的压缩回执

公开 `/compact` 接口按会话和幂等键生成命令 ID，并同步保存待处理指令。空闲时先返回 queued 和空的 Run／Turn ID；领取时才开维护 Turn。运行中的会话由定向提醒接到当前 Turn，原有续租批查负责修复漏收的提醒。正式原生命令接纳后，Projector 同一事务清除待发正文，压缩指令由原生历史保留。API 和网页始终用命令 ID 跟踪，收到未领取回执时不造临时 Turn。未领取时的 Stop 撤回命令；若恰好已领取，客户端只会转而停止该命令独立开启的维护 Turn。

在隔离的 PG、三副本 Kafka、真实服务角色及模拟模型上，两个并发请求用同一幂等键只创建一条命令，Worker 未启动时 Turn 数为零。短历史实际返回 no_op，没有生成聊天回答。故意丢弃发往活跃 Worker 的压缩提醒，原 Turn 在模型仍工作时采用了命令。另在维护任务已完成、尚未发出 finish 时杀掉 A，B 依据压缩回执接回原 Turn；后续聊天正常执行。v18 升级沿用原 topic，保留此前排队的普通邮件。Chrome 验证未领取的状态、Stop、获得 Turn ID 后的会话展示和同键重试。

在有足够历史的会话中，同一公开入口实际发起一次摘要模型请求，保存一个压缩标记，之后一轮聊天能从该历史继续。运行中的手动压缩在模型返回 503 后交接，也验证了 B 沿用原任务、选区、指令和退避。传输回归 31 个文件共 55 项通过。本阶段只做功能和故障检查。

空历史维护 Turn 实测没有聊天 Entry，原生截止序号为 5，压缩任务 ID 为 7，Pi 的下一可用 ID 为 10。v19 的下一轮从 `turns.history_head` 得到原生分配位置和保留历史信息。后续按[配套切换方案](#手动压缩和删除记录的配套切换)在任务记录上保留压缩恢复所需信息。

[公开合同](../SESSION_CLIENT.md) · [服务联验](../../scripts/experiments/minimal-session-storage/check-compact-mail.mjs) · [原选区与模型重试](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/check-compact-recovery-source.mjs)

## #52 已选定的 Projector 取数方式

采用同一 librdkafka 消费者的原生分区队列。每个 Kafka 分区仍由消费组的一个成员负责，处理和派发按分区顺序进行。JS 预算用完时停止读取对应队列。协作式移交保留未移交分区的队列，撤销旧分区的异步工作，重新领取时按已验证的起点恢复。资格确认、事务发布与分区读取共用原 group member。[集成实验](projector-native-queues-20261130.md)

1. 将锁定版本的 Node 队列绑定装入发布器实际选择的 Projector 镜像，保留匹配基础镜像使用的认证和压缩能力。Worker、其他控制器和 PG schema 不需随此次取数变化修改。
2. 在该镜像启用原生队列，串行复验热分区、A → A+B → A、过时回调、旧 SQL、网页订阅、接近 4 MiB 的回答及外部操作去重。当前明文实验镜像只用于对照。
3. 同一份 960 Turn 混合记录用于分开测量封口到达本地队列、等同分区前序、开始处理至 PG 结算。实际控制器接单与 Guest 派发另走有真实派发意图的验收。记录固定投放率下的可见消息/秒、排空和收尾 p99，再随 #52 整体切换。

## 封口由控制侧观察（11 月 30 日定案）

[ADR-0383](../adr/0383-observe-ordered-session-seals.md) 规定正式切换目标。这里的 writer 是 Kafka 消息携带的 Session 写入身份（Turn、Worker 本次租约的 UUID 和 fencing 代际）。Projector 冷启动时恢复其准入视图；领取租约、启动 Agent 和写日志仍属于 Worker 路径。v30 及以前的候选在同一事务里写封口和释放租约。v31 的实际切换及验收见上。

| 依赖顺序 | 在 #52 同一服务入口交付 | 验收 |
| --- | --- | --- |
| 1. 先证明截止线与分区前缀 | 生效封口立即截断旧 writer，即使 PG 的租约还没释放。分区所有者重建视图时也从封口历史认出这代已经关闭。能对外宣告的 H 是当前恢复任期已按序逻辑提交到的有效封口位置，含 H 本身。 | A 的第 7 代在 580 封口，阻滞控制结算并丢掉 Projector 内存，581 的旧输出不能生效。另一事务先让 590 可见时不能跳过仍未确定的 580。对照保留分区、移交和重新领回。 |
| 2. 替换互相依赖的写端和读端 | 去掉旧 `native_work_handoff` 依赖，并替换要求 Turn 已终态、`output_seal_offset` 已写好才能保存历史头的 SQL。封口与半截可见正文同事务追加，普通 Kafka 派生投影和有效封口均使用事务级异步提交。准入、Stop 仲裁、封口后迟到记录与外部派发许可各保留原时序。 | 实际 PG 事务模式覆盖普通正文、工具调用/结果、选版和封口。纯流式零 PG 写，展示覆盖编号及 `tool.completed` 不改变提交模式；重放不能重复外部调用。 |
| 3. 同一次切换交出调度权 | 在现有管理／唤醒路径发 `{topic,partition,assignment,throughSealOffset}`，同任期合并最大值。控制侧从首条提醒起约 200 ms 集中处理；启动、重连和每 1–2 秒独立向当前就绪所有者拉取上界。沿已有有效封口索引有界分页读取 `(L,H]`；同步事务条件更新旧租约、Turn、信箱，并推进控制侧结算位置 L。旧的直接结算路径随之移除。 | 只剩最后一条提醒且它丢失、重复或乱序提醒、跨任期旧回调、分页中断、控制侧提交回复丢失。B 只从正式领取事务获得新任期，故障接手继续同一个 Turn。未结算的封口不可被裁剪/GC 物理移除。 |
| 4. 故障与端到端复验 | 主库重新可写后，Projector 用 PG 已保留的事实重新取得 Kafka 恢复位置；网络只闪断 1–2 秒也废弃不确定的旧就绪状态。用已捕获的追平目标恢复受影响分区。网页先订阅再取快照，用源位置和记录内事件序号衔接，切换时保住同记录多事件、替换/覆盖和稳定消息身份。 | 分别断 PG 连接和强制中断 PG；独立 Projector 可继续存活；观察前封口丢失可补回，观察同步提交后的决定与封口均保留。同版本实测浏览器重连、旧工具派发、低负载补查、960 Turn 可见消息/s、结算 p95/p99 和最终积压。 |

**v16 已验证的历史基线。** v16 增加逻辑 Session 的边界索引。普通输出冷准入只读 `messages` 的最近有效代际边界，热路径用内存，已关闭的代际有界缓存且可以从历史恢复。封口核对原代际，不加一。正常封口和故障封口竞争时保留最先发生的有效状态变化。这份基线早于 ADR-0384。首次真实输出开代已定案；额外授权行已排除。

在隔离 PG 和三副本 Kafka 上，`check-projector-partition-transfer.mjs observed-seal-window` 先构造“有效封口已写入、旧租约仍有效”的窗口，再让新的 Projector 恢复消费。封口后旧代际写入零条，迟到的另一种封口有一条诊断记录，同一封口的重放无重复历史。只授予 `messages` 读取权限的冷准入也能拒绝旧代际；撤销该读权限后，后续旧消息由内存挡住。这项验证没有切换租约结算或首次开代协议。

控制游标 L 只随**实际封口结算**写入，普通正文不更新它。`MAX(messages.source_offset)`、Kafka 末尾和派发组已提交位置都不能直接用作 H。拉取端必须能在新任期、无新流量时重新给出已证明的上界；时钟超时不能赋予调度权。现有 256 条/分区的上限和同一原生消费者继续使用。[队列与负载对照](projector-native-queues-20261130.md)

## 生产差异和 v16 及以前的实测基线

11 月 29 日完成整组浏览器和压测的基线是 v14，后续 v15 的资源层验收见下节。候选的公共 API 复用正式装配，Worker 和 Projector 使用同一份 4 MiB Session 日志约定，故障封口冻结普通文字。旧的每批分区游标已物理移除。真实上游与 Chrome 在隔离数据库上完成两轮对话、两次刷新和两个 Worker 的接替。下文 v9 至 v13 的测量是演进证据。生产仍运行原来的服务。切换前必须验证无旧原生交接包的冷加载、异机草稿日志、生产 Guest 派发和实际 Helm 路由。

**11 月 30 日发布状态。** SQL 已消除正文逐次重新规划。共享队列在热分区恢复取数时曾额外等待约一秒。四分区原生队列联调已通过，#52 选定此方案；实际发布镜像与剩余收尾长尾仍需验收。Worker 故障前已完成回答、上一轮失败、恢复前 Stop 与 follow-up 已走实际候选角色。实际网关在 Metering 离线时正常写入用量。手动压缩可从 API 读取，空闲命令的回执在 v19 已接通。后续还需无旧交接包的完整冷恢复、真实 Guest 工具和图片准备、匹配制品与生产入口联验。[本轮证据与复现](session-projection-handoff-20261130.md)。

## 本次补入的绑定、保留与用量验收

[ADR-0381](../adr/0381-tool-driven-elastic-retention.md) 与 [#49](https://github.com/cookerpapa/pi-managed-agents/issues/49) 在同一个 #52 候选上联调。按以下依赖顺序实施，再串行验收。

1. Session 保留逻辑环境选择，Turn 冻结工作区、目录和设备授权。弹性 VM 有了实际绑定才把物理分配号写到原 Turn；纯聊天保持为空。独立设备按 target、boot 和能力选路。Projector 投影意图、确认派发后继续消费，准备 VM 和执行取消归执行侧。已获准的旧调用不能改投新机器。各工具执行器无需为 Worker fencing 订阅会话封口。
2. 以物理分配的工具活动更新资源期限。默认 30 分钟窗允许空闲约 20～30 分钟后回收。Tool host 复用资源管理模块已确认的余量，冷缓存核对、并发申请合并、关闭后拒绝及 BYO 例外均保留。
3. 资源管理写可用服务区间；Metering 按规格和有效完整分钟归集，一份物理分配只算一次。分钟续期不预扣，确认可用的闲置保留时间计入服务区间，状态不明与平台清理尾差不计。BYO 计算免计价，存储容量和模型用量分别统计。用真实生命周期验证计时，不从 Tool Call 数或 Turn 长度推算。
4. 模型网关按 #49 的目标把回执直接写 PG。复用待确认来源日志及幂等身份；Metering 离线时仍可采集，恢复只重放回执。按 ADR-0382 退役会话 /usage；供应商实际用量和请求来源保留在网关回执库。若未来启用客户扣费，单独核对请求 UUID 对应的已接受执行；无法归属的不扣。用 A 的请求在 B 接手后才回、同一回执两次送达、缺最终 usage 和用户 Stop 四种情况验证。记录实际数据流和账单状态，不把模拟账单当作实扣。
5. 网关直接提交 PG，计量服务可停机，模型用量不进入聊天命令。个人账单查询优化和管理员增量汇总另记待办。匹配切换时核验专用数据库凭据和新镜像；Workspace 容量回执沿用单独的 HTTP 入口。见 [ADR-0382](../adr/0382-source-model-receipts-and-elastic-idle-window.md)。

**v15 已核对的路径。** 已对接资源管理器登记、Turn 的物理分配号、沙箱执行器的保留缓存和有鉴权的批量续期 HTTP 接口。真实 PG/HTTP、受控 Guest 的测试覆盖首次分配前为 NULL、注册后不可覆盖、不依赖初次绑定的 Kafka 通知、并行申请合并、热缓存、关闭后拒绝、清理路由后仍可查 Turn。截止时间的更新不推进 compute_service_periods。模型归集验收通过候选 Session API：同一 Turn 的两个 writer 各有 9 token；后到的旧回执重交后总计 18，另一个缺回执的请求显示未确认。此项测试从模拟网关回执开始；正式 CLIProxyAPI 直写、真实 Guest 全链路和匹配上线分别验收。

## 下一项工作与验收顺序

11 月 28–29 日会话复核后的依赖顺序。入信与领取、个人目录和目录选版已进入候选。先打通每任 writer 的真实输出、接手与封口，逐一替换读取旧 Turn 字段的恢复入口，再删除旧交接快照、展示进度与逐批分区游标。无独立游标的投影通过换主、PG 丢失异步提交和删除回收验证后，接入分块草稿、封口保存半截与订阅先行的网页重接。最后才做发布镜像混合压测和生产切换。

历史对照（v9，已由 v17 取代）：schema v9 曾连接 Worker 的显式开始标记、Projector 的代际校验、历史 INSERT、冷启动定位和历史回收。真实 v8 镜像迁入 v9 并重跑安装器后，物理 turns 及其读取视图均无 output_first_* 三列。旧版本缺少真实开始标记的已结束历史保留原状。候选消费者现已停止写 Turn 的 projection_state、projection_first、projection_partition 和 projection_pin。用真实 PG 约束拒绝填入这些字段，三副本 Kafka 下通过独立父子、故障接手、分区重放、模型与环境续接、信箱和内存／SSD 热续聊共九项回归。此过渡布局从仍在执行的 writer 开始标记重建内存；独立分区游标、Turn 展示进度和 Worker 的故障交接包仍有实际调用者。

**交付目标与发布入口（11 月 29 日复核）。** #52 以生产公共地址的配套切换和真实验收完成为准。所有后续提交沿用 `integrate/independent-session-runtime` 的同一条 Git 历史。先把已有的邮箱、封口、目录选版和定向领取工作固化在这条分支，再以同一源码修复和验收。将通过验收的整段历史合入 main；合入后如源码树改变，从最终树重新构建和复验受影响角色。

当前隔离镜像的 [构建入口](../../scripts/build-independent-session-images.mjs) 会启动独立 Session 角色。生产 [Session API Chart](../../deploy/helm/pi-cloud-platform/templates/session-api.yaml)、[Session Runtime Chart](../../deploy/helm/pi-cloud-platform/templates/session-runtime.yaml) 和 [发布装配](../../scripts/lib/release-plan.mjs) 仍引用已有生产入口。优先将迁移、API、Worker、Projector、命令执行器、Tool host 的启动文件和所需 SQL 资产对照到生产装配，在隔离安装中用拟发布制品验证它们。特别核对真实认证和配额、附件与资源接口、Guest 准备和回包、手动压缩，以及已有数据的排空与迁移。先接发布路径，实际流量切换置于最后。以下实施和压测均以这些入口为准。

**已核实的切换范围。** 生产盘点为 4 个可见旧会话、55 个终态 Run、154 个附件对象。所有者已同意退役这批旧会话，附件按可达引用清理。准备阶段将实际 Session 和 Turn 标识登记在部署私有目录。配套安装事务校验清单、旧 writer 封口和进程排空，复用现有会话删除服务，在同一事务安装新布局。清单漂移或安装失败则回滚。对象存储删除由带引用保护的回收器负责。账号、模型与凭据、项目、Workspace 和物理卷独立保留。

正式 Dockerfile 所产镜像已在隔离安装跑通创建与发信的 V1/V2 验收。后续目录验收也已使用正式 Dockerfile：同一用户在两台 Worker 的模型请求均看到网页安装的 Skill，移除无关 MCP 工具后两条在途调用均成功，卸载最后一项仍有修订。独立 PG 演练验证存量会话清单不匹配与未结束 Turn 被拒、注入安装异常后老历史完整、重试成功、账号与 Workspace 保留、解除引用后通过对象存储删除回调才清除原件记录。上述为候选验收，完整冷恢复、Guest、最终吞吐与生产切换仍待验证。

1. **先确定恢复依赖的事实和工具调用合同。** 用同一次模型请求贯穿 Worker、Kafka、Projector 和执行器。明确请求选用的目录版本、每条意图的目标执行器与版本，以及已有的操作身份和继承位置。普通 Tool host、`subagent`、`send_message` 都进入这一步。平台工具选择、Skill 包版本和 MCP 意图中的连接代际分别建模。个人目录的刷新与在途调用的接单条件见第 5 节。
2. **在同一候选迁移中替换旧写端和读端。** 将选版事实、意图和 writer 封口接到正式写入入口，将 Worker 冷加载、Projector 派发和网页读取接到各自的新数据源。同一次配套变更接好两个命名工具的可信目录发布、Worker 订阅和执行器版本路由，随后删除下表中的旧写入、旧恢复和本机固定声明。普通正文和流式片段的写入预算在这里检查。将首次真实输出与有效封口的来源接到同一历史。在此候选移除 accepted_fact_projection_offsets.next_offset 的安装、逐批写入和恢复读取，用第 2 节的换主、异步提交与 GC 用例验证。通过后才开始第 3 节的流式恢复实现。
3. **验证目录激活顺序与真实恢复。** 在已移除独立分区游标的候选上先部署能解释 V1、V2 的处理器或对应版本端点，再通过现有发布入口激活 V2。用原 Worker 和空缓存的替代 Worker 各走一遍 V1 → V2，包括模型尚未返回、意图已在途、操作已登记三个时刻。在第 5 节验证网页与工具触发的目录更新、跨 Worker 刷新和 MCP 按工具接单。完成收信、工具回包、封口、网页重连、父子独立接手及连续丢失 Projector 和 Worker 的验收后，才用这组镜像评估性能。
4. **最后做整体验收、压测和发布。** 复用同一候选验证空内存重放、半截文字封口及订阅重接，记录可见消息/s、分区积压和收尾 p95/p99。已有带游标的测量只作历史对照。

| 清退对象 | 同一次迁移必须改掉的依赖 |
| --- | --- |
| 普通消息附带的 Turn 更新 | 从实际 Projector 消费入口跟进 `project_ready` 与正文 SQL，清退写 `projection_state/first/pin` 和 Turn 展示进度的分支。正式消息保存来源和展示覆盖位置，历史页与 SSE 从对应的可见历史和流式控制器衔接。协议要求的输入采用回执仍按 input_id 落信箱。[投影 SQL](../../scripts/experiments/minimal-session-storage/ready-projection-sql.mjs) · [正文 SQL](../../scripts/experiments/minimal-session-storage/projection-statements.mjs) |
| 故障时打包的 `native_work_handoff` | 改掉 Projector 封口时生成和回写整包、以包证明封口、以非空字段识别接手、Worker 冷读整包恢复 Pi、从包恢复展示序号和委派身份的路径。解除仅为重造此包而强制回看活跃 writer 首条 Kafka 输出的依赖。原生提交与业务仍需的委派、等待事实分别追到其权威来源。封口记录表达旧代际的截止位置及原因；目标存储没有改名的整包、双写或兼容回读。[领取与封口](../../scripts/experiments/minimal-session-storage/independent-session-leases.mjs) · [Projector](../../scripts/experiments/minimal-session-storage/independent-session-runtime.mjs) · [冷加载](../../scripts/experiments/minimal-session-storage/open-segment-native.mjs) · [委派执行](../../scripts/experiments/minimal-session-storage/segment-delegation-service.mjs) |
| Worker 内置的 `subagent`、`send_message` | 现在目录变化只重建动态工具，两项内置声明仍来自 Worker 镜像，旧命令分类还要求委派引用没有 implementation。改目录发布、Worker 注册与参数准备、Kafka 引用校验、Projector 单路派发和执行器接单。切换后同名只注册一次，目录缺项或禁用时不会被内置定义重新加入。重新分配分区也不应让同一个调用同时命中 Tool host 和会话命令执行器。[当前注册](../../packages/supervisor-host/src/tools/worker-tool-runtime.ts) · [当前命令分类](../../scripts/experiments/minimal-session-storage/workspace-operations.mjs) |

验收用新装和排空后迁移两条路径。查实际表结构、视图和已安装 SQL 函数，确认生产候选不再依赖旧列；用 SQL 观测区分普通完整回答、工具调用／结果、纯流式片段和真正的领取／封口事务。普通正文引起的 Turn 更新为零，第一片和后续纯流式片段引起的 PG 写入均为零。下表是这次交付的服务入口清单，序号仅用于定位职责。

| 工作项 | 直接改动的入口 | 在完整候选中检查什么 |
| --- | --- | --- |
| 0 · 基线和发布装配 | [服务进程](../../scripts/serving/independent-session)、[构建](../../scripts/build-independent-session-images.mjs)、[联调入口](../../scripts/run-independent-session-serving-check.mjs)、[发布器](../../scripts/run-matched-release.mjs) | 比对候选与生产 manifest、启动命令、数据库与 topic 配置。用同一个真实 HTTP 输入追踪到浏览器、PG、Kafka。冻结该 trace 的语义和计数。 |
| 1 · 收信与领取 | [信箱](../../scripts/experiments/minimal-session-storage/segment-inputs.mjs)、[定向唤醒](../../scripts/experiments/minimal-session-storage/segment-wake.mjs)、[领取与封口](../../scripts/experiments/minimal-session-storage/independent-session-leases.mjs)、[定时入口](../../scripts/serving/independent-session/schedules.mjs)、[委派执行器](../../scripts/serving/independent-session/subagents.mjs) | 在线发信、定时投信、两个 Worker 抢同一会话、晚到输入、Worker 接手，检查实际 Turn 数和输入归属。 |
| 2 · 日志、选版与投影 | [迁移](../../scripts/serving/independent-session/migrate.mjs)、[实际分区消费者](../../scripts/experiments/minimal-session-storage/independent-session-runtime.mjs)、[投影批处理](../../scripts/experiments/minimal-session-storage/ready-projection.mjs)、[批量 SQL](../../scripts/experiments/minimal-session-storage/ready-projection-sql.mjs) | 一条消息走过真实 Worker、Kafka、Projector。用 SQL 统计核对选版、首个片段、后续片段、完整回答和封口各写了什么。 |
| 3 · 展示与恢复 | [Worker](../../scripts/serving/independent-session/worker.mjs)、[冷启动](../../scripts/experiments/minimal-session-storage/open-segment-native.mjs)、[Projector 服务](../../scripts/serving/independent-session/projector.mjs)、[流式缓存](../../packages/runtime-core/src/session-live-view.ts)、[SSE](../../packages/runtime-core/src/session-event-stream.ts)、[公共 API](../../scripts/serving/independent-session/api.mjs) | 浏览器当场刷新、清空缓存、杀 Worker、杀 Projector、重新分配分区、PG 崩溃。检查实际显示、后继模型输入、终态和外部调用次数。 |
| 4 · 目录、工具、现网功能 | [平台目录协议](../../packages/protocol/src/tool-catalog-publication.ts)、[Worker 工具注册](../../packages/supervisor-host/src/tools/worker-tool-runtime.ts)、[会话命令执行器](../../scripts/serving/independent-session/subagents.mjs)、[Skill 市场](../../packages/control-plane/src/skill-market-service.ts)、[MCP](../../packages/control-plane/src/mcp)、[独立工具执行入口](../../packages/control-plane/src/independent-session-tool-host-main.mjs)、同一套 Worker、API、资源管理与 Guest | 在同一候选中验证平台目录热更新、创建与发信的版本路由、Skill 安装与卸载、MCP 服务、Guest、文件及手动压缩。 |
| 5 · 切换 | [配套发布流程](../MATCHED_RELEASE.md) | 在同一源码和镜像上完成集成、压力、故障、切换和线上冒烟。 |

目标合同由 [ADR-0379](../adr/0379-independent-session-cutover.md) 和 [ADR-0380](../adr/0380-session-history-retirement.md) 记录，早期实验按其实际版本解释。#52 原题使用“父子共用物理 Session、接回原工具等待”的旧前提，执行时同步其验收描述，保留失去 Worker 后无重复工具副作用的验收目的，并区分不同工具的恢复合同。

## 1. 从投信到 Worker 第一次请求

以[控制面建轮与配置冻结](#v44-控制面建轮与配置冻结)为准。人、定时计划和具名子 Agent 走同一入信与空闲判定。定时发生保留计划身份和去重策略。T17 已经存在时，后续 steer 或 follow-up 留给 T17 的 Pi 边界；有效终局之后仍有合格来信，控制面才建立 T18。纯聊天保持按需分配沙箱，实例更换随工具结果通知。

## 2. 执行时序与 PG 热路径

| 数据 | 写入与读取合同 |
| --- | --- |
| `messages` | 稳定正文、已采用输入、正式 Tool Call/Tool Result、已确认执行意图、必要配置历史和执行边界按其既有语义追加。本 Turn 首次选用或实际切换平台工具目录时追加内部选版行，保留真实来源位置。用户聊天、模型上下文和 Fork 导航过滤这类行。来源列区分 topic、partition、offset、同一事实里的项目序号。Pi 原生 commit_seq、ordinal、entry_id 保持原义。展示游标单列或显式映射，一批含多个展示事件时也能区分。 |
| 首条输出、接手与封口 | 新 Turn 或新代际直接发布真实提交。已有正文行记录逻辑 Session、代际、writer 和真实源位置。有效封口关闭原代际，零输出领取只留控制状态。故障接手可继续同一 Turn。 |
| `turns`、`session_leases` | 保存本轮冻结设置、领取、撤销、封口和代际等执行事实。普通正文按分区及 writer 代际的有序内存视图接纳，合批 INSERT；普通正文不 UPDATE Turn。移除随正文覆盖 projection_state、projection_first、projection_pin 或展示进度的写入，并替换依赖这些字段的恢复与读取路径。正式采用随正文保留证据，信箱已读和对外回执由控制侧范围观察后同步结算。投影重复可重放，迟到 writer 的正文和效果均不得通过。 |
| 分区恢复位置 | 候选直接读取保留事实的来源位置。只有能证明同一分区截至该记录的必要 PG 变更均已提交，才能从其后一条继续正常投影。冷恢复的读者还要重建未封口 writer 的文字，见第 3 节。纯流式片段引起的 PG 写入为零。 |

真实消费者保留同分区现成记录合批。遇到 writer 变化、seal、失去分区所有权或外部效果，按边界拆批。分区所有权失效时废弃旧草稿和待发布效果；在目标写入路径上用 rebalance、延迟事务、旧代际迟到和撤销竞态验证内存 fencing 的准入语义。租约过期按现有控制侧封口协议处理。Projector 对来自 Kafka 的可重建历史事务使用异步提交，封口同样适用。收信、计划、领取、续租、资源授权和控制侧观察封口后的结算仍同步提交。

### Projector 按会话代际投影（待实施）

**目标。** Projector 对普通提交、正常结束、用户停止收尾和故障封口使用同一份会话 fencing 视图。按租户和逻辑 Session 查内存中的代际与开闭状态；冷启动或已封口缓存淘汰后，从带来源的历史和保留的 Kafka 记录重建。Turn ID 可以标明正文归属，writer ID 可以随记录传递供追踪。准入只依赖会话代际与有序边界，移除对 Worker 身份、当前 Turn 状态和租约 UUID 的授权比较，以及投影对控制行的读取和加锁。有效中断封口仍与未完成的可见文字同事务追加。控制侧负责租约有效性、故障意图、释放、接手及信箱结算。

**现状（`131c52b2`）。** 普通消息命中内存时，`matches` 同时比较代际、Turn 和 writer ID（值为领取时的租约 UUID）；冷路径仍可能联查 `turns`、`sessions` 找 Flow。`projectBoundary` 在正常、停止和故障收尾时仍锁 Session、Turn 和租约。隔离 PG 占住租约行时，正常收尾、正常收尾在途时收到 Stop、故障封口均等待该锁。异步历史提交和控制侧独立结算已完成，移除上述读取与锁仍是单独的上线项。[消息准入](../../scripts/experiments/minimal-session-storage/independent-session-runtime.mjs) · [封口 SQL](../../scripts/experiments/minimal-session-storage/independent-session-leases.mjs)

**顺序与验收。**

1. 依照 [12 月 2 日方案](#12-月-2-日统筹实施顺序) 收敛为“停止本轮”。已生效正常结束后的 Stop 得到“本轮已结束”，T18 可继续；同一 Turn 待故障接手时仍能停止。退休当前依据 PG Stop 标志改判在途正常完成的路径，验证原操作撤销和去重。
2. 一起检查普通消息、首次输出或首次即封口、Flow 定位、冷恢复和封口投影所需字段，把控制查询与结算留在控制侧。尚缺的历史或协议字段先评审，再改存储。
3. 在实际候选服务入口隔离控制侧连接，验证热缓存、冷启动和缓存淘汰；让 PG 拒绝投影路径读取 Worker、Turn、租约控制表，分别投影普通消息和三种封口。另在独立事务中占住控制行，确认封口历史仍能提交，控制侧稍后结算。换主重放及同代竞争封口必须只生效一次，迟到输出不得写入或触发工具。

### 删除与裁剪方案（已确认）

行政删除记录的恢复用途已由 [ADR-0387](../adr/0387-compaction-history-and-audit-only-history-edits.md) 修订。下文及 11 月 29 日的演练记录描述带 GC 来源凭据的候选版本。

删除和裁剪以逻辑 Session 为单位。七天宽限、独立于正文的操作记录及正式命令执行器的每日维护入口已接入候选版本，并验证了源会话和最后一个 Fork 分别删除时的行为。复用当前的 [裁剪事务](../../scripts/experiments/minimal-session-storage/fork-maintenance.sql) 和 [公开 API 适配](../../packages/control-plane/src/segment-history-transactions.ts)。在同步事务内，以稳定操作 ID 去重，取得与领取兼容的锁并复核无活动 writer，固定保留到的原始 Flow/Entry 及提交上界，切换可见历史，记录原历史版本、保留位置、新版本、时间和受影响的 Session。整会话删除保留独立于已删除 Session 行的操作记录。相同操作重试返回原结果。操作记录不写入共享正文、不伪造 Kafka 来源位置，也不创建可领取的 Turn。

当前 `fork_gc` 每个租户、物理 Flow 最多一行。裁剪事务已经把失去直接引用的 Flow、受影响的祖先段和配置来源用 UPSERT 登记到该表。为工作项增加最早可回收时间。一次新的删除或裁剪再次影响同一 Flow 时，将扫描位置重置到开头，最早回收时间至少覆盖本次操作后的七天。重试同一操作不延后期限。第一版允许整个 Flow 因重复裁剪而延迟回收，观测最老到期工作及积压字节。每日维护任务按到期索引取工，复用现有每事务最多检查 512 个正文键的收集函数。删除无引用的数据与推进扫描位置同事务，崩溃后接着扫描；扫描结束移除工作项，操作记录与工作项分别管理。共享前缀、配置及附件按实际引用保留。若墓碑还用于拒绝旧 Kafka 记录，只有旧位置确实退出可重放范围，或另有可靠的拒绝依据时才回收墓碑。接入正式维护入口，验证不调用测试的 collect 帮手也能回收。这里不使用用户定时投信或 Pi Worker。

### 先移除独立分区游标并验证恢复

删除和延迟回收的结果保持有效：分区推导位置从 26 经 18 退回 9；Kafka 实际保留的 23～25 共三条、4037 字节。换主实验观察到的 18 → 8 是 `turns.projection_state.seq`。这是平台 Projector 在旧写入路径上覆盖的检查点；其中的 seq 源自 Pi 的 Storage 提交编号。当时的 Worker 故障恢复还依赖单独的 `native_work_handoff`。三组实验都保留了旧检查点 UPDATE，恢复试验也使用了旧交接路径。实验已经证明在途 SQL 会在换主后完成，也证明两种保护能挡住这次旧覆盖；目标中的普通正文只追加，因此这个样本不能决定目标版本必须采用哪种分区保护。[实测组合与读数](retained-source-cursor-20261128.md)。

在候选迁移与服务入口同时移除逐批游标。记录普通正文引起的 Turn 更新数和纯流式片段引起的 PG 写入数，二者应为零。延迟旧所有者的在途事务直至换主后提交，核对正文、采用回执、封口、共享历史及工具效果。若发现高位事实掩盖低位缺口，记录具体失败时序并停下评审。

删除方案的实施不依赖游标实验的结论。对照实验加入两个会话共用分区的场景。日常会话 A 的最后一条稳定记录在 100，随后一次批处理会话 B 在 101～10000 产生大量记录，并在 10000 封口。删除 B 后，B 立即从用户的会话列表消失。计算恢复位置时仍要考虑宽限期内物理保留的来源行。七天后，若 B 的这些行均已回收、没有 Fork 引用，也没有其他更高的来源行，PG 保留行的最大 offset 会从 10000 退回 100。Kafka 的 offset 不倒退。恢复实验分别覆盖 Kafka 已轮转掉 B 的全部记录、仍保留部分记录，以及另一个幸存会话在 10000 后已有稳定记录三种情况，测实际重读条数和字节数。

在 #52 的实际消费者上，按 topic 实例与 partition 跨租户、Flow 读取保留事实的来源，包含宽限期内已隐藏的历史。跨批验证提交顺序，同一 Kafka 记录的所有必需 PG 变更要么一起提交，要么从该 offset 重新读取并按项去重。派发外部工具仍受独立的 Kafka 派发许可保护。记录来源索引的空间、写放大和冷启动读取成本。

| 故障或负载 | 验收证据 |
| --- | --- |
| 历史沉寂、突然来信，或很热的分区刚好删光高位行 | 保留下来的最大 offset 分别为 100、80 或空。测从较早位置或 Kafka 实际保留起点恢复的记录数、字节和耗时。新会话尚未投影的首条采用、封口和工具状态不能被跳过。在已知没有保留期缺口的空分区也无需跳到 Kafka 末尾。 |
| 同批多条、异步提交已返回但 WAL 未持久化，PG 与 Projector 同时退出 | 在同一分区有 A、B 交错的前提下，注入故障后与基准逐项比对正式正文、采用回执、writer 边界与 Turn 状态。故意延迟前一个事务并尝试让后一个事务先提交；如出现高位行掩盖低位缺口，本次恢复验收失败。 |
| 旧 Projector 的事务与新所有者交接、控制记录没有正文行 | 现有 SQL 同时把分区进度行用作事务锁、预期前缀校验和重复批次判定。无游标候选必须证明这些职责由现有分区所有权与事务边界承接，或单独列出所需的低频保护。旧 writer 无写入权，正常/故障封口按有序位置只生效一次。已取得派发许可的 Bash、MCP、Skill 修改和子 Agent 创建都不得因回看重复执行。 |
| 人工 Fork、连续裁剪、删除最后引用，回收中断及七天边界 | 源会话裁回 B 后，分叉仍能读到 C、D；最后引用解除且宽限期到后才回收。观察删除与 GC 之间、GC 中途和 GC 完成后三次重启。过期旧记录不会复活历史。Kafka 实际日志起点超过推导位置时，分别验证“已覆盖后被回收”与“可能有未投影记录已过期”。无法区分时显式报告缺口，不宣称已追平。 |
| 稳定正文已落库，其他 Session 尚有半截回复或原生工具等待 | 分区正常投影完成后仍能补网页半截，并通过“先丢 Projector，再丢 Worker”接回同一 Turn。网页展示可按需补读 Kafka。接手 Worker 从已封口的 PG 历史恢复执行。 |

用固定 20 工具负载与历史基线比较可见消息/s、分区 lag、收尾 p95/p99、锁等待和 CPU/WAL。单列空闲七天、流式多而稳定记录少、集中删除时的重读量与耗时。安装及恢复验收须能在没有独立游标表的候选上运行。需要新的常态持久状态时，带具体反例回到设计评审。

## 3. Projector 内的流式草稿与网页

1. 从现有 SessionLiveView 和 session-event-stream 改出明确的展示接口。第一版由当前分区所有者进程托管，Session API 路由到此所有者。Projector 派发文字追加或替换，以及 PG 提交成功后的完整可见消息。完整 M2 自带最终展示内容，能直接插入或替换半截 M2；图片与附件走原有授权引用。最后一条回答也必须送达已打开的网页。
2. 每个事件带稳定消息标识和 Kafka 来源位置，包括同条记录内的展示序号。订阅与缓存隔离键含租户、逻辑 Session 和可见历史版本。Fork、裁剪换 Flow 后不得拼入来源会话或旧分支的活动尾巴，游标只能在所属流内比较。去重按有序已覆盖范围处理。现在某些描述需要查旧 Projector 内存中的 pi.live 文档才能还原一段字，先改 Worker 的展示编码，使该片段或替换内容能从当条事实解出，尽量引用同条已有字节；测量 Kafka 体积和解码成本。保持 Pi 原生 Storage 提交完整。旧接口若要求 SSE 整数序号连续，明确处理旧代际和重放，不能从消息 ID 或稀疏 Kafka offset 猜连续性。
3. 第一版由 Projector 在内存保留已通过 fencing 的展示数据，来源是现有七天 Session Kafka 日志。每会话 4 MiB 为缓存预算。超出窗口时标明缺口，封口或订阅需要完整文字时从可证明的起点补齐。v17 冷接分区时从仍保留的源日志下界重建草稿。第一条真实输出可以只有草稿，也可能早于其他会话已经写入 PG 的正文。单条记录内仅有部分展示已覆盖时，重读该 offset 并按事件序号衔接。共享 changelog 的缩短回放方案见下文。恢复出的草稿保留到正式回答或有效封口。
4. 网页打开或刷新时，先原子建立订阅并取得不可被后续轮转修改的当前快照，暂存订阅后到达的事件；再从主库按 Session 可见 Flow 范围读有界的完整正文页；最后以覆盖位置合并快照、去重并消费在途事件。订阅是非破坏性读取。PG 与订阅之间发生 M2 收尾，多开两个标签、断线重连、缓存正在换段，均不得重字、漏字或要求 M3 才展示 M2。沿用有界 SSE 队列和重连协议。状态/Stop 接口仍可读 Turn；正文读取和分页摆脱 Turn 展示序号。

例如同一分区中，99 是会话 2 的完整回答，100 是会话 1 的封口，101、102 是会话 2 的半句话，103 是会话 4 的片段，104 是会话 3 的完整回答。会话 4 已有可用的开始位置。即使缓存里保留了 103，仍可能缺 101、102。恢复每条活跃回复时分别确认它的前缀。全冷时，会话 2 要求从 100 开始读；其他会话若有更早需求，还要继续向前。重读已处理的来源用于恢复草稿，不会重新发出外部工具命令。

异机恢复优先验证在 Kafka 集群异步提交草稿 changelog 的方案，与只读原始 Session 日志的冷恢复对照。保留现有分区所有权，具体是否采用 Apache Kafka Streams 运行库待集成评估。普通文字片段追加到内存中的分块队列，多个片段可合并为一次块写，显式替换事件保留替换语义。用逻辑会话、writer、回答身份和块的源位置区分草稿，完整正文确认后按覆盖的回答和位置推进队首。块独立成键时需要回收各退役块；比较每 MiB 正文写入的 changelog 字节、删除记录数，以及满 4 MiB 后未完成回答的完整性。

扩容验收使用无本机状态的 B。在 A 保持在线时触发部分分区交接，并单测撤销过程中 A 退出。B 只从 broker 恢复新分配的分区，再从原始 Session 日志补齐差额。已投影的封口仅清理重建的草稿，按原封口身份去重。记录分区从交接到网页续流的耗时、重读字节和外部重复派发次数。

下面的公式及两个故障样例属于拟议的快进试验。当前 #52 从保留源重放恢复原生执行进度，验证范围见[共享草稿验收](#kafka-共享草稿的安装与接手)。

令 P 表示同一源分区已连续处理完必要 PG 写入的可证明位置，S 表示从 changelog 能恢复该分区全部草稿的源位置，两者都包含该位置的整条记录。若两边的状态完整且覆盖关系成立，便可从 `min(P, S) + 1` 重放，无需为选起点逐个查询未封口会话。P 可从有序提交的保留事实推导，S 必须与草稿状态一致恢复。逐键最大值和 changelog 自己的 offset 不能提供此证明。重读时分别补两边缺失的工作，并保留已有派发许可。若 S 缺失、草稿开头被逐出或所需 Kafka 后缀已过期，使用可证明的更早来源或报告缺口。

故障注入覆盖两种相对进度。P=104、S=102 时从 103 补草稿，P=100000、S=96000 时从 96001 补草稿。反向用例中 98、99 是半句话，100 是另一会话的完整正文，101 是 Stop。若 changelog 已清掉草稿，而含中断正文的 PG 封口事务尚未持久，从 101 重读无法重建 98、99。要轮转草稿，须能从仍保留的源日志或 changelog 重建该中断正文，直至控制侧对这条封口的同步结算已持久化。验收须验证每个有效封口只产生一条中断回答。

有效 Stop 或故障封口到达时，将该 writer 尚未被正式回答覆盖的可见文字与封口同事务追加，分别标明中断正文和边界。正常完成已写入正式回答时只记录封口。同一代竞争以 Kafka 顺序裁决，迟到封口保留其原始位置和未生效原因供追踪，不能再次改变 Turn 或重复冻结。换主本身只重建内存。

### 两台 Projector 交接的实测边界

在 d0b27ad5 的实际消费入口启动 A，给四个源分区各投一条真实 writer 开始标记和一笔 Pi 原生提交，然后在同一消费组启动空机器条件的 B。A 保留 0、1，B 取得 2、3。A 的撤销回调清掉四份内存视图，对 0、1 再次调用恢复，原生提交在 A 上各读两次。B 对 2、3 各读一次，PG 最终仍只有四条开始记录。此实验测重读范围，尚未测网页停顿或草稿写放大。[复现实验](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/check-projector-partition-transfer.mjs)。

该次对照的消费者使用 range 分配和进程级 epoch，撤销同时退休所有派发许可。若扩容要求 A 保留的分区继续服务，需要按分区撤销和恢复，覆盖预取回调、在途 PG 事务、工具派发和 SSE 订阅，再验证双所有者竞态。Kafka 的协作式分配提供增量交接，应用需要相应实现增量 assign/unassign。[Kafka KIP-429](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/103090108/KIP-429+Kafka+Consumer+Incremental+Rebalance+Protocol)。

另用 d0b27ad5 的独立服务镜像，在网页已收到片段后先杀 Projector、再杀 Worker，随后重启 Projector 并让替代 Worker 接手，真实 HTTP/SSE 观察到同一 Turn 的两任 writer、一次最终回答、依次为 worker_lost 和 completed 的两条封口。该验收仍依赖 Worker 交接包。后续的全量草稿恢复和半截文字入模需另测。

### 两任 Projector 重放同一条回答

基于 503e332a 的 #52 消费入口，使用真实 PG、四分区三副本 Kafka，以及同一 Node 进程内独立连接 PG 和 Kafka 的两个 Projector 实例。分区 3 在 A 发出最终回答的 SQL 后转给 B。Pi 使用本地模拟模型，稳定回答及其展示事件走原生提交路径。实测目标回答的源 offset 为 15。两种布局都没有单独的 Projector 分区任期表。对照使用现有逐批游标；来源推导组移除了投影函数中的游标锁、比较和更新，以保留事实的最大来源位置加一恢复，旧接口通过试验视图接入。每个格子在一套独立的临时 PG 和 Kafka 上复现对应时序。

| 人为控制的顺序 | 现有游标 | 从保留事实推导 |
| --- | --- | --- |
| A 提交成功，B 随后读取恢复位置 | B 读到 16，重放 15 以重建内存，对该回答发出 0 笔正文投影 SQL | 相同 |
| B 读到 10，两笔 SQL 都已进入 PG，A 先提交 | A 插入，B 的投影函数返回 covered | A 插入，B 命中正文唯一键，更新原行一次，内容相同 |
| B 读到 10，两笔 SQL 都已进入 PG，B 先提交 | B 插入，A 返回 covered | B 插入，A 命中唯一键并更新原行一次 |
| B 插入并完成封口，再放行 A 已提交给 PG 的 SQL | A 返回 covered | A 更新 Turn 展示进度时收到 40001（Root display owner changed），整笔旧事务回滚 |

八次均得到一条与原生 Entry 相同的目标回答。B 重读了先前的工具意图，回环 HTTP 服务每轮只收到一个 POST。测试向 Kafka 连发两份相同的正常结束事实，最终各有一条生效封口，Turn 均为 completed。PG 触发器分别计数 INSERT 尝试与已提交的行变更。唯一键冲突走 `DO UPDATE SET ordinal = excluded.ordinal` 时，确实提交一次 UPDATE。工具回包在测试端计数；此场景没有覆盖 PG 丢失未刷盘 WAL、裁剪回收或所有执行器。

这些结果支持暂缓额外分区任期表。删除展示进度 UPDATE 会改变最后一行的保护条件，届时在目标布局重跑该场景。复现时从仓库根目录运行 [交接检查](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/check-projector-partition-transfer.mjs)，依次传入 `before-read`、`after-read`、`replacement-first`、`after-seal`，加 `--derived` 切换到来源推导。例如运行 `TSX_TSCONFIG_PATH=packages/control-plane/tsconfig.json node --import tsx scripts/experiments/minimal-session-storage/check-projector-partition-transfer.mjs after-read --derived`。

### v10 展示覆盖与执行接手

完整提交的覆盖位置进入同批末条历史行。已登记的待回包工具可在已有执行意图上携带开始位置，委派意图可直接携带该位置。纯文字片段仍在内存。生效封口与最终展示位置同事务落库，故障封口同时记录已接纳的 Pi 提交截止号。领取同一 Turn 的下一任从封口读取公开序号，依据该 Turn 已有的原生提交决定是否接回 Pi。随后校验原生状态的来源、旧 writer、封口 ID、offset 和截止号。旧的 native_work_handoff 仍供应部分运行中任务数据，已经退出网页序号和领取资格的判断。

v10 物理 turns 不再有 output_display_seq、output_display_native_seq。历史页和 Fork 从只读派生值取得覆盖，领取扫描继续锁物理 Turn。排空后的升级用原有生效封口保留 v9 已知位置。迟到 SQL 在移除旧 Turn 展示 UPDATE 后重新测试，来源推导组中 A 在 B 封口后只对同一条回答产生一次同值更新，终态、封口、实际 HTTP 调用数与回答内容均正确。上表的 40001 是 v9 对照结果。

**手动压缩的恢复输入。** 运行中的聊天接受手动压缩时，Pi 的任务与命令回执出现在同一次原生提交。Projector 同事务追加一条内部 pma.compact-request，保留原命令 ID、任务 ID、指纹、可选原文与来源位置。这条命令没有聊天 Entry 和导航锚点；它不会进入普通模型输入。原指令已从旧交接包的手动任务参数中去除。新 Worker 读到已封口的 Turn 后，按命令 ID 取回原文、核对任务和指纹，恢复原摘要任务。空闲时独立压缩 Turn 的网页收件及调度接入仍属后续公开 API 验收。

实测 A 在聊天和摘要请求都已发出时失联，B 冷接同一 Turn。A、B 的摘要请求均包含原始多行指令，B 的普通聊天请求不含该指令。两任处理的是同一项原生任务，重复提交命令 ID 得到原回执，最终状态 applied，PG 中内部命令仅一条。[真实 PG/Kafka、Pi Harness 和本地模拟模型的复现入口](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/check-compact-recovery-source.mjs)。此结果证明了手动命令参数的来源；其他原生运行状态仍在逐项脱离旧交接包。

**压缩已选范围的边界。** 使用固定时钟和相同原生命令，在 Pi 已将压缩任务标为 running 后并发追加两条消息。只改变读取上下文与追加消息的先后，观察钩子不修改 Pi 的决策。在第 6 笔原生提交，两个现场选定的 tail / firstKept 分别为 11 / 11 和 16 / 16。前者的摘要请求不含新增结果，后者包含。剔除这两个坐标后，两份截至选区完成的原生提交逐项相等；实际投影的正文、指令、任务状态及进度也相同。v11 按原生任务保存 A 的选区。Pi 第一次选好时，Projector 在同一事务向 messages 追加内部 pma.compact-range 行，记录 firstKept 和 tail。重放保留第一次选区的来源位置。摘要和模型重试期的接手都从故障封口之前读取该记录。未选定时由 B 正常选择；已经选定而记录缺失时，冷加载报错。[固定 Pi 时序实验](../../scripts/experiments/minimal-session-storage/check-compact-selection.mjs)。

另用原生工具和模拟摘要模型验证正常并发路径。聊天已经发出工具调用，手动摘要请求保持在途，此时只释放原工具的执行。第 21 条原生 Entry 为工具结果，压缩任务仍为 running，期间新增用户 Entry 为零。这个用例没有向聊天人工追加消息。

正式 Dockerfile 用 6b44c039 构建了 API、Worker 等角色所用的镜像。在独立 PG 和三副本 Kafka 上，网页 SSE 收到半截文字后杀掉 Projector 和 Worker，新进程恢复同一 Turn，仅产生一条最终回答，两条封口依次为 worker_lost、completed。单独重启 Projector 的订阅测试观测到 48 字节，恢复出含原前缀的 64 字节。上述用例使用模拟模型，仍保留旧原生状态包和独立分区游标。

同机串行定速对照使用相同的 20 调用固定 trace、480 Turn、四分区、64 槽位和两核 PG。补齐压测发布器原先缺失的 writer_started，使其与正式 Worker 遵守同一开始协议。每组 19,680 条可见消息，目标每秒 10 Turn，计算吞吐时包含排空。

| 布局 | 含排空可见消息/s | 收尾 p99 | Turn 行更新 | 最终 Kafka lag |
| --- | ---: | ---: | ---: | ---: |
| v9 | 392.41 | 70.73 ms | 22,433 | 0 |
| v10 | 392.44 | 73.26 ms | 1,416 | 0 |

此处每种布局一轮，只验证该输入速率下的表现。v10 为正式 Dockerfile 镜像，v9 对照为之前登记的 writer52-d0b27ad5 候选镜像；两者均使用相同的测试发布器，定时区间内没有真实模型请求和外部工具执行。

v11 的三副本 Kafka 和 PG 验收让聊天模型在摘要被挂起时返回一条新回答。在 A 已选范围的场景，任务 18 的 firstKept 为 13、tail 为 15；随后到达的回答 21 在应用摘要后仍以原文可见。B 的摘要输入和 A 相同，模拟 503 后重试仍仅有一条选区记录。A 在选区提交前退出的对照中，B 首次选择至 21。故障交接包不保存这两个坐标；临时取走已选记录会使冷加载明确失败。A 已结束聊天而 B 只完成摘要时，收尾核对 A 已结算的原生输入回执及同一 Turn 的正式回答。相同范围重放保留首次 Kafka 位置，修改选区会被拒绝。保留 Fork 时，两条内部记录经回收检查后仍在，最后一个引用删除并过宽限期后才回收。用 v10 镜像初始化的数据库完成了排空检查、v11 升级和幂等重装；以前完成的任务不会被填造选区。生产切换仍以完整 #52 验收为准。

## 4. 恢复、回放和真实工具

| 场景 | 谁负责、从哪里恢复 | 必测结果 |
| --- | --- | --- |
| 单独重启 Projector 或 rebalance | 同一启动入口冷读 PG fencing。从保留的来源事实与各活跃 writer 的覆盖点推导本分区最早需要的位置。可验证且完整的展示缓存直接续接。失效分配不能再投影或派发。 | 最后封口在 100，101–105 已进 Kafka 但 PG 仍只看到封口：新消息全部投影。裁剪或回收使重读位置变早时，保留历史、封口与外部效果仍然正确。 |
| 缓存丢失、PG 已提交尚未派发 M2 | 完整消息由 PG 补；尚未完成的展示按受影响 Session 的最新可用正文覆盖点，从同一 offset 的正确批内位置重建。若该代尚无稳定来源行，v17 从 Kafka 仍保留的分区下界重建首片。多个受影响会话按分区取最早安全位置，捕获固定目标后和增量交接。复用原分区所有者，修复模式只交付展示。 | A 的片段 101/102 与 B 的完整消息 103 交错，该分区保留的最高稳定来源位置为 103。分别清空 Projector 内存、注入 PG 提交后派发前中断，各自验证在 M3 到来前得到正确 M2。回放时所有外部执行器收到零次重复派发。 |
| Worker A 崩溃、B 接手 | 旧代际封口投影后，由控制侧观察并同步结算，B 随后领取原 Turn，读本轮冻结设置、所属 Session 的可见历史、适用的压缩点与保留后缀、已采用和待发输入，以及原请求选用的平台工具目录版本和按操作 ID 定位的执行事实。恢复 Pi 不要求 B 启动 Session 日志消费者。 | 在无 `native_work_handoff` 列、Worker 空缓存的安装上验证下一次实际模型输入、已采用输入不重放、未完成 Bash 按 unknown 收尾、承诺接回原等待的 MCP 不重复调用；另在 A 的最终回答和原生 done 已提交、work_finished 尚未发出时杀 A；无新输入的 B 必须以零次新增模型请求结束同一 Turn。另测父子独立接手、压缩后恢复和用户 Stop。 |
| PG 异步投影数据丢失 | 按恢复后的 PG 进度重新取得分区、定下此次追赶目标；依赖一致投影的 API 读取、领取与新效果在相关分区越过该目标后放行。Kafka 消费组提交位置与外部效果的已有派发许可单独处理。 | PG 崩溃和普通重启分别测；故意造出 Kafka 消费位置领先 PG，验证重建、无重复收费或外部调用。7 天轮转下区分单会话缺失的私有旧后缀和整分区未投影数据缺口，前者隔离并明确标记中断，后者停止该分区并报告。 |

Pi Durable 1.0.0 的本地收尾验证使用模拟模型、一次工具调用及最终回答。第 15 次原生提交包含回答 Entry 14、引用它的 done 输入回执和终态生成任务。将截至这笔提交的原生写入恢复到空 MemoryStorage，新建 Harness，调用 resume 并运行候选 Worker 的收尾函数，返回 done，新增模型调用为 0。该实验覆盖 Pi 与 Worker 的衔接；上表的 PG 冷读与实际 Kafka 封口是单独的集成验收。

普通 Bash 和个人 MCP 有正式结果则采用，已获准但无正式结果的调用在故障接手时记为结果未知，Agent 可自行查证。聊天 Stop 的本地中断与原操作的显式取消按[12 月 4 日的实施顺序](#12-月-4-日-stop-实施与验收)处理。命名子 Agent 创建保持幂等，展示重放、超时或旧回包不能再建一个孩子。

**缺事实时怎样处理。** 先逐项写明“恢复时需要作什么决定、可以从哪条已接受的记录读出”。旧版试验出现过正文相同而原生请求重试次数、下一可分配 ID 不同的样本，这只证明旧表缺少区分这两个现场的信息。用目标格式重跑并检查可观察后果，例如是否重复执行工具、重用 ID 或丢失已采用的输入。确有缺口时，提交最小复现、缺少的具体事实、它第一次被可靠地知道的时刻和增量写入成本，再评审是否记录它。在此之前将对应能力标为未验证；故障封口保持为有序边界。

## 5. 工具目录、执行器与其他现网入口

### 平台工具、子 Agent 创建与发信

- **发布和执行。** 管理员通过既有的目录发布者将平台快照写到 `pi-cloud.tool-catalog.v2`。每个保留的目录代际都能解析出各工具的声明、执行器和该执行器的实现版本。两种执行器可各自升级。普通工具由 Tool host 执行，`subagent` 和 `send_message` 由会话命令执行器执行并回包。Projector 将已接纳的意图派给指定执行器，展示重放仅修复展示。保留当前父子会话的工具可见范围和授权检查。
- **Worker 订阅和选版。** 冷启动加载最新授权快照，运行中接收快照更新。Worker 在本 Turn 首次选定目录或实际切换版本时，先将版本引用写入有序 Kafka 日志并获确认，再用它请求模型。同一请求的所有串行、并行调用都沿用该版本，下一次模型请求可采用已发布的新版本。每条执行意图携带对应实现引用；相同选版连续调用 20 次，PG 只追加一条选版记录。重放时按来源去重。
- **恢复与版本保留。** 空缓存 Worker 接手同一 Turn 时，从故障封口前的内部选版行取回原请求使用的目录，并从保留的目录版本加载定义。已形成的意图按自身携带的版本解释。命令执行器接单前处理显式禁用和旧版过期，并返回明确结果。沿用七天过渡期。可选参数、说明和默认值的变化由发布的声明与对应的执行器共同支持；新增确实需要 Worker 采集的上下文，才升级 Worker 协议。
- **创建和发信。** 版本决定怎样解释参数。原操作 ID 和已有的命名规则继续负责去重，`branch` 取父请求当时的继承截止点，`fresh` 保持独立上下文。创建和首封输入同事务，发信沿用信箱回执。`send_message` 的紧急和普通投递分别保留 steer、follow-up 的语义。
- **验收。** 管理员先给 `subagent` 增加可选参数，再发布一个参数格式相同、默认行为不同的版本。在同一 Worker 进程验证下一次模型请求看到新定义；清空 Worker 缓存，在请求尚无工具意图时杀 A，B 应继续用 V1。让 V1 意图迟到，分别验证旧处理器按 V1 解释、显式禁用和过期时拒绝。对创建与发信分别重放同一已登记操作，检查只有一个子 Session、一封信和原回执。记录声明出现次数、实际执行器、使用版本和 PG 选版行数。

### Skill 与 MCP 共用目录变更通知（候选已接通，随匹配版本复验）

PG 保存 Skill 包、安装关系、MCP 连接配置和授权。Worker 领取 Session 时，根据租户和会话所有者订阅相关目录范围，再加载已授权的快照。Skill 沿用个人、项目、组织安装范围，MCP 沿用个人或组织共享连接。多个 Session 落在同一台 Worker 时可以共用该范围的订阅。Worker B 接手时自行订阅并读取当前状态，A 断线后清除其临时订阅。

网页安装、卸载或修改配置时，在提交变更的事务中登记目录通知。平台通过现有 Worker 管理连接向关注该范围的 Worker 提醒目录已变化。空闲时由下一次领取补读。网页确认设置已保存即可，允许正在组装的模型请求赶不上这次通知。Skill 与 MCP 用同一通知协议，按租户、目录类型和范围区分各自单调递增的版本。Worker 在各范围内分别比较版本。MCP 已有的目录发布和发现继续负责准备可用清单。每用户、每连接、每 Skill、每工具均无需专属 Kafka Topic。

Agent 发起目录变更时，工具回包也可带同一范围的最低目录版本。Worker 合并通知和回包，取已知最大版本，在下次组装提示词和工具列表前追平。可连续应用的增量按序应用，遗漏或重连时读取授权快照。普通干净边界只比较内存版本。回包附带的更新提示只用于刷新目录，执行器始终独立核对授权。

**Skill。** 首次接入时把现有按 Turn 冻结 Skill 清单的读取改到模型请求边界。Agent 看到有效 Skill 的名称、说明和能力要求，`read_skill` 的意图固定当时选中的不可变 `versionId`。仅更新默认安装至 V2 时，已在途且仍有权的读取继续取 V1，下一次发现看到 V2。普通卸载改变有效目录，项目或组织仍提供同一包时重新计算可见项。显式撤权由执行侧拒绝。目录变更以操作 ID 去重，目录修订与安装变更同事务推进，最后一项卸载后仍要能读出新修订。Skill 市场限组织内分享。市场操作和 `manage_skill(publish/install/uninstall)` 走同一变更入口。发布默认可为自己安装，也可选择仅发布；仅发布时个人安装目录保持原修订。回包可附变更项与修订；有资源的包按需准备至沙箱并返回说明和路径，读取不执行脚本。[当前安装存储](../../packages/control-plane/src/skill-market-service.ts) · [当前 Worker 载入点](../../scripts/serving/independent-session/worker.mjs)

**MCP。** 成员可管理个人连接，授权角色管理共享连接。配置已保存、远端发现已完成、目录可用分别反馈。每条连接仍发布一个目录代际，Worker 形成意图时携带该次模型请求所见的连接 ID、目录代际和工具名。控制器将现有的整条连接代际相等检查改为按工具接单。在当前授权、连接就绪且工具启用的前提下，意图代际应介于 `max(连接最低代际, 工具最低代际)` 与当前发布代际之间。地址、账号或授权边界变化时提高连接下限；单项移除、重新启用或不兼容变更只影响该工具。重新加入同名工具时以新代际为起点。下限随配置或目录发布更新，日常接单只需读取下限。配置已变但发现尚未确认时，执行器拒绝将旧意图送往变更后的目标。[当前 MCP 执行准入](../../packages/control-plane/src/mcp/tool-host-runtime.ts)

兼容的旧调用成功时，以及过时代际被明确拒绝时，回包都可向有权的 Worker 提供 `scope` 和 `minGeneration`。拒绝发生在远端调用前，工具结果才可写明“本次未执行”。已发往远端的操作保留原回包和超时语义。B 恢复前还没有工具意图且重新发起模型请求时，加载当前授权 MCP 目录；已经形成的意图继续使用原身份。无需为这个目的把每次请求的个人 MCP 清单另存进正文。凭据仅留在执行侧。

| 串行验收场景 | 预期观察 |
| --- | --- |
| MCP 第 1 代有查 PR、建 Issue，第 2 代移除建 Issue，第 3 代重新启用 | 第 1 代查 PR 在第 2 代可执行并提示刷新。第 1 代建 Issue 在第 2、3 代都拒绝，远端调用计数为零。改地址或换账号后，旧意图也不能改投新目标。 |
| 网页卸载最后一个个人 Skill、Agent 安装 Skill 的回包先于订阅、重复或漏掉提醒 | 空目录能读出最新修订。下次采样达到回包要求的版本，迟到通知不使版本倒退。在途读取仍按原包及当前访问权处理。 |
| A、B 同时服务同一用户，之后 C 接手；另一租户有同名资源 | A、B 收到对应范围的提醒。C 冷启动能加载正确目录。另一租户看不到这些私有更新。 |

### 其余现网入口

- 打通候选 Worker 的普通 Guest、执行侧真实路由和 HTTPS 回包、资源管理端口、手动 `/compact`。回归 `/status` 的上下文估算、会话命令目录移除 `/usage` 以及网关到 PG 的原始回执。原生合在 Pi 提交里的用量不裁剪；普通投影不为客户计费判定多写一遍。真实浏览器覆盖导航、长历史分页、从根到孩子逐级切换、Stop/删除子树和人工 Fork 的隔离；附件随信箱、草稿、采用和 Fork 保持各自引用。
- 父子 Session 分别领 Worker 和租约；保留 branch/fresh、命名、授权交集、主动发信及回执语义。保留免固定等待的热续聊，RAM/Worker SSD 缓存须经权威版本校验；Fork 冻结的公共段可复用。线上保留的 Cube 和 BoxLite走各自声明的能力，按受影响的执行合同串行复验。分库和读副本、另建调度平台均不作为本次上线依赖。

## 6. 性能、故障矩阵与发布

复用[同一入口的混合负载及结果](independent-session-reconciliation-20261128.md)和[安装 v3 的升级长尾](independent-turn-references.md)。在整套候选和对照版本上保存可复现的前后数据，重的实验在这台主机上串行做。两个主要指标为已核对的可见调用／结果／助手回答每秒（包含排空），以及末次模型输出到 PG 确认收尾的 p95/p99；同时记正常／接手 Turn 完成数和 Turn/s，已采用输入等其他类别单列。Kafka 原始记录和 token 片段不混入可见消息分子。

1. 基线用同一份 20 工具固定 trace、480 Session、19,680 条可见记录、四分区、RF3、PG 两核、相同 Worker 空槽。先重跑约 164 和 410 条可见消息/s 的定速输入，报告每轮时长、并发、吞吐及分区 lag／增长／排空、SQL 次数、CPU/WAL、设备回包延迟。50 ms 模拟结果延迟用于可比测试，真实 Guest 调用单列。历史配套镜像在 410 档约 392.4 条/s（含排空）；它是定速对照。旧的 7,000+ 完整 Entry/s 是预积压单项测量，不作为线上端到端数字。
2. 新装、从已有候选数据升级、拟定的实际生产迁移三条都跑。现有升级实验曾降至 269.3 条/s，收尾 p99 为 23.07 s，而同次新装约 392.4 条/s、79 ms。计划分析把频繁 Turn 更新的放大定位到具体 SQL，保留逐分区 lag 及 EXPLAIN/缓冲区数据。禁止顺序扫描仅做过诊断。重复成功不能覆盖已出现的卡分区和误回收。再测有浏览器刷新/翻页和无读者的写入负载；先排查回归，再提高目标输入直到出现持续积压，报告可持续边界。1,200 条/s 可作为另列的峰值探测，不能预填为能力。
3. 缓存验收包括第一片／一千片零 PG 写、慢生成八分钟、同一记录多个展示事件、跨 4 MiB、多标签、Projector 清空内存后重建、真实 HTTP/SSE 断线、无片段直接完整、无后续 M3、同一 Turn 改默认模型、两个 Projector 换主。用事件与页面正文比对，无漏字/重字、旧 writer 无效果，记录缓存字节、Kafka 重读字节、首屏和重连耗时。用控制点故障注入卡在提交前、提交后派发前、派发后回包前。每一档保存所有轮次及有效时长，登记/领取、生产者发布、等 PG 连接、事务执行、派发、封口分别计时。以相同输入做至少三轮串行对照；如果同口径持续吞吐跌出基线波动范围、lag 不收敛或收尾再现秒级异常，先定位具体阶段，再讨论取舍。需要新增常态数据库状态或错误接手仍可重现时，同样保持发布保留。
4. 在配套部署入口对齐 API、Worker、Projector、会话命令/Skill/Tool 执行器、Web、迁移和路由；从干净 checkout 构建，通过隔离安装与同宿主串行真实模型、Chrome、沙箱验收，锁定 digest 和证据。将已验收的候选历史整体纳入 main 并核对发布树与制品来源；如果 main 同期变化改变了实际运行内容，从最终树重建并重复受影响验收。切生产前完成生产配置与路径差异检查，再按 [matched release](../MATCHED_RELEASE.md) prepare、preflight、apply；复用未受影响的镜像。暂停接单，排空旧 writer、上传及执行结果，核对开放租约、外部资源与卷实际归属；保留账号、凭据、模型和供应商配置。切换前可以撤回；新 schema 或首个新写入后走同版本修复/重放，不能让旧 writer 连回不兼容的历史。
5. 上线后用独立验收会话经过真实公共地址连续聊天、刷新、一次 Guest 调用、一次定时投信、个人目录回读和一次受控接手。记录生效 SHA/digest、分区状态、用户可见结果和剩余限制，更新架构/运行文档、Backlog 与 #52。通过才解除该候选的发布保留。“代码已经推送”“隔离镜像已经通过”“生产验收完成”分别登记。

上线验收从真实入信贯穿到故障恢复：控制面建 Turn 并冻结配置、Worker 领取时签租约，T17 正确采用在途 steer，正文和封口按目标布局落库，网页、接手 Worker 与工具执行器得到一致结果。用这组镜像验收正确性并测量可见消息吞吐及收尾长尾。

### 11 月 29 日的合并验收顺序

以同一候选安装和同一组镜像贯穿下列检查。先从实际消费者、物理表、GC 和冷读入口一起替换旧的每批游标、Turn 检查点和故障交接包。回收事务把真正删掉的最大来源位置留在原有裁剪或删除凭据上。检查并发接管、故障封口、已选压缩范围和工具结果。接着把展示草稿的日志恢复、订阅和外部工具派发都接在这个消费者上。最后从发布使用的 API、Worker、Guest、执行器和迁移入口跑浏览器、故障及同口径并发验收。隔离测试入口成功不能替代 Helm 使用的实际入口。生产切换以相同制品摘要、排空和引用核对为前提。

v12 候选安装从实际 `project_ready` 与边界处理移除独立分区游标。载荷和删除事实分别保留实际来源，安装器在排空后替换旧 SQL。一次 RF3 试验中 A 保留分区 2、3，交出 0、1；B 退出后 A 重新取得 0、1。保留分区的首笔原生提交在 A 上始终只处理过一次。另一次试验将旧 SQL 延迟至新所有者正常封口之后，PG 最终只保留一份回答、一条生效封口，HTTP 工具只收到一个请求。竞争封口的集成试验中正常结束在 9，故障封口在 10，用户已有 Stop；公开状态为 cancelled，第二条封口作为未生效记录保留。

GC 演练中正文来源的下一位置从 29 随最后引用回收退到 10，broker low 为 26。删除凭据证明已处理到 28，冷启动得到 29；把 low 移到未获证明的位置会被拒绝。这是加速七天宽限期的隔离演练。混合负载的首轮对照沿用 480 个 Turn、每 Turn 20 次工具调用、4 分区、64 个槽位、PG 限 2 个 CPU。19,680 条可见消息含排空为 392.47 条/秒，收尾投影 p99 为 66.75 ms，最终积压为零。测试没有接入真实模型或 Guest。故障 Worker 的原生恢复仍用旧包，该轮不能证明整体验收通过。

v14 把候选 Session 存储接到正式 Session API 的鉴权、资源服务、附件存储和 HTTP 装配。个人 MCP 目录由它自己的读取路径负责，启动仅等待平台工具目录。双 Projector 的 API 测试先在四个分区分别留下一轮已完成历史，再扩容；四个会话均通过同一公共入口收到了正确快照，其中两个请求转到了另一台 Projector。

Worker 把普通文字的展示来源编码在原生提交中，可以直接定位当条提交中的字节；修订无法由一个范围表达时携带该次显示的片段。故障时冻结尚未被对应正式回复覆盖的普通文字，PG 将内部中断记录与生效封口一起提交。测试在网页已经看到 32 字节时杀 Worker 并按 Stop，下一任领取前已存在一条对应封口的中断记录。真实 Pi 的下一次请求也含原文。这个用例仍保留旧交接包，不能作为移除该包的证据。

仅当 Pi 决定重试时追加 pma.model-retry。模拟摘要收到 503 后杀掉 A，B 从封口前的 PG 行取回任务 18 的原重试时间与次数，等到原时间，使用原选区和原提示词，只发一次剩余的摘要请求。正常领取和成功请求不新增这种行。对照中原有正常记录相同，两个原生期限分别为 400 和 2,000 毫秒，在第 950 毫秒接手时只有前者可以立即请求。

Session 日志的线上候选预算为编码后 4 MiB。三副本 Kafka 和独立 PG 的实际 API、Worker 与 Projector 接受并完整保存了 1,048,576 和 4,177,920 字节的助手正文，两次均正常封口。用固定输入重算摘要与 PG 正文匹配。单独的生产者验收中，编码后 4,200,595 字节的提交在入队前被拒，同一生产者随后仍成功写了另一会话的记录。本节的结果来自候选安装。

同一份混合输入用 v14 连续跑了三轮，每轮 480 个 Turn、19,680 条可见消息、输入 10 Turn/s，持续约 50.15 秒（含排空）。三轮分别为 392.49、392.38、392.41 条可见消息/s，收尾投影 p99 分别为 76.09、61.32、79.93 ms，最终分区积压均为零。这是固定输入速率的回归测试。按 73ce3f32 的正式 Dockerfile 重建控制面和 Worker 后，再次在 PG 中验证两条大回答的完整内容与封口。

### 原生回答已完成时的 Worker 交接（11 月 30 日）

通过实际候选服务入口发送输入。测试只在 A 的进程中截住即将写入 Kafka 的 work_finished，然后 SIGKILL，等故障封口落 PG 后让 B 冷接同一个 Turn。旧候选在 Pi 已经完成的情况下没有新的原生提交来建立 B 的投影视图，B 的结束记录卡在分区中。该历史验收使用当时的显式开始标记；v17 已将恢复入口移至 B 的第一条真实提交或封口。

隔离 PG 与三副本 Kafka，真实 Worker/Pi、Session API、Projector，模型端使用计数的模拟服务。无新输入时，A 和 B 的最终原生序号均为 8，模型共调用一次，原回答一份。故障封口后点 Stop，原回答保留，Turn 为 cancelled，模型仍只调用一次。封口后投 follow-up，B 在同一 Turn 只采用一次，序号从 8 到 14，两份回答、两次模型请求。三种情况都只有一个对用户生效的结束事件。当前冷读取仍使用旧交接数据，本验收证明结束顺序，不能证明移除整包。[故障注入和断言](../../scripts/experiments/minimal-session-storage/check-finished-takeover.mjs)。

### 前一轮失败后的交接与压缩状态读取

相同的交接用例先让模型对前一轮返回不可重试的 400。该轮真实封口为 failed，PG 中有完整的历史头。用户随后发起第二轮，A 的回答已完成，又在写 finish 前被终止。原故障封口只接受 completed/cancelled 的前一轮，第二轮保持 running、旧租约已标记失联、故障封口数为零，Kafka 分区停住。现在故障封口和 B 的冷读取与普通续聊使用相同的前轮终态，仍要求已保存历史头且提交边界匹配。重跑后第二轮两任封口的原生截止均为 15，第二轮的一次成功模型请求、一份回答和一条用户结束事件全部对应原 Turn。

候选 Session API 现已接通按命令 ID 以及按当前会话查询手动压缩状态。命令来自当前可写 Flow 的内部历史，进度来自该 Turn 已投影的原生任务和放置回执。已用实际 API 验证新会话和未知命令均无结果。真实 Pi、PG 和三副本 Kafka 的手动压缩交接中，任务 18 在故障封口后仍显示 summarizing，B 完成后显示 applied，跨租户读取被拒绝。当时尚未支持的空闲压缩写入口已由 v19 接通。
