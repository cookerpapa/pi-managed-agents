# #52 数据库与职责审查

## v76 Guest 接单确认

托管 Workspace 调用先在 PG 登记同一 Session 游标前的待确认派发。资源管理器在发给 Guest 前固定物理分配和启动代际。接手副本沿用原操作 ID 和物理目标。Guest 的 SQLite 接单回执在工具进程结束后继续保留到原调用截止时间。收到接单确认后，观察器原子推进游标并清理待确认记录；最终工具结果继续从原回包通道返回。

最多尝试三次，含首次发送，每次等待有界并受原截止时间限制。明确未提交时回未启动；已固定目标而接单仍无法确认时回结果未知。故障注入覆盖确认丢失、Guest 进程重启、观察器换任期、两个目标争抢同一派发记录及失败回包。

## v75 裁剪后送达的沙箱绑定

观察器已经提交派发位置、随后失联时，接手副本从下一条继续。原请求若在裁剪后才到达资源管理器，首次登记沙箱绑定按旧 Turn 的工作区授权执行。F1 的归属取自留存的 Workspace 工具意图中的租户、Session 和 Turn，同一操作的回包与取消标识仍沿用原值。

隔离 PG 验收保留 F1 上的 Tool Intent，再让已停止的 Session 切到 F2。即使没有旧 writer 的首条来源记录，资源侧也能为原 Turn 登记授权范围内的绑定。同租户另一 Session 和超出原授权的工具均被拒绝。

## v74 上下文与环境文档标记

压缩与重置行分别按 `pi.compaction`、`pi.reset` 归类。模型上下文按 Flow 和 Fork 的可见位置查最近一条标记，再解码原生 `content.head`，独立 `context_head` 列退役。故障接手用 `pi.native` 的文档创建和退役还原旧环境文档的地址，环境状态仍取原来的记录。升级核对旧标记后移除 `native_world_change` 及其索引。[迁移](../../scripts/serving/independent-session/derive-history-markers.sql)

十项隔离投影测试及实际 v73 升级均通过。测试在压缩后、重置前截出 Fork，原 Flow 的上下文下界是 60，Fork 仍是 20。旧文档创建后恢复出 ID 5，原生退役后地址为空。故意让旧列与创建记录不一致会回滚升级，正确记录的 Kafka 位置、载荷及历史重放保持一致。

## v73 从原生记录恢复编号

独立库移除了 `messages.native_max_id` 和 `native_object_number` 索引。模型上下文沿用可见压缩或重置边界。编号读取在选定的提交截止点内，从 `pi.native` 原始写入计算对象编号，并保留 Entry、Inbox 和继承 Flow 的编号下界。编号读取只提取数字，含特殊 Unicode 转义的原始记录逐字保留。

隔离新装通过八项投影测试。实际 v72 镜像升级时，构造的「旧最大值与原生记录不符」使迁移回滚。恢复一致后升级成功，原坐标与重放行为保留。压缩之后新建 Task 45 再更新 Task 8，封口处仍从 46 分配。封口之后的 Document 90 只影响更晚的读取，继承 Flow 的编号下界仍有效。[迁移](../../scripts/serving/independent-session/derive-native-ids.sql)

## v72 Agent 文档编号

`messages.document_id` 移入 `pi.agent.content` 的 `documentId`。配置原文放在同一载荷的 `document`，退役记录在该处填 null。按 Flow、提交和批内位置查询时，部分索引改用 `role='pi.agent'`。Fork 的引用仍指向原记录位置，GC 按角色识别配置历史。配置文本保留原转义，冷 Projector 可从该版本继续应用原生增量。[迁移](../../scripts/serving/independent-session/embed-agent-document.sql)

隔离新装通过七项投影测试。用实际 v71 镜像建库并升级，保留了原来的配置、退役记录、Fork 引用和 Kafka 位置，含 NUL 和未配对 UTF-16 代理项的原配置文本也能原样取回。重放已迁移的配置成功，同一坐标换成另一文档 ID 会被拒绝。[投影测试](../../scripts/serving/independent-session/batched-flow-append.test.mjs)

## v71 独立 Flow 的原生根

v71 从独立库的 `messages` 和 `flow_segments` 删除 `conversation_id`。网页翻页、导航、Fork、冷加载和 GC 按来源 Flow 与原消息位置读取。原生 Pi 仍使用自己的根编号。原先按对话编号区分的唯一键保留 Flow 和对应的输入、任务或消息身份。

用实际 v70 镜像验证排空升级。人工插入非根历史会使升级回滚。正常升级保留同一 Kafka offset 内的两条正文，原 Fork 仍精确停在批内第 0 条。新装验收覆盖非根投影拒绝、Stop 半句的 Fork 和冷加载、来源回收及跨页工具结果。[迁移](../../scripts/serving/independent-session/single-root-history.mjs)

v71 配套镜像通过 `--flow-history --prune-worker-loss`，包括导航、分支历史保留、裁剪后迟到调用的拒绝和 Worker 换手后的投信。空会话压缩后再续聊，A 提交了完整回答但尚未发封口时故障，B 从原生序号 11 接手并直接收尾。两代封口的截止序号相同，模型只请求一次。接手验收用 Flow 的 Kafka 区间读取历史，网页按开场信认出该组消息。[接手验收](../../scripts/experiments/minimal-session-storage/check-finished-takeover.mjs)

## v70 模型重试

v70 移除了 `pma.model-retry` 行、`retry_task_id`、`retry_attempt` 和 `flow_retry_attempt`。生成、自动压缩和手动压缩的接手试验都通过原生 Task 恢复原退避时间。PG 对相同原生坐标和内容的重放保留一行，拒绝在同一坐标改写截止时间。用实际 v69 镜像建库后升级，原生 Task 和原 Kafka 位置保留，重复重试行和索引已移除。[设计](../adr/0398-native-flow-history.md)

## v69 正文表审查

v69 从 `pma_segments.messages` 移除了 `pma.compact-range` 行、`compact_range_task_id` 和 `flow_compact_range` 索引，并删除了 GC 对这种记录的处理。手动压缩接手仍沿用原生 Task checkpoint 的 `firstKept` 和 `tail`。隔离 PG 与三副本 Kafka 验收覆盖全新安装、用 v68 镜像建库后排空升级、重复执行升级，以及 Projector 对 `message_entries` 的读取权限。升级前后的普通正文、原生状态和压缩任务记录按原 Kafka 位置逐条核对。Pi 实测的两份历史分别保留了选定位置 11 和 16。[迁移](../../scripts/serving/independent-session/retire-compact-range.sql) · [压缩决策](../adr/0390-serial-manual-compaction.md)

| 待定项 | 目前的职责与删减条件 |
| --- | --- |
| `messages.conversation_id` | 独立 Agent 的 Worker 固定用原生根编号 1，部分内部行用 NULL。网页分页与导航、Worker 读取继承历史及 GC 仍用该列匹配来源 Flow 的分支范围。隔离 v69 的投影 SQL 仍能写入人为构造的编号 2。若统一到每个 Flow 一个原生根，先核对存量与写入约束，再一起改读者、Fork 范围和相关索引。Pi SDK 内的原生编号仍可由适配层提供。 |
| `pma.model-retry` | 普通模型生成和自动压缩的重试既保存原生 Task checkpoint，也额外写一行重试。接手读取 `pi.native` 的 Task，取原来的 `attempt` 和 `until`。额外行的独立约束是按 Flow、Task、attempt 防止同一次重试在不同提交位置重复登记。手动压缩另有自己的任务状态投影。可先验收普通生成与自动压缩的重试接手和重复重放，再退役额外行与索引。 |

## v58 专属开发机的分配身份

`public.development_environments.generation`、创建命令和资源回执中的对应字段一起退役。过去只有自动换机路径推进它。新专属实例的分配 ID 固定，关闭派发与确认物理释放仍分别使用 `allocation_closed` 和 `allocation_absent`。显式暂停、继续和释放仍按 `intent_revision` 排序。保留创建请求、服务商回执和重新接入现有实例所需的记录。网页与 Worker 的运行进度代际属于其他职责。

生产三台开发机通过既有释放路径完成实例与卷回收，四个关联会话的历史保留。两个卷的 Cube 节点计数残留；在盘点确认没有原实例、平台删除标记有效且没有挂载凭据后，只校正这两个卷的计数，再由回收器删除卷并结算。独立 v57 升级试验保留了已释放的原分配 ID，旧代际仍可能持盘时拒绝迁移。[决定](../adr/0395-development-machine-system-disk.md#allocation-identity-after-automatic-replacement)

## v57 公开 Session 的 Pi 对话编号退役

`public.sessions.pi_conversation_id` 和网页读取视图中的同名列随配套升级退役。#52 的 Worker 以 native conversation 1 启动每个独立 Agent。MCP 的执行入口直接校验调用的原生根编号和当前授权，Skill 的 Turn 查询校验目标 Session 与根编号。Pi 历史和工具调用继续带原生对话编号。

实测 v57 新装和 v56 排空升级。Skill 的根调用通过，其他编号或另一 Session 的调用被拒绝；MCP 验证包含根会话、获准委派的子 Agent 和撤权。首次综合历史验收在既有的裁剪后投信步骤遇到 Worker 异常退出，等待两封信被采用超时。使用 `--conversation-id-upgrade --flow-history --prune-worker-loss` 重跑通过，包括替代 Worker 采用两封信、Fork 和历史回收。工作区资源绑定集成通过三种时序。

### 用户工作区、文件保留与计算共享

| 用户选择 | 文件保留 | 计算身份 |
| --- | --- | --- |
| 专属托管开发机 | 机器工作区挂载到 `/home/user`。冷重建会重新挂载该目录的文件。系统盘上的变更与进程受原物理实例的生命周期约束。 | 选择开发机的会话使用该机器分配，开发机暂停与恢复沿用后端的机器生命周期。显式释放开发机也会登记删除其专属工作区。 |
| 弹性模式的 Workspace | 持久化卷挂载在 `/workspace`，弹性 VM 回收后文件仍由工作区存储持有。 | 普通会话默认使用 Workspace UUID 作为 `computeSessionId`。同一租户、工作区和计算身份下，执行侧复用仍可用的分配。选择独立计算的子 Agent 使用自己的计算身份，同一卷可以挂到不同沙箱。 |

[文件挂载路径](../../packages/sandbox-control/src/fixed-guest-sandbox-provider.ts) · [开发机恢复与物理重建](../adr/0273-resource-intent-and-machine-recovery.md) · [默认计算身份](../../scripts/experiments/minimal-session-storage/session-defaults.mjs) · [弹性分配复用](../../packages/sandbox-control/src/workspace-runtime-state-repository.ts)

## v56 会话级 Agent 修订列退役

`public.sessions.agent_revision_id` 从 #52 实表与网页读取视图一并移除。独立 Worker 按发布镜像启动 Pi 和 Harness，升级按配套版本验证旧历史恢复。版本迁移要求排空 writer，保留存量 Session 和 Flow。旧生产入口使用的 Agent 修订目录仍由其发布流程维护。

隔离验收覆盖 v56 新装与 v55 配套升级。活动 Worker 使升级拒绝，排空后旧会话的标题、Flow 和剩余列授权均保留。实际服务走通新建、手动 Fork、子 Agent、裁剪与共享历史回收。旧布局的公开注册与 Fork 回归共通过 32 项。可用 `--agent-revision-upgrade --flow-history` 复现升级与后续执行。

当前 `public.sessions` 主键为 `id`，另有 `(tenant_id,id)` 唯一键。逻辑表 `pma_segments.sessions` 的主键是 `(tenant_id,id)`。两个 `id` 代表同一个用户可打开的 Session。公开行历史上支撑 Session API 和资源外键，逻辑行承载独立历史的当前 Flow、父子关系及运行默认值。创建时逻辑行从公开行导入所有者，后接的开发机改绑读取逻辑所有者。Skill 和 MCP 接入时使用公开行的用户身份。可以把这两个物理行合并，需先将有效默认值及用户授权归到同一行，再迁移外键、索引和角色权限。

`pi_conversation_id` 是 Pi Session 内的原生对话编号。共享 Session 布局可以用同一个 Pi Session ID 和不同对话编号定位父子对话。独立布局每个 Agent 的根对话编号为 1。此编号仍供部分工具入口核验原生调用身份。当前正文窗口由 `flow_id` 决定。

`public.workspaces` 主键为 UUID `id`，另有 `(tenant_id,id)` 唯一键用于带租户的关联。网页新建会话时选择的 Workspace 对应文件空间，多个 Session 可以选同一工作区。沙箱把工作区文件挂到执行环境；资源管理器另行记录计算分配和镜像版本。

## v55 侧栏排序与 Session 字段总览

`last_active_at` 表示最近一次成功接收新的用户聊天输入的数据库时间。新建会话以 `created_at` 起排。用户 input、steer、follow-up 在原投信事务插入信箱行时推进时间；幂等重试、冲突、回滚、Agent 或计划消息、工具与流式输出、封口、手动压缩和裁剪不推进。列表继续按活动时间与 Session ID 倒序翻页。v54 升级按仍保留的用户信件重建，取其最后受理时间与会话创建时间的较晚值；无可用用户信件时从创建时间起算。已经物理回收的投信时间无法从当前数据重建。

下表逐列对照隔离 v55 安装的 `pg_attribute`：`public.sessions` 有 26 列，`pma_segments.sessions` 有 20 列。按每个物理列的主要议题只计一次。两表合计 46 列，其中 10 列适合做下一轮所有权审查，10 列已有工作区行为结论、待决定旧配置如何收尾，4 列已经审过并暂留，其余 22 列已有明确用途。这里盘点两张 Session 实表；全库表数、JSON 内的键和视图列另计。

| 审查组 | `public.sessions` | `pma_segments.sessions` | 列数 | 核对重点 |
| --- | --- | --- | ---: | --- |
| 下一组：模型与 Agent 配置 | `desired_model_profile_id`、`desired_thinking_level`、`desired_service_tier`、`agent_revision_id` | `desired_model` | 5 | 开轮已取逻辑默认值。逐项查公开字段的初始化、设置接口及模型档案、Agent 修订外键。 |
| 待审：创建人与所有者 | `created_by_user_id` | `owner_user_id` | 2 | 创建记录、用户目录授权、开发机所有权与改绑分别认谁？ |
| 待审：Session 类别与 Pi 身份 | `session_kind`、`pi_session_id`、`pi_conversation_id` | — | 3 | 确认谁还依赖根或子会话分类、Pi 身份及原生会话定位；同时对照已经定了用途的逻辑 Session 和 Flow ID。 |
| 工作区已审行为，待决定旧列收尾 | `project_id`、`workspace_id`、`execution_mode`、`working_directory`、`sandbox_profile_key`、`development_environment_id`、`compute_session_id`、`tool_capabilities`、`workspace_directory_missing` | `desired_workspace` | 10 | v54 已统一实际文件授权和执行目标。仍需核对物理外键、无工作区时的产品展示、目录缺失标记和旧配置列的最终归属。 |
| 已审，按决定暂留 | `state`、`row_version`、`updated_at`、`pruned_at` | — | 4 | 如重启删列，分别处理公开读者、旧信箱触发器、返回协议和已有隐藏行。 |
| 用途已确定：身份、展示、维护 | `id`、`tenant_id`、`title`、`created_at`、`last_active_at` | `tenant_id`、`id`、`flow_id`、`agent_mail_paused`、`pending_prune` | 10 | 当前可写历史、后台信暂停、裁剪保留和列表排序各有明确读写者。 |
| 用途已审：子 Agent、创建调用与继承目录 | — | `family_id`、`parent_session_id`、`agent_name`、`creation_hash`、`parent_call_flow_id`、`parent_call_entry`、`parent_call_seq`、`parent_call_block`、`parent_call_id`、`parent_input_entry`、`context_mode`、`inherited_directory` | 12 | 会话族、命名幂等、导航和并行调用定位沿用现有合同。目录引用的生命周期见下一段。 |

**目录快照有一张表和一条外键。** 子 Agent 提交创建意图时，Worker 将所用目录保存到 `pma_segments.session_directory_snapshots`。列为 `tenant_id`、`digest`、`contents`、`revision`。`contents` 是 JSONB，含当时的有效 Skill 版本 ID、用户默认选择的修订基线，以及可委派的 MCP 连接和授权来源。`digest` 是内容的 SHA-256；同一租户内容相同只保留一份。`revision` 供继承的选择做版本比较。Subagent 创建事务在孩子的 `pma_segments.sessions.inherited_directory` 里存摘要键，通过 `(tenant_id, inherited_directory)` 引用快照。安装包正文、聊天正文、工作区文件和 MCP 凭证各自另有归属。目录快照与旧 Skill 版本的 GC 仍待审；创建意图可能已经发布，孩子的行尚未登记。[快照定义和外键](../../scripts/serving/independent-session/session-directories.sql) · [Worker 保存快照](../../scripts/serving/independent-session/directories.mjs) · [孩子登记](../../scripts/experiments/minimal-session-storage/fork-storage.mjs)

**两张 Session 表以外。** 同一次空库安装在 `pma_segments` 有 23 张实表、231 列，`public` 有 85 张实表、930 列；`pma_session_reads` 提供视图。这些是安装规模。与这轮架构审查直接相连、但单独核对的还有目录快照与旧 Skill 版本的 GC，沙箱绑定的 `run_id`、`writer_id` 与 `dispatch_closed`（目前注册 SQL 仍把绑定的 `run_id` 连接到 Turn 的 `id`），以及命令回执的 `operation_id`、`root_id`、`writer`、`destination`。后两项分别要保住已获准操作的实际执行目标和命令重投时的原回执。[绑定注册](../../scripts/serving/independent-session/granted-resource-binding.sql) · [会话命令回执](../../scripts/serving/independent-session/schedules.mjs)

## v55 模型、所有者与 Session 身份复核

以 `cfbcdb8f` 的隔离 v55 配套服务验收。公开 API 在首轮运行中从 gpt-6.1-sol 切换到 gpt-6-astra。旧 Turn 的 `model_snapshot` 仍是 gpt-6.1-sol，下一轮的快照与会话详情使用 gpt-6-astra，原 `public.sessions.desired_model_profile_id` 仍指向旧档案。再将会话改绑至另一项目下的工作区并生成手动 Fork 和无工作区子 Agent。三个 Session 的两列用户身份均相同，`pi_session_id=id::text` 且 `pi_conversation_id=1`，`session_kind` 与有无父 Session 对应。父会话的公开行仍携带旧工作区及项目，详情取新的工作区及其项目。

| 字段 | 当前职责与迁移判断 |
| --- | --- |
| `pma_segments.sessions.desired_model`、`pma_segments.turns.model_snapshot` | 前者存下一轮默认值，后者在建 Turn 时冻结供应商、模型、档位、运行配置和凭据绑定版本。Worker 领取或接手读同一轮的快照。原 `desired_model_profile_id`、`desired_thinking_level`、`desired_service_tier` 可以随创建初始化、Fork 和档案外键一起迁移。继续保留模型档案和凭据的权威表。 |
| `public.sessions.agent_revision_id` | 指向平台的 `agent_revisions`，对应 Pi 运行时、Harness 和存储规格。创建写固定修订，Fork 和子会话沿用。独立 Worker 从已发布的本身运行时代码启动，领取命令使用 Turn 模型快照。退役前核对旧读取与修订外键。 |
| `created_by_user_id`、`owner_user_id` | 网页创建以登录用户写公开行，初始化复制到逻辑行。手动 Fork 和子会话延续来源的身份。当前目录与 MCP 读公开行，改绑托管开发机校验逻辑行及机器的所有者。建议一份 Session 所有者，单独的操作发件人继续记录在各自输入或操作记录中。迁移核对空值、两列分歧、用户外键及权限读者。 |
| `session_kind`、`pi_session_id`、`pi_conversation_id` | `session_kind` 区分根会话和受管孩子，现用于侧栏过滤、索引和文件授权。`pi_session_id` 在独立布局是逻辑 Session 的字符串身份，当前仍供删除清除 Pi 注册及 MCP 等校验。`pi_conversation_id` 保存该 Pi 容器内的对话编号，独立 Agent 以 1 为本地根。当前历史读写使用 `flow_id`，裁剪会更换 Flow。建议先把三个字段的读取、索引和权限对照迁移为产品 Session ID、父子关系及独立 Agent 的原生根规则。 |
| 旧工作区列与 `project_id` | v54 统一了有授权的实际工作区读取。普通改绑只改 `desired_workspace`。公开行旧值仍有外键，读取视图对无授权时的必填 Workspace 与 Project 响应字段仍有回退，创建过程还从公开行初始化逻辑配置。沙箱弹性选版取资源域当前发布，Skill/MCP 按用户及 Session。以后可先迁掉 Session 上的重复列，工作区自身关联的 `project_id` 仍服务现有创建 API、工作区名称和其他资源关联。 |
| `state`、`row_version`、`updated_at`、`pruned_at` | 可作为配套删列。v55 真实 SQL 仍在裁剪结算更新 `state` 和 `updated_at`，旧信箱触发器仍依赖 `row_version`、`pruned_at`。`pruned_at` 仍影响公开读取视图、文件授权及侧栏部分索引。先切换工作状态的读者与协议、处理旧触发器和历史隐藏行，再收尾裁剪 SQL、视图和索引。`last_active_at` 继续承担侧栏排序。 |

本轮复核使用隔离 PG、Kafka、Pi 配套服务和测试模型。模型切换用例覆盖运行中改默认与正常开下一轮。接手路径由领取查询和 Worker 实现核对。[模型设置](../../scripts/experiments/minimal-session-storage/session-defaults.mjs) · [建轮冻结](../../scripts/serving/independent-session/binding-environments.sql) · [Worker 模型与 Pi 身份](../../scripts/serving/independent-session/worker.mjs) · [读取视图](../../scripts/serving/independent-session/session-default-reads.sql) · [公开返回结构](../../packages/protocol/src/control-plane-api.ts)

## v54 已实施的审查结果

文件服务、工作区统计与删除计数读取 `session_workspace_targets`，其来源是逻辑 Session 的文件授权。Fork 的回执与详情使用同一份有效设置。网页通过 `workspaceState=unassigned` 识别没有工作区工具权限的会话。Turn 保留工作目录和逻辑计算目标；弹性环境版本来自资源域的当前发布，实际保存在物理预留上。

Session 管理控制器统一结算建子会话、定时投信与会话目录变更。子会话引用提交时的目录快照；用户全部会话的默认设置可以更新，孩子的本地覆盖优先于它。远端 MCP 凭证留在同一连接，委派权限随当前授权撤回。公开 Session 的状态、行版本、时间和侧栏置顶规则维持 v53。下文是改造前的原始审查证据。[v54 入口与验证](independent-session-cutover-plan-20261128.zh.md#v54-会话目录工作区与沙箱选版)

## v53 公开 Session 的展示与信箱计数

批准后，v53 从 `public.sessions` 和 `pma_session_reads.sessions` 移除 `next_event_seq`、`next_mailbox_position`。公开实表从 28 列减至 26 列。会话读取器取当前 Flow 的正文展示覆盖值，裁剪观察器免去旧计数的重置。信件位置、Stop 的信件截止位置、每个 Flow 内的轮次序号和浏览器的重连游标继续各由原读写者维护。[迁移](../../scripts/serving/independent-session/reviewed-history.mjs) · [会话读取器](../../packages/control-plane/src/conversation-reader.ts)

通过 v52 配套镜像设置非默认值，并授予测试角色标题与旧计数的列级读取权。活跃 Worker 阻止升级，排空后同一安装成功，标题值和保留列的授权都通过核对。新装 v53 的服务在同一 Kafka 分区交错输出时重启 Projector，新开页面从共享草稿追回当前回答。升级验收还覆盖 Fork、裁剪、重放、GC 和向新 Flow 投信。复现分别使用 `--load --stream-replay` 和 `--load --prune-upgrade --flow-history`，升级用 `PI_CLOUD_CHECK_QUEUE_UPGRADE_FROM` 指定 v52 镜像。[服务验收](../../scripts/run-independent-session-serving-check.mjs)

首次综合验收中，唯一的 Worker 退出，裁剪期间收到的两封信仍在同一 Session 的信箱里等待采用。日志仅记录了通用错误，原始退出原因未确定。单独重跑同一升级通过。追加 `--prune-worker-loss` 后，在控制观察器放行前主动终止 A，裁剪完成后启动 B，实测 B 采用了两封信，手动 Fork 保留原历史。若刻意阻塞观察超过 HTTP 等待期限，客户端可用原请求键取回已有裁剪的结果。

### 下一组的审查结论

下表取自同一个 v53 会话。通过网页 API 投信、领取和输出，第二轮在输出期间锁住控制观察器的分区进度行，使封口投影与控制结算之间的窗口可以稳定复现。

| 观察时刻 | 列表和详情的 Session `state` | 工作状态接口的 `phase` | 控制侧 Turn |
| --- | --- | --- | --- |
| 空会话 | cold | idle | 尚未创建 |
| 首信已接收，Worker 尚未领取 | cold | waiting | queued |
| Pi 正在输出 | cold | running | running |
| 封口已进正文，观察器仍被阻塞 | cold | settling | running |
| 观察器完成结算 | cold | closed | completed |

**`public.sessions.state` 建议在迁移公开读者后删除。** 列表和详情直接返回这个字段，网页输入框还用它判断能否排队。Stop 按钮在收到工作状态时使用 `work.phase`。把隔离库中的旧字段设为 `failed`，列表和详情都显示 `failed`，但实际投信仍可开启并完成下一轮。裁剪观察函数会把这个字段写为 `idle`。建议网页通过已有工作状态展示运行阶段，投信是否受理仍由控制面按信箱、Stop 和裁剪规则判定。列表若要显示运行状态，只对当页 Session 批量读取。结束原因仍可从该次封口读取。[公开读取](../../packages/control-plane/src/conversation-reader.ts) · [工作状态的 PG 视图](../../scripts/experiments/minimal-session-storage/session-stop-position.sql) · [输入框](../../packages/web-ui/src/ChatApp.tsx)

**`public.sessions.row_version` 建议连同旧信箱通知依赖一起清理。** 首信等候领取期间，将公开行版本从 1 改成 777，重新请求用户信箱，`viewVersion` 仍是 2，分页用的 `revision` 也相同。数据库却真的多了一条 `input_queue` outbox 通知。Pi 采用信件后，信箱自己的版本继续增长，公开行版本一直是 777。#52 按租户、Session、发件人从 `session_input_queue_versions` 读取队列版本。旧触发器 `input_queue_session_change` 同时响应整行删除和 `pruned_at` 更新；退役时需一起核对这两种通知的消费者，再移除读取视图和列。本次保留 `state`、`row_version` 和该触发器。[新版信箱](../../scripts/experiments/minimal-session-storage/segment-input-api.mjs) · [信箱版本](../../scripts/experiments/minimal-session-storage/session-inputs.sql) · [旧触发器](../../packages/database/src/migrations/161_input_queue_changes.ts)

### v53 的创建、修改、活动与裁剪时间

四列都在 `public.sessions`。在 `c8f1faae` 的隔离 v53 安装上，用真实 Session API、Worker、Projector 和控制观察器走了一遍；模型使用测试服务。在公开行上临时记录每次 UPDATE 和 DELETE，以便发现两次 API 请求之间的写入。

| 对会话 A 的操作 | `created_at` | `updated_at` 和 `last_active_at` | `pruned_at` | A 与后来新建的空会话 B 的侧栏顺序 |
| --- | --- | --- | --- | --- |
| 创建 A，再创建 B | A 的创建时间 | A 的创建时间 | NULL | B、A |
| 给 A 投信，Worker 领取、输出、正常结束，再聊完第二轮 | 原值 | 原值 | NULL | B、A |
| 从 A 手动 Fork，随后给 A 换模型、重绑工作区 | 原值；Fork 有自己的创建时间 | 原值，两项设置已生效 | NULL | B、A |
| 裁剪 A，命令已投影，控制观察器暂被锁住 | 原值 | 原值 | NULL | B、A |
| 放行观察器，A 换到新 Flow | 原值 | 两列一起变为裁剪结算时间 | NULL | A、B |
| 删除整个 A | 两张 Session 表中 A 的行均已删除 | — | 删除前仍为 NULL | A 消失，手动 Fork 仍可读到原回答 |

- **保留 `created_at`。** 它表示这个逻辑会话何时创建，列表和详情都返回它。继承正文的 Fork 有自己的创建时间，原会话裁剪换 Flow 时沿用原时间。[创建入口](../../packages/control-plane/src/control-plane-store.ts) · [网页读取](../../packages/control-plane/src/conversation-reader.ts)
- **建议退役 `updated_at`。** 实测中换模型和工作区修改的是独立 Session 的有效配置，两项操作都未更新公开行。当前列表和详情协议要求返回 `updatedAt`，网页侧栏用的是 `lastActiveAt`。可以在同一次配套变更中移除公开协议字段、读写依赖和实表列。[协议](../../packages/protocol/src/control-plane-api.ts) · [配置写入](../../scripts/experiments/minimal-session-storage/session-defaults.mjs)
- **保留 `last_active_at` 的排序用途，明确哪些操作让会话置顶。** 列表以租户、活动时间倒序、Session ID 倒序走索引并翻页，侧栏直接用它显示相对时间。建议在控制面成功接收一封新的用户聊天输入时更新一次，包括 steer 和 follow-up；相同请求重试沿用原结果。后台 Agent 或计划的来信、输出片段和工具回包可沿用原排序。裁剪是否置顶是独立的产品选择。这是待审方案，当前聊天行为见上表。[分页索引](../../packages/database/src/migrations/182_conversation_activity_page.ts) · [侧栏](../../packages/web-ui/src/ChatApp.tsx)
- **建议迁移可见性判断后退役 `pruned_at`。** 给隔离库的 B 人工填入该字段，B 的两张 Session 行仍存在，但立即从列表消失，读详情返回 404，投信返回 403。正常裁剪由 `pending_prune`、有序历史和控制观察切换 Flow；整会话删除直接移除会话行。历史宽限看 `fork_gc.not_before`，共享引用与适用的 Kafka 保留边界另行核对。退役前应盘点旧库非空行，避免重新暴露隐藏会话；同步迁移导航、投信、工作区等入口的存在性与租户检查，并重建列表的部分索引、处理上一组发现的信箱触发器。[可见性](../../scripts/serving/independent-session/api.mjs) · [整会话删除](../../packages/control-plane/src/conversation-deletion-service.ts) · [历史回收](../../scripts/serving/independent-session/history-collection.mjs)

**与下一组工作区字段的交叉依赖。** 工作区列表也用 Session 的 `last_active_at` 算最近活动。在第二套 v53 实例上，把唯一的会话从工作区 X 迁到原本为空的 Y，详情立即显示 Y，工作区列表却仍报 X 有 1 个会话、Y 有 0 个。该查询按 `public.sessions.workspace_id` 分组，重绑改的是 `pma_segments.sessions.desired_workspace`。因此活动时间也被归到了 X。后续应让工作区列表的计数和最近活动都按同一个有效工作区聚合。[工作区列表](../../packages/control-plane/src/control-plane-store.ts) · [重绑事务](../../scripts/experiments/minimal-session-storage/session-defaults.mjs)

### v53 工作区归属

隔离安装使用提交 `9aa5beb1` 上的 v53 配套入口。会话先在项目 PX 的工作区 X 完成一轮，然后改绑到另一个项目 PY 的工作区 Y，工作目录改为 `/workspace/review`。分别检查一般会话、独立 Fork、待领与运行中工作，以及删除后的读取。这里的 X、Y 都是同一租户内的测试工作区。

| 入口 | 改绑后实际使用的工作区或项目 |
| --- | --- |
| Session 默认配置、详情 | `pma_segments.sessions.desired_workspace` 保存 Y 和新目录。详情返回 PY/Y。公开行仍为 PX/X、`/workspace`。 |
| 本轮执行 | 改绑前的 Turn 仍冻结 X；改绑后的 Turn 冻结 Y、新目录和 PY 的环境版本。首信已登记且尚未被领取，以及 Bash 在途时，改绑均返回 409。真实 Tool host 发出获准调用，资源侧的首次绑定解析器对该调用返回 PY/Y、新目录和新 Turn 的环境版本。测试执行端确认调用并回包，未创建物理 VM。[冻结](../../scripts/experiments/minimal-session-storage/control-turn-admission.sql) · [执行解析](../../packages/sandbox-control/src/granted-workspace-environment.ts) |
| 工作区列表 | 原会话及其新 Fork 的详情均是 Y，列表却计为 X 有 2 个、Y 有 0 个。最近活动也按公开行的工作区聚合。[统计 SQL](../../packages/control-plane/src/control-plane-store.ts) |
| 用户手动 Fork | 选中的是原会话还在 X 时产生的回答；实际复制的是用户点击 Fork 当时的有效默认值 Y。首次回执和原键重试均返回 PX/X、旧目录，打开同一个目标 Session 则返回 PY/Y、新目录。[生成回执](../../packages/control-plane/src/conversation-tree-service.ts) · [复制默认值](../../packages/control-plane/src/segment-history-transactions.ts) |
| 网页文件浏览 | 候选 HTTP 接口的存储后端在本次测试中返回 503。用同一个浏览服务和相同的公开库连接，换成记录请求的文件后端，捕获到目标为 X、根路径为旧目录。将 Y 标记为已删除后，详情显示 Y 已缺失，浏览服务仍请求 X。这里验证的是请求地址，未读取真实用户文件。文件上传、传输和预览也有读取公开工作区或目录的路径，切换时需要两端核对。[浏览服务](../../packages/control-plane/src/workspace-browser-service.ts) · [上传](../../packages/control-plane/src/workspace-upload-service.ts) · [预览](../../packages/control-plane/src/sandbox-preview-gateway.ts) |
| 活跃执行视图 | 同一次 Bash 在 `public.active_execution_scopes` 上的工作区为 Y、项目却为 PX，项目来自会话族根的公开行。本次 Bash 的实际资源解析仍取得 PY。[视图来源](../../scripts/serving/independent-session/execution-scopes.sql) |
| 删除保护与回执 | v53 候选普通工作区的公开 DELETE 返回 501。直接调用候选配置下的控制面存储方法，Y 上有活跃 Turn 时会拒绝删除；Turn 结束后删除成功，回执却称影响 0 个会话。忙碌保护按 Turn 授权查，回执按旧公开行计数。开发机的删除计数也有同类读取。[删除入口](../../packages/control-plane/src/control-plane-store.ts) · [占用查询](../../packages/control-plane/src/resource-admission.ts) |

**没有工作区的会话。** 在另一套 v53 安装中，让已改绑 Y 的父 Agent 通过正式工具创建三个孩子。两个 `context=branch` 的孩子分别请求共享计算和独立计算，两者的默认值和 Turn 授权都指向 Y，工作目录相同；前者沿用父计算身份，后者使用孩子的计算身份。第三个孩子使用 `context=fresh, workspace=null`，它的默认值和 Turn 授权确实为空，但详情显示 PX/X。用 Worker 的目录加载器读取该孩子的冻结授权时，项目订阅也落在 PX。手动 Fork 这个无授权孩子，所得独立根会话仍然没有工作区授权，详情也仍显示 PX/X。历史继承、项目目录归属、工作区文件权限和共享计算各有实际消费者。[子授权](../../packages/subagent-control/src/delegated-workspace-grant.ts) · [登记](../../scripts/experiments/minimal-session-storage/fork-storage.mjs) · [Worker 的目录范围](../../scripts/serving/independent-session/directories.mjs)

**建议的归属和迁移顺序。** 会话现在选了什么，从逻辑 Session 的有效设置读取；某次调用可用什么，从对应 Turn 的冻结授权读取；实际分到了哪台 VM，仍由资源管理器记录。先对齐文件浏览等文件入口、Fork 首次与重试回执、工作区统计、删除计数和执行视图的项目来源。按工作区统计时应支持按租户及工作区索引查询。公开行的 `project_id`、`workspace_id`、`development_environment_id` 各有租户范围外键，旧字段的迁移还涉及新建会话的初始化、授权为空时的展示和目录订阅。物理删列前应把这些约束和调用方迁到明确的归属处，避免长期双写两份配置。[默认值与改绑](../../scripts/experiments/minimal-session-storage/session-defaults.mjs) · [工作区校验](../../packages/control-plane/src/workspace-binding-target.ts)

Skill 的目标安装范围已澄清：Agent 为自己的 Session 安装或卸载。市场提供指定会话和用户全部会话两种选择。前述 PX 项目订阅是 v53 实测的旧行为。先前建议无工作区孩子为了 Skill 继承 PY 的方案已撤回。环境版本、项目外键等剩余读者应分别审查。[Skill 设计与现状](../SKILLS.md#52-session-installations)

目录缺失状态也要对应所检查的工作区和路径；旧路径上的检查结果不能充作新路径的证据。

## v52 已完成的字段清理

此次配套升级物理删除 13 列，并以 `parent_call_flow_id` 记录子 Agent 创建调用的原始 Flow。v52 的 `public.sessions` 有 28 列，`pma_segments.sessions` 有 19 列。来源 Topic、分区、offset 和同一条记录内的 slot 用于网页游标，游标仍校验租户可见范围、逻辑 Session 和当前可写 Flow。原生 Entry 的 slot 是原始 ordinal，中断正文使用保留的 2147483647。点中一批的第 0 项时，同批第 1 项留在分支之外。

| 表 | 已移除的列 | 当前读写方式 |
| --- | --- | --- |
| `public.sessions` | `conversation_parent_session_id`、`conversation_fork_position`、`conversation_fork_turn_id`、`conversation_fork_entry_id` | 手动 Fork 自成一族，读取固定的继承段，网页取消来源标签和跳转。 |
| `pma_segments.sessions` | `title`、`parent_turn_id` | 展示标题取公开 Session。受管孩子用创建调用的来源 Flow、Entry 及工具块定位；来源含糊的旧记录会使升级回滚。 |
| `public.conversation_fork_operations` | `source_turn_id`、`source_entry_id` | 操作身份和结果继续保留，位置用 `source_position`。 |
| `public.conversation_prune_operations` | `anchor_turn_id`、`anchor_entry_id` | 使用 `anchor_position`；升级对有唯一来源证据的旧回执转换位置。 |
| `pma_segments.flow_segments` | `last_entry` | 网页 Fork 固定所选行；branch 固定原请求 cutoff 的源行。`cut_topic`、`cut_partition`、`cut_offset` 和 `through_ordinal` 构成包含式上界，需要原生 ID 的读者由源行解析。 |
| `pma_segments.history_prune_requests` | `address` | 保存一份编码锚点，受理时把解码值传给准备函数。已受理的旧请求可用原键与原载荷重试。 |
| `pma_segments.user_or_agent_messages` | `arrival_position` | Stop 在 Session 锁内从 `position` 取得 `mailThrough`。受理到观察结算之间暂停新的用户投信和调序，Agent 来信仍可排队。 |

升级按旧区间与源坐标核验已有共享 Entry 的可见集合，保留标题、历史、幂等键、操作回执和信箱成员。没有来源证据时不编造坐标。冷加载中断半句时，由子会话的预留编号装入一次。已有的原生编号分配、压缩点和任务恢复信息继续供 Pi 使用。

复现命令为 `run-independent-session-serving-check.mjs <v52-tag> --load --prune-upgrade --flow-history --browser-positions`，通过 `PI_CLOUD_CHECK_QUEUE_UPGRADE_FROM` 指定 v51 镜像。分支故障接手另用 `--load --command-releases --branch-proposal-handoff`，中断正文续聊用 `--load --stream-handoff --stop-after-loss --fork-at-stop`。隔离验收使用真实 PostgreSQL、三副本 Kafka 和 Pi，模型由测试服务提供。

隔离升级中，两个 Entry 同属 offset 101。分支选第 0 项后，查询第 1 项不可见；回收失去引用的来源范围后，第 0 项保留、第 1 项已被删除。活跃 Worker 与无法核实的创建调用分别使迁移回滚到 v51。已发布的旧裁剪在升级后结算一次。真实 Worker 在子任务提议后换机时，孩子继承到原请求 E9；创建孩子的提议 E10 被排除。另一次在原会话删除并回收后，子模型的下一次请求包含一次中断正文。定时发生记录与网页可以定位到同一条已采用输入，计划页的 Stop 只作用于它开启的工作。

### 公开 Session 的两个计数

审查版本为 `48c7784a`。以下通过 v52 配套服务、隔离 PG 和三副本 Kafka 复现，模型使用测试服务。两列都建议删除，需先调整各自的调用方。

**`public.sessions.next_mailbox_position`**。在第一封信到达前把这个字段从 1 改为 777，通过公开 API 连续发两封信，各自开轮并正常封口。两封信的 `user_or_agent_messages.position` 分别是 1、2，两轮的 `turns.mailbox_position` 也是 1、2，公开 Session 上仍是 777。随后从第一条回答裁剪，控制观察函数把它写回 1。再投信时，信的位置是 3，新 Flow 中这一轮的位置是 1。

投信的 INSERT 由信箱表的 identity 分配位置，Stop 在 Session 锁内取该收件箱的最大 `position` 作为 `mailThrough`。开轮时控制面在同一把 Session 锁内，取当前 Flow 最大的轮次位置加一。清理应移除裁剪观察函数中重置为 1 的赋值、读取视图中的旧列，再删除物理列。[投信与 Stop](../../scripts/experiments/minimal-session-storage/segment-inputs.mjs) · [开轮](../../scripts/experiments/minimal-session-storage/control-turn-admission.sql) · [裁剪观察](../../scripts/serving/independent-session/prepared-history-prune.sql)

**`public.sessions.next_event_seq`**。网页打开流时，API 先订阅，再读 PG。在 #52 的读取器里，PG 已覆盖的展示序号取当前 Flow 正文的覆盖值与 `next_event_seq - 1` 中较大的一个。API 会过滤掉它认为已包含在 PG 快照里的流式事件。这个展示序号与网页定位正文的 Kafka 位置分别用于两件事。[正文覆盖范围](../../packages/control-plane/src/visible-message-page.ts) · [会话读取](../../packages/control-plane/src/conversation-reader.ts) · [SSE 拼接](../../packages/runtime-core/src/session-event-stream.ts)

同一条回答仍在流式生成时，PG 正文已覆盖到展示序号 2，打开页面能看到 224 字节的当前草稿。只把隔离库的旧字段设为 100000，API 就把覆盖值算成 99999，新开页面仍显示运行中，当前草稿却消失了。把旧字段复原，新开页面立即看到 416 字节的同一条草稿。原来已经打开的连接持续收到片段，最终完整回答正常落库。100000 是为验证依赖而人为写入的值。

另一次使用网页实际收到的同一个 `Last-Event-ID` 连续重连。旧字段为 1 时服务返回 `stream.resume`，设为 100000 后改发整份快照。保持物理列为 100000，只在隔离库的读取视图中把这一项固定为 1，使比较结果只取正文覆盖值，重连恢复为 `stream.resume`。实验随后还原视图。

Fork 对照中，父会话的展示覆盖值为 78，子会话可以读到继承的回答，自身 Flow 的覆盖值为 0。建议独立 Session 的网页只从当前 Flow 的正文读取展示覆盖值，保留订阅、重连游标和重复片段过滤。移除读取视图和物理列应安排在改好读取器之后。

v53 已复核公开 Session 的 `state` 和 `row_version`。后续字段包括 `pruned_at`、`created_at`、`updated_at` 和 `last_active_at`，再往后是配置与身份。下面的 v51 和 v38 章节保留各自版本的盘点。

## v51 后的 Session 字段复审

已在 v51 新装库核对两张物理表。此次移除 `pma_segments.sessions.retired_flow_fence`。`pending_prune` 只在裁剪受理到控制观察之间指认操作，裁剪成功后清空；已关闭代际在新 Flow 的内部记录中保留。整会话删除移除 Session 行，七天回收队列持有 Flow 标识。

本次也核对了信箱序号：Stop 受理仍从不可变的 `arrival_position` 取得 `mailThrough`，展示次序 `position` 可以调整。两者都属于信箱；按已议的简化方案去掉单独到达序号时，还要一起验证 Stop 受理、投信与调整次序之间的竞态。

| 下一组 | 现存字段和读者 | 待核对 |
| --- | --- | --- |
| 手动 Fork 和子 Agent 的来源 | `public.sessions.conversation_parent_session_id`、`conversation_fork_position` 是手动 Fork 的来源；同表仍有 `conversation_fork_turn_id`、`conversation_fork_entry_id`。子表中的 `parent_session_id`、`parent_call_entry`、`parent_call_seq`、`parent_call_block`、`parent_input_entry`、`parent_call_id` 供委派、导航或原调用定位。目前裁剪受理仍借 `parent_turn_id` 找创建调用的来源 Flow。 | 已核对并行调用、父会话换 Flow 和半句锚点。替换方案见下节，字段仍在 v51 中。 |
| 标题、状态、时间及计数 | 两表都有 `title`；`public.sessions` 保有 `state`、`next_event_seq`、`row_version`、`next_mailbox_position`、`created_at`、`updated_at`、`last_active_at`、`pruned_at`。导航会读公开标题和 Agent 名字。 | 分别列出设置、列表、删除、信箱和旧调用方，验证同一动作只有一个权威写入处。 |
| 默认配置和身份 | 产品表中的模型、工作区、目录及创建人字段，与 `pma_segments.sessions.desired_model`、`desired_workspace`、`owner_user_id` 一起存在。`flow_id` 负责当前可写历史；`family_id`、`agent_name`、`context_mode` 描述 Agent；`agent_mail_paused` 控制来信唤醒。 | v49 已使展示和开轮使用统一的默认设置，接着区分仍有物理外键或授权用途的列与旧副本。 |


### 子会话的 parent_turn_id

v51 子会话行记录发起 `subagent` 调用的父 Turn。孩子自身可以经历多轮执行。`parent_session_id` 给出父会话；`parent_call_entry` 指向含创建调用的助手条目，`parent_call_block` 和 `parent_call_id` 区分该条目里的并行调用。`parent_input_entry` 则指向网页挂载孩子的已采用输入。正式委派入口为 `branch` 和 `fresh` 都校验创建调用，并在登记事务里已读到其来源 Flow 和消息行。[登记](../../scripts/experiments/minimal-session-storage/fork-storage.mjs) · [导航](../../packages/control-plane/src/placed-input-navigation.ts)

最重要的读取发生在裁剪受理时。`prepare_history_prune` 用父 Turn 取得来源 Flow 和轮次位置，再比对调用条目与保留段的范围及批内截止位置。整会话删除使用父子关系递归枚举子树。网页导航分支响应也从此列填充 `forkedFromTurnId`；返回父输入已优先使用 `parentPosition`，组件还有按 Turn 和 Entry 跳转的回退。安装库的 `flow_session_tips` 视图投出了该列，`detach_message_window` 仍有旧分支引用它。移除时还需改正按父 Turn 查孩子的目录发布验收。[裁剪](../../scripts/serving/independent-session/prepared-history-prune.sql) · [导航响应](../../packages/control-plane/src/conversation-tree-service.ts) · [网页](../../packages/web-ui/src/ConversationTreeNavigator.tsx)

对照使用 `16b6bfe9` 的隔离 PostgreSQL 安装、人工构造的 Pi 历史、实际裁剪投影与观察函数和公开历史读取器；分区顺序由测试驱动。父会话 A 先创建 Keep，随后在另一 Turn 中途故障接手，在此前保存的半句之后，一条助手消息并行创建 C（branch）和 D（fresh）。C 再创建 Z，从 Z 手动 Fork 出 G。第一次保留到父亲的完整回答，第二次从新的可写 Flow 裁回原 Flow 的半句。两次之间运行了测试库的 GC 批处理。

| 子会话来源和裁剪查询 | 第一次应保留所有孩子 | 第二次应移除 C、D、Z |
| --- | --- | --- |
| v51 原样 | 移除 0 个 | 移除 3 个，A、Keep、G 存在 |
| 只把父 Turn 置空，沿用 v51 查询 | 误删 4 个受管子孙 | 未继续 |
| 改用创建调用的来源 Flow 和原始消息行 | 移除 0 个 | 移除 3 个，导航和独立 Fork 正常 |
| 用现有调用字段在保留段中匹配实际消息 | 移除 0 个 | 移除 3 个，导航和独立 Fork 正常 |

已同意以 `parent_call_flow_id` 替换 `parent_turn_id`，v51 仍使用旧列。沿用现有的来源 Flow 与 Entry 唯一索引即可读取原行的 `ordinal`，同一消息内的工具块序号仍由 `parent_call_block` 表示。零新增列的方案在本次对照也成立，但要在候选来源段中找出创建调用；本次没有测量大规模耗时。

迁移宜先用旧 Turn 找到原 Flow，再核验并行调用的块和调用 ID。当前表允许缺少调用锚点。在同一隔离库中有意清空 C、D 的 `parent_call_entry` 并保留父 Turn 后，v51 第二次裁剪实际移除 0 个，C、D、Z 都被留下。迁移前应盘点真实数据，只回填能唯一还原的调用；这项试验没有盘点生产库。

### 手动 Fork 的来源和会话标题

从 A 的一条回答 B 手动 Fork 出 G，G 的 `public.sessions.conversation_parent_session_id` 保存 A，`conversation_fork_position` 保存点击 B 时的位置。新建 Fork 的 `conversation_fork_turn_id`、`conversation_fork_entry_id` 均为 NULL。G 自成一族，执行表中的 `family_id=G`，`parent_session_id` 为空。删除 A 后，G 的历史仍按自己的 Flow 和共享段读取；详情仍给出来源 A 的 ID，来源标题变为 NULL，网页可以显示「分叉来源已删除」。[登记](../../packages/control-plane/src/conversation-tree-service.ts) · [历史元数据](../../packages/control-plane/src/segment-history-transactions.ts) · [详情](../../packages/control-plane/src/conversation-reader.ts)

v51 的隔离 PG 对照从两条回答 B、D 分别建了手动 Fork，然后让 A 裁回 B。两条原始来源位置都带旧窗口标识，访问 A 均返回 404。保留消息的物理来源和坐标，只替换为 A 当前窗口再走正式可见性检查，B 返回 200 并定位到原回答，D 仍返回 404。当前网页在原锚点返回 404 时打开来源会话的默认页面。本次审查后已确定，手动 Fork 只保留独立续聊的产品语义，来源跳转和来源标签可随实现清理。普通分页仍应校验窗口版本。此对照使用公开历史 API、测试驱动的有序投影和人工构造的 Pi 正文。[位置检查](../../packages/control-plane/src/visible-message-page.ts) · [网页来源跳转](../../packages/web-ui/src/ChatApp.tsx)

按已定语义，`public.sessions` 的四个手动 Fork 来源字段均可列入清理，v51 仍有这些列。续聊时从 `pma_segments.sessions.flow_id` 取得当前可写 Flow，再按同租户的 `flow_segments.destination_flow` 和 `segment_no` 读继承段。网页手动 Fork 的最后一段用 `source_flow`、`through_seq`、`through_ordinal` 定位普通回答；中断回答用同一来源 Flow 的 `cut_topic`、`cut_partition`、`cut_offset` 找中断正文。若用户从 H 的祖先消息分叉，最后一段指向实际存放该消息的 Flow。后续裁剪会让 Session 指向另一份继承范围。[继承段写入](../../scripts/experiments/minimal-session-storage/message-positions.sql)。现有升级只转换能匹配的原 Turn 和原消息。旧坐标两列可以列入移除清单，但详情 SQL 仍 SELECT 它们。在隔离库中，单独从读取视图隐藏两列后，读取新建 Fork 的详情也返回 HTTP 500。实施时需一起调整读取视图、详情及 Fork 查询、两套坐标的校验约束和旧记录迁移。[现有迁移](../../scripts/serving/independent-session/migrate.mjs)

两张表的标题也做了对照。在同一 Fork 两行中写入不同标题后，公开详情和导航分支均显示 `public.sessions.title`。建议保留该列，清理 `pma_segments.sessions.title` 及 `flow_session_tips` 的相应投影。`agent_name` 仍供 Agent 寻址及子节点显示。子表的 `parent_call_seq`、`parent_call_entry`、`parent_call_block` 参与子节点分页，`parent_input_entry` 决定孩子挂在哪封已采用输入下。本次在候选服务中查到 `parent_call_id` 的登记写入，未找到按该列读取的正常业务路径；回填已同意的来源 Flow 时仍可用它核验原调用。[导航分页](../../packages/control-plane/src/placed-input-navigation.ts) · [Agent 寻址](../../scripts/experiments/minimal-session-storage/segment-inputs.mjs)

### branch 子 Agent 的继承截止位置

Pi Durable 1.0.0 在准备模型请求时固定 `cutoff`（Entry ID），按该上限组装模型对话。#52 的 `beforeRequest` 另取这时已发布的 Pi 提交号；模型给出 `subagent` 调用后，Worker 按调用 ID 将这两个数带入意图。创建孩子时，`pin_request_prefix` 在父会话的可见段中查原条目，将 Entry 上限与发表上限写进继承段。父 Worker 在提议与执行意图之间崩溃时，接手者按原提议所属的 generation task 找到 PG 中的原请求 checkpoint，用其 `cutoff` 和所在提交号恢复两个数。[请求钩子](../../packages/sandbox-supervisor/src/durable/agent-session.ts) · [接手查询](../../scripts/experiments/minimal-session-storage/open-segment-native.mjs) · [固定继承段](../../scripts/experiments/minimal-session-storage/message-positions.sql)

在隔离的三副本 Kafka、PostgreSQL 和 v51 服务镜像中，用真实 Worker/Pi 和模拟模型核对了原始 Kafka 记录、PG 继承段、父请求和子请求的输入。下表的位置为各自父会话分区的 `(offset, 批内序号)`，只列请求锚点的源坐标。各次测试使用独立的数据库和 Topic。

| 场景 | 请求锚点 | 当前继承段的 `through_seq` | 创建孩子的助手提议 offset | 获准意图 offset |
| --- | --- | ---: | ---: | ---: |
| 第一轮正常派生 | E9，系统条目，(4, 0) | 6 | 6 | 8 |
| 第一轮提议已落库、意图未发时终止 Worker，换机派生 | E9，系统条目，(4, 0) | 5 | 6 | 9 |
| 父会话已有一轮历史，下一轮正常派生 | E12，用户输入，(9, 0) | 12 | 13 | 15 |

三例按锚点源坐标截取的 Entry 集合都与现行继承段一致。子模型收到了父输入和自己的任务，创建自己的工具调用未进入请求。第一例的第 6 批只有文档状态变化；第二例恢复出的原请求 checkpoint 位于第 5 批。因此相同正文不代表正常和接手两条路径取到的发表上限总是相等。现行 branch 在这些例子里得到的 `cut_offset` 均为空，登记时可从已投影的来源行解析坐标。系统条目可以是内部请求锚点，网页手动 Fork 仍须检查可见性和所选回答资格。[子任务意图](../../scripts/experiments/minimal-session-storage/segment-worker-tools.mjs) · [现有真实接手验收](https://github.com/cookerpapa/pi-managed-agents/blob/1a3ec83e/scripts/experiments/minimal-session-storage/check-command-releases.mjs)

另在 v51 隔离库与原生 MemoryStorage 做了低层存储对照。预先分配 ID，依次发布 E40（offset 100）、E50（101）、E39（102），在此时读取 Entry 上限为 40 的快照，然后发布 E38（103）。Pi 存储在请求时读到 39、40，v51 子会话冷加载也读到 39、40。只按 E40 的 (100, 0) 截取会漏掉 39；只按 (102, 0) 截取会多出 50；按 (102, 0) 再限制 `entry_id <= 40` 得到正确集合。这个顺序由测试直接构造。另用原生公开的 `Session.commit` 与 `tx.appendEntry` 并发写入 66 条 Entry，后一个提交等待前一个完成，Entry ID 与追加顺序一致。[既有预留 ID 回归](../../scripts/experiments/minimal-session-storage/segment-fork.integration.spec.mjs)

#52 的新正文经过固定版 Pi 的公开追加接口。Pi Durable 1.0.0 的 `Session.commitWith` 将整个提交回调放进该 Session 的串行队列，`tx.appendEntry` 在回调内从 `MemoryStorage.mintId()` 递增取号并将条目加入本批。Worker 等原批次发布成功再应用写入。额外对照中，第一笔提交的 Entry 2、3 在等待存储确认，第二笔回调一直等到放行才开始并分到 4。故障接手恢复原生分配进度，Fork 冷启动把继承条目装入内存并只发布本地初始化所需的非 Entry 写入。前述低层注入绕过正常追加，在本次原型中不作为保留第二个截止字段的依据。[Worker 写入和恢复](../../scripts/experiments/minimal-session-storage/open-segment-native.mjs) · [恢复编号](../../packages/pi-session-postgres/src/durable/sealed-family.ts)

审查结论已修订。统一地址改造以每个来源 Flow 的一个包含式截止点为目标，将 `flow_segments.last_entry` 列入移除清单。手动 Fork 用点击的历史行；branch 委派用原模型请求的 `cutoff` 条目所在行。父请求的截止可能是内部系统条目。按这个位置截取已接纳的正文，同批顺序取自记录内序号，后来的工具提议自然落在范围之外。普通续聊和故障接手都从原请求找回同一个截止条目。v51 仍将 `last_entry` 用在冷读、热缓存裁切、裁剪和 GC 的范围判断中；这些读者要随地址切换，半句在子会话中预留的编号和 Pi 自身的对象分配进度另有用途。

### v51 两张表的完整字段清单

下表来自隔离新装库。清理建议限于上述已核对路径，其余组留作后续审查。

| 分工 | `public.sessions`（32 列） | `pma_segments.sessions`（20 列） |
| --- | --- | --- |
| 身份、项目与历史 | `id`、`tenant_id`、`project_id`、`session_kind`、`pi_session_id`、`pi_conversation_id`、`created_by_user_id`、`agent_revision_id` | `id`、`tenant_id`、`flow_id`、`owner_user_id` |
| 手动 Fork 和子 Agent | `conversation_parent_session_id`、`conversation_fork_position`、`conversation_fork_turn_id`、`conversation_fork_entry_id` | `family_id`、`parent_session_id`、`agent_name`、`creation_hash`、`context_mode`、`parent_turn_id`、`parent_call_entry`、`parent_call_seq`、`parent_call_block`、`parent_call_id`、`parent_input_entry` |
| 展示名称 | `title` | `title` |
| 状态、计数与时间 | `state`、`next_event_seq`、`row_version`、`next_mailbox_position`、`pruned_at`、`created_at`、`updated_at`、`last_active_at` | `agent_mail_paused`、`pending_prune` |
| 配置与工作区 | `workspace_id`、`desired_model_profile_id`、`desired_thinking_level`、`desired_service_tier`、`execution_mode`、`working_directory`、`sandbox_profile_key`、`development_environment_id`、`compute_session_id`、`tool_capabilities`、`workspace_directory_missing` | `desired_model`、`desired_workspace` |

## v38 安装快照

v42 的变更见 [托管执行决策](../adr/0393-managed-execution-only.md)。原计划改名的 execution_target_bindings 随设备执行一同移除。以下是一份 v38 安装快照。后续 v39 在同一分支实施了 Session/Flow 字段改名及网页消息位置、导航、Fork 和裁剪；当前入口与验收命令见[切换计划](independent-session-cutover-plan-20261128.zh.md#v39-的消息位置与分支)。下表保留审查时的实际列名。

审查基线为集成分支 `6470651f`。在两套独立的空 PostgreSQL 上运行正式 v38 安装器，读取安装后的系统目录、函数体、外键、触发器和角色权限，并调用候选版网页读取器与正文追加函数。以下结果针对新装候选库；生产实例与生产数据未参与。本次审查没有修改运行代码、DDL 或发布配置。[安装入口](../../scripts/serving/independent-session/migrate.mjs) · [集成计划](independent-session-cutover-plan-20261128.zh.md) · [Issue #52](https://github.com/cookerpapa/pi-managed-agents/issues/52)

| PG schema | 实表 | 实表字段数 | 视图 | 用途 |
| --- | ---: | ---: | ---: | --- |
| `pma_segments` | 17 | 202 | 7 | Session、分支、历史、信箱、Turn、控制侧观察与回收 |
| `pma_session_reads` | 0 | 0 | 2 | 面向读取服务的 Session 元数据和工具授权视图 |
| `public` | 92 | 1091 | 14 | 平台公共业务、资源、模型、凭据，以及旧运行时关系 |

本次候选安装的三个 schema 同属一个数据库。历史写入连接先搜索 `pma_segments`，会话 API 的读取连接先搜索 `pma_session_reads`、再搜索 `pma_segments`，最后都能解析到 `public`。例如 `pma_session_reads.sessions` 展开的是 `public.sessions`，而写入连接下的 `sessions` 是另一张实表。排查 SQL 时要先核对它用哪条连接。[连接配置](../../scripts/serving/independent-session/config.mjs)

## v48 执行视图和模型断流

独立安装中 `public.active_execution_scopes` 只公开 `turn_id` 这一项工作身份，`public.subagent_supervisor_requests` 已移除。新装及排空升级使用 RESTRICT，保留活动范围的 Session、租户、工作区、租约、代际和资源授权检查。独立 Worker、共享的退役检查器和资源执行适配器按受信的安装布局读取身份。family 布局原有的两种不同身份继续分别校验。v47 升级验收先让旧 Worker 在线并确认拒绝升级，再排空并确认保留列的列级读取授权。子 Agent 的创建、回信、目录换版和接手通过原命令执行器验收。[视图](../../scripts/serving/independent-session/execution-scopes.sql) · [安装与升级](../../scripts/serving/independent-session/migrate.mjs)

在同一个仍然存活的 Worker 上，测试模型先发出「今天是个好」。网页订阅确实看到文字后，只断开上游响应流。模型收到两次请求，第二次的 input 与第一次相同，开头的半句话没有回送给模型，也没有用 previous_response_id 续接那段输出。PG 中这次运行的第 8 批第 0 项是 stopReason=error 的助手条目，第 11 批第 0 项是 stopReason=stop 的另一条助手回答。二者分别使用原生 ID 10、11；整轮一份租约、一个 completed 封口。刷新页面也能看到错误条目中的半句话。这里的原生 stopReason=stop 是模型成功结束此次输出。批号是该次实验的观测值。在原生 Harness 的 openai-codex、deepseek 两条适配路径也分别核对了重试请求及两个助手条目的身份。[网络中断验收](../../scripts/experiments/minimal-session-storage/check-model-stream-retry.mjs) · [原生请求对照](../../packages/sandbox-supervisor/test/model-response-harness.test.ts)

## 12 月 5 日 v47 隔离复核

用提交 `9cc35bf5` 的服务镜像、新建 PG 和三副本 Kafka 验证了以下三项。模型使用测试上游。

- **旧的子 Agent 监督请求表。** 新装库里 `public.subagent_supervisor_requests` 有零行，禁写约束已验证；查询系统目录得到零个外部引用该表的外键和零个依赖它的视图规则。在启动服务前实际执行 `DROP TABLE public.subagent_supervisor_requests RESTRICT`，随后复跑安装器、启动独立服务，让父 Agent 创建一个继承上下文的孩子。子 Agent 用 `send_message` 投递报告，两次工具调用各产生一份正式结果，父信箱把报告结算为 `placed`，子会话详情可读。表始终缺席，PG 日志里针对该表的缺表错误为零。此证据覆盖独立 Session 服务；共享代码中的旧监督通道仍直接读写该表。[独立服务入口](../../scripts/serving/independent-session/subagents.mjs) · [旧监督通道](../../packages/subagent-control/src/postgres-subagent-supervisor-channel.ts)
- **正文重放。** 从该会话选取一条正式助手记录，按原租户、Flow、提交序号、批内序号和来源位置再次调用 `append_flow_entries`。逻辑行数为一，`ctid` 发生变化。保持这些坐标不变，只替换传入的回答正文，PG 返回 `PZ002`。两笔探针都在隔离事务内回滚。第二例为人为冲突，未观察到正常 Kafka 重放改变正文。[投影 SQL](../../scripts/experiments/minimal-session-storage/flow-projection.sql)
- **会话配置已有可见分歧。** 通过公开 API 在空闲会话切换模型、将工作区从 A 重绑到 B，再投信开轮。公共会话行的模型配置 ID 和 Workspace 与独立会话行的值均不同。新 Turn 冻结了新模型和 B，模型选择接口也返回新模型；同一会话的详情接口仍返回 A。这更新了 v38 初查中“尚未观察到分歧”的结论。[默认配置写入](../../scripts/experiments/minimal-session-storage/session-defaults.mjs) · [建轮快照](../../scripts/experiments/minimal-session-storage/control-turn-admission.sql) · [详情读取](../../packages/control-plane/src/conversation-reader.ts)

## v42 复核结果

正式安装迁移 238、独立会话安装版本 42。全新安装和从 v40 升级后的 PG 系统目录都确认，设备两表、Turn 的设备快照列、设备专属触发器函数、此前禁写的五张旧表以及 `prefix_finish` 已移除。隔离升级先保留一个 Android 登记，验证迁移退出时版本仍为 40，旧表及登记仍在。退役该测试登记后重试成功，已接收的 Session 输入得到保留。历史设备截图沿用会话附件，既有计量服务区间继续留作账务记录。

浏览器导航、按位置 Fork、裁剪与共享分支读取在配套服务镜像通过。真实 Cube Guest 完成 write、edit、read、bash 的 HTTPS 回包，Stop 命中原 Guest；另一组验证中，执行侧延迟接单时同分区的另一会话正常封口，Worker 失联后的未知操作只派发一次。BoxLite 通过托管部署配置检查，本轮未重新启动 BoxLite VM。

## 12 月 4 日复核 Stop

基线为 v42 提交 `64abc622`。下面是隔离 PG、三副本 Kafka、配套 Session API、Projector 和 Worker 镜像的观测，模型使用测试上游。一次测试中的 offset 只与该分区内的记录比较。

| 人为控制的时机 | 公开 API 和最终 PG 结果 |
| --- | --- |
| A 的 `work_finished(turn.completed)` 已在 Kafka offset 7。用 `LOCK TABLE pma_segments.messages IN SHARE MODE` 暂缓投影。给会话投一封用户 follow-up 和一封 Agent follow-up，随后用两个不同请求键同时点 Stop。 | 两次获准点击共用一个操作 ID，API 返回 pending，PG 将 Turn 标为 cancel_requested，并暂停 Agent 信。放开投影后，唯一生效封口仍是 offset 7 的 completed，Turn 也是 completed。用户信却成了 withdrawn 并出现在退回接口，Agent 信成了 held。会话的暂停标志仍为真，此后新投的 Agent 信也会暂挂。 |
| 只挡住 `pma_segments.control_seal_positions` 的结算，让正常封口先对 PG 可见。此时 Turn 仍是 running，再投 follow-up、点 Stop。 | 返回 HTTP 409。Turn 上没有 Stop 回执，信继续 pending。放开控制观察后，该信开启下一 Turn；再次对旧 Turn 点 Stop 仍返回 409，下一 Turn 继续运行。对正在运行的新 Turn 点 Stop，最终得到 cancelled。 |
| 将 Worker 卡在正常结束记录已构造、尚未写入 Kafka 的位置。投 follow-up，收到 Stop 的 HTTP 202，再放行原来的正常结束记录。 | Stop 回执当时已提交，PG 尚无封口。随后会话仍以 completed 封口，用户信被退回。当前分区没有 Stop 记录，无法用一个 Stop offset 重建本次点击与正常结束的顺序。 |
| A 已流出 32 字节后终止进程。故障封口已投影，控制侧尚未释放租约时点 Stop，再启动 B。 | B 接手同一个 Turn 并以 cancelled 收尾。网页刷新只显示一份中断文字。该项可以用服务验收入口的 `--load --stream-handoff --stop-after-loss --stop-before-control` 重跑。 |

对于前两行，相同的用户意图和相同的执行先后，仅改变点击时 PG 能看到的历史，就改变了后续消息的命运。第三行还说明，API 先接受 Stop 也不足以保证用户侧报告已停止。这两个结果都违背[已定的工作级 Stop 语义](../adr/0391-session-mail-adoption-and-work-scoped-stop.md#停止当前工作)。

原因可以在三处直接对应。Session API 在同步事务中锁住目标 Session 和 Turn，读取已投影封口，将请求回执和不可变的信箱到达上界写入 Turn。PG 通知经调度器定向送到持有该租约的 Worker，Worker 触发 Pi 中断。Projector 按 Worker 的结束记录追加有效封口，控制观察器按封口结果结算 Turn；收信触发器却会因 Turn 的旧状态为 `cancel_requested` 而执行退信，即使新状态为 `completed`。PG 中持续前进的观察游标无法给一条从未进入有序日志的 Stop 排序。[请求入口](../../scripts/experiments/minimal-session-storage/segment-inputs.mjs) · [封口投影](../../scripts/experiments/minimal-session-storage/flow-seal.mjs) · [控制结算](../../scripts/experiments/minimal-session-storage/seal-settlement.sql) · [信箱触发器](../../scripts/experiments/minimal-session-storage/session-mail-boundaries.sql)

| 现有字段或证据 | 审查意见 |
| --- | --- |
| `turns.stop_request` 和其中的 `mailThrough` | 保住原目标、同一次有效点击的操作 ID、重试回执和信箱截止。采用、退回与暂挂以控制观察的同一次有效 Stop 裁决为准。首次固定的截止按到达编号计算，用户上下移动草稿只改投递位置。 |
| `turns.stop_on_resume` | 目前 queued 同时表示等待接手。该标志让 B 在领回 T17 时带着停止信号启动。须先验证从持久的 Stop 事实和待发布命令能挡住同一工作的提前续跑，才可删列。 |
| `sessions.agent_mail_paused`、信箱的 `held` 和 `control_seal_positions.through_offset` | 暂挂是跨 Turn 的 Session 行为。观察进度和信件处置应在同一笔同步控制事务推进。旧点击遇到已正常结束的工作时，不得暂停 Session 或操作后续待发信。 |

信箱已有按 Session 和到达编号降序的索引，可复用来取得退信上界。本次没有测量 Stop 吞吐。Stop 回执的 `targetRunId` 与 `turnId` 当前取同一个值。`gracePeriodMs` 在独立入口保存并参与同 key 重试校验，所审路径中的故障接手由租约到期触发；不能用该字段推断 Guest 已经停止。

实施顺序应先确立同一 Session 分区内的 Stop 事实和稳定命令身份，再将控制侧的生效判断和信箱结算接入已有的范围观察。分别验收 Stop 在正常结束前后、故障交接前后、同命令在不同 offset 重现、Stop 后迟到的普通输出，以及聊天 Stop 后已放行的沙箱进程可以继续运行。原工具的显式取消单独验收。[12 月 4 日实施方案](independent-session-cutover-plan-20261128.zh.md#12-月-4-日-stop-实施与验收)取代 v42 的聊天自动取消期望。用户可见输出截止使用有效 Stop 的 Kafka 位置，退信范围使用 `mailThrough`。旧的 `--terminal-order --with-stop` 脚本还引用 v39 之前的列名，并期待迟到的 Stop 覆盖已先进入 Kafka 的正常结束，不能作为新语义的通过依据。

## 优先评审的发现

### v40 复核与退役顺序

用 v40 正式安装器在隔离 PostgreSQL 新建库。下列五张 `public` 表各有一个已验证的 `CHECK(false)`。查询 `pg_rewrite`、`pg_depend` 与 `pg_constraint` 得到以下直接依赖。

| 旧表 | 直接读取它的视图 | 指向它的外键来源 |
| --- | --- | --- |
| `runs` | `conversation_turns`、`subagent_executions` | 无 |
| `subagent_conversations` | `subagent_executions` | 本表的父节点、`subagent_supervisor_requests` |
| `run_transitions`、`turn_control_requests`、`session_terminal_events` | 无 | 无 |

五表都列入 #52 退役计划。还须核对应用 SQL、动态 SQL 和运维读取器；PG 的直接依赖清单不能覆盖这些调用。先落实[资源与设备的派发边界](../adr/0381-tool-driven-elastic-retention.md#52-decision-after-the-v40-schema-review)，再迁移仍有业务用途的旧名，例如 `execution_target_bindings.run_id` 指向当前 Turn。迁移旧读取器、解除外键依赖后，以 `DROP … RESTRICT` 分别验证新装与升级。

`pma_segments.prefix_finish(uuid,uuid,uuid,uuid,text)` 在 v40 系统目录中为 SQL 函数，返回 `SETOF uuid`。测试在空库直接调用，得到 `42703: column "projection_tools" does not exist`。旧函数原来在投影收尾时检查待结工具、更新 Run 并清理恢复字段。当前控制侧[按有序封口结算](../../scripts/experiments/minimal-session-storage/seal-settlement.sql)。退役项包括候选库中的函数和令它出现在候选安装中的步骤；历史实验的调用单独核对。

### v38 初查

集成分支已验证 Pi 在整批工具结束后采用 steer，独立 Session 的共享执行适配器使用一个 Turn ID。Skill 换 Worker 后沿用原请求的选版。MCP 的新调用按用户当前连接执行，在途调用接手后可返回结果未知。GitHub 的 #52 正文还保留早期版本的实验描述。本次以提交、实际安装和调用者核对新版状态。[最近的换机验收](independent-session-cutover-plan-20261128.zh.md#单个-turn-标识与故障接手)

| 顺序 | 实际路径和证据 | 建议及验收边界 |
| --- | --- | --- |
| 1 | **网页仍拿调度编号定位正文。** 在干净库里创建一个 Session/Flow 后，直接调用实际分页和左侧导航读取器，两者分别报 `42703: column tail.run_id does not exist`、`42703: column m.run_id does not exist`。即使会话还没有一条正文也能复现。 | 统一分页、导航、跳转的消息位置。先确认 Session 可见的 Flow 段，再在段内定位普通消息或封口冻结文字。跨页 Bash 结果按调用标识配回原调用。勿为修复查询在正文上恢复 Turn 字段。[分页](../../packages/control-plane/src/visible-message-page.ts) · [导航](../../packages/control-plane/src/placed-input-navigation.ts) |
| 2 | **网页 Fork 仍要求 Turn 和原生 Entry。** API 把 `request.turnId` 和 `entryId` 传给 `fork_web_window`。实际安装的 `pin_message_fork` 用 `turns`、相邻轮次的封口和 `mailbox_position` 寻找来源，网页条件还要求该 Turn 为 completed、该行为 assistant。Stop 冻结的 `pma.interrupted-text` 行按约束没有原生 `entry_id`。 | 控制侧保留源 Session 已正常结束或已 Stop 的资格校验。历史库应能单独表达“从这个可见位置分叉”，包括半句的来源位置。把刷新、点半句 Fork、删掉原会话后再打开 Fork 做成同一组验收。这里是根据实际 API 和已安装 SQL 确认的限制，本次没有点浏览器按钮。[Fork 和裁剪入口](../../packages/control-plane/src/segment-history-transactions.ts) · [Fork SQL](../../scripts/experiments/minimal-session-storage/fork-pin.sql) · [记录形状](../../scripts/experiments/minimal-session-storage/catalog-history.sql) |
| 3 | **Turn 仍携带输入正文。** 领取首信时 `mailbox-claims.mjs` 会把 `m.body`、`m.uploads` 复制进 `turns.initial_input`、`input_uploads`。表里另有 `input_text`、`root_input_receipts`、`root_human_inputs`、`root_input_seq`。后三列来自早期根信箱实现；旧查询和已解绑的附件触发器函数仍引用它们。当下的正式已读结算读消息历史和信箱。 | 先逐个替换领取、撤回、附件引用和接手时对首信副本的依赖，核对后再删。控制层需要稳定的开轮信 ID、模型与环境快照；需要正文的调用者可以用这封信的 ID 读取。普通待发信的 `turn_id` 可以为空，领取或预留后绑定是现有协议的一部分。[实际领取 SQL](https://github.com/cookerpapa/pi-managed-agents/blob/4bf13db1/scripts/experiments/minimal-session-storage/mailbox-claims.mjs) · [撤回和换首信](../../scripts/experiments/minimal-session-storage/segment-inputs.mjs) · [已读结算](../../scripts/experiments/minimal-session-storage/seal-settlement.sql) |
| 4 | **裁剪和 Stop 还各有一条同步 PG 控制路径。** 裁剪直接调用 `detach_message_window`，切换可写 Flow、记录编辑并排队 GC。GC 检查七天期限、共享引用与现有交付条件，服务入口没有取 Kafka 的最早可读位置。Stop 会在 API 事务中写 `turns.stop_request/stop_on_resume`，固定首个命令的回执和信箱到达边界。该回执还把同一 UUID 同时记成 `targetRunId` 和 `turnId`。封口与已读的范围观察已经接通，Stop 命令本身尚未全程按该顺序裁决。 | 裁剪提交到对应 Session 分区，保留命令所在的 topic/分区/offset 作为可观察证据。下界等于命令位置时继续保留，越过后才有资格回收。Stop 验证同一工作只产生一次效果、晚于正常封口的旧命令不会停止新工作。保留控制侧的观察游标与事务解锁职责。[GC 入口](../../scripts/serving/independent-session/history-collection.mjs) · [裁剪与物理回收](../../scripts/experiments/minimal-session-storage/fork-maintenance.sql) · [Stop 合同](../adr/0391-session-mail-adoption-and-work-scoped-stop.md) |
| 5 | **安装器仍建旧实体和函数。** `public.runs`、`run_transitions`、`subagent_conversations`、`turn_control_requests`、`session_terminal_events` 均为实表，有已验证的 `CHECK(false)`，无法接受新行。`public.active_execution_scopes` 同时把同一个 `t.id` 返回成 `run_id` 和 `turn_id`。另外，新装库中仍能调用旧的 `pma_segments.prefix_finish`；实际调用立即报 `42703`，引用了已删除的 `projection_tools`。当前历史投影调用的是 `project_flow_frames`。 | 将旧入口、实际调用者和安装、升级 SQL 一起收口。不能按列名全删，例如 `execution_target_bindings.run_id`、`session_schedules.last_run_id` 的外键现在明确指向有效的 `pma_segments.turns`。迁移对应调用者和约束后才能去掉旧名。对公开旧表还要核对公共库视图和其他角色。[物理外键及禁写约束](../../scripts/serving/independent-session/turn-references.sql) · [资源视图](../../scripts/serving/independent-session/execution-scopes.sql) · [历史写入选择](../../scripts/experiments/minimal-session-storage/ready-projection.mjs) |
| 6 | **正文追加仍有重复数据写入代价。** 对一条完全相同的助手记录，两次单独提交同一个 `append_flow_entries` 调用，逻辑行数仍为 1，但 PostgreSQL 的 `ctid` 从 `(0,1)` 变为 `(0,2)`，事务号也变了。原因是冲突分支比对多个字段后做 `UPDATE ordinal=excluded.ordinal`。实表有 33 个索引，31 个带条件。 | 将重复语义单列评审。若只需按唯一坐标吸收重放，可验证 `DO NOTHING`；若要区分同坐标异内容，可验证仅在冲突时读取。约束变化前先做换主、故障重放和冲突数据对照。索引个数不能换算为每条消息更新的索引数；本次没有测它们的吞吐成本。[追加 SQL](../../scripts/experiments/minimal-session-storage/flow-projection.sql) |

## 容易从表名误判的地方

- `pma_segments.messages` 的外键是 `(tenant_id, pi_session_id) → flows(tenant_id, flow_id)`。`turns.session_id` 同样指向物理 Flow，`user_or_agent_messages.session_id` 才直接指向逻辑 Session。网页会话裁剪换 Flow 时，其 Session ID 保持不变。两个字段同名却指向不同对象，很容易让读者写错 JOIN。建议在迁移读取路径时一并明确命名。
- `public.sessions` 和 `pma_segments.sessions` 都有当前消费者。前者用于平台会话、项目、工作区等元数据；后者持有可写 Flow、Agent 家族和模型/工作区默认配置。初始化会把公共会话配置转成后者的快照，模型变更和工作区重绑各有读写入口。需要按“默认模型、当前目录、会话标题”分别确认唯一写入方，再决定是否合表。未在这次审查中观察到同一会话的值已实际分歧。[配置读写](../../scripts/experiments/minimal-session-storage/session-defaults.mjs)
- 新装库里没有 `pma_segments.runs`、`ready_agent_sessions`、`native_inbox_payloads`、`public.run_skill_catalogs`，历史库的 Turn 已去掉 `projection_tools`、`history_head`、`native_work_handoff` 和可覆盖的 `output_first_*`。专用投影角色直接 SELECT `turns` 或 `public.session_leases`，两次都由 PG 以 `42501` 拒绝。这里证明的是投影连接的权限；同一 Projector 服务进程还为管理和调度打开其他连接。[角色安装](../../scripts/serving/independent-session/migrate.mjs) · [连接与服务装配](../../scripts/serving/independent-session/projector.mjs)
- 即使不查租约表，JS 批处理仍用 `s.turnId` 取内存视图、比对 `writerId` 来判断是否走批处理；正式代际准入使用逻辑 Session 的 fencing、历史封口和已退役 Flow 的代际下界。因此“PG 已禁止投影读 Turn”和“整个 Projector 已去掉 Turn 概念”是两项不同的验收。[代际准入与批处理](../../scripts/experiments/minimal-session-storage/independent-session-runtime.mjs)
- `inboxes` 是视图，`items` 恒为 `[]`。Flow 上四个 `native_inbox_*` 字段保存 Pi 对象的身份与提交位置；外部用户或 Agent 的待发正文在 `user_or_agent_messages`。这些字段还参与恢复，若要删除，应验证新的原生对象 ID 不冲突。工具执行时 `subagent_deliveries` 还承担创建、发信、计划命令的幂等和回包交付；表名不足以判断子 Agent 是否仍跟随父 Worker。[历史投影](../../scripts/experiments/minimal-session-storage/flow-projection.sql) · [命令入口](../../scripts/experiments/minimal-session-storage/segment-delegation-service.mjs)
- `control_seal_positions.through_offset` 属于控制观察者，跟“哪些信已经已读、哪些租约可以释放”一起提交。`public.accepted_fact_projection_offsets` 这个旧表名仍存在，`pma_segments` 中没有同名表。候选冷恢复从 `messages` 求保留的投影位置并检查共享草稿和 Kafka 下界；当前源码仍从 broker 可读下界重放以补原生执行进度。没有证据表明新版每批正文还更新旧游标。[控制观察](../../scripts/serving/independent-session/control-settlement.mjs) · [历史位置](../../scripts/experiments/minimal-session-storage/retained-projection.sql) · [分区冷启动](../../scripts/experiments/minimal-session-storage/independent-session-runtime.mjs)

## 距离切换还有什么

1. **先统一身份和消息地址。** 先处理逻辑 Session 与可写 Flow 的字段语义，并确定普通消息与中断半句的地址。用同一地址修分页、导航、Fork 和裁剪，联验多层分叉、保留共享历史、跨页工具结果。然后清理已无调用者的旧表、列、函数与 SDK 对外别名。
2. **对齐控制变更的顺序。** 裁剪与 GC 的 Kafka 下界、Stop 与封口的竞态、未读用户信退回和 Agent 信暂挂，在同一安装上验证。已有控制侧范围结算、首个 Stop 回执去重和更高代际接手可复用。
3. **完成执行端集成。** 使用真实资源管理、Tool host 和 Guest 联验首次弹性分配、执行期间更换实例、续期与回收竞态、冷取消，以及需要向工作区写文件的 Skill。纯文本 Skill 的选版和 MCP 连接的当前授权已有单独验收。CLIProxyAPI 直接向 PG 写模型源回执已实测；正式发布还需核对源回执与沙箱服务区间的记录。
4. **同一版本跑发布验收。** 把原生分区队列接入最终发布配置，与共享草稿换机、PG 崩溃、SSE 续接、重复工具不再派发、GC 一起测。复验网页 20 个导航标记和已移除的 GitLab、SSH、网页终端入口。最后用实际可见正文、工具调用、工具结果每秒和封口长尾评估混合负载，再执行配套升级与线上验收。

聊天附件上传目的地和个人设备文件传输按讨论暂缓，保留已接好的工具结果图片和附件读权限。个人账单、管理员累计统计和显式休眠另排；Worker 心跳续租规模及物理分库有各自议题。[#52 计划](independent-session-cutover-plan-20261128.zh.md) · [续租规模 #53](https://github.com/cookerpapa/pi-managed-agents/issues/53) · [PG 部署 #51](https://github.com/cookerpapa/pi-managed-agents/issues/51)

## v38 实际表与字段

以下使用 PG 列顺序。实表字段后的类型来自系统目录，标记 `!` 表示 NOT NULL；视图列只列名称。公共层也列出安装留下的对象，保留情况以正文中的调用链和约束为准。

### pma_segments 的 17 张实表

- **`sessions`**　逻辑 Session、当前可写 Flow、Agent 家族、默认配置与关闭代际。 `tenant_id uuid!`、`id uuid!`、`flow_id uuid!`、`family_id uuid!`、`parent_session_id uuid`、`agent_name text!`、`creation_hash text`、`title text!`、`parent_turn_id uuid`、`parent_call_entry bigint`、`parent_call_seq bigint`、`parent_call_block bigint`、`parent_call_id text`、`parent_input_entry bigint`、`context_mode text`、`desired_model jsonb`、`desired_workspace jsonb`、`owner_user_id uuid`、`agent_mail_paused bool!`、`retired_flow_fence bigint!`。
- **`flows`**　物理历史身份、Pi 对象编号下界、配置来源与原生空 Inbox 的位置。 `tenant_id uuid!`、`flow_id uuid!`、`native_id_floor bigint!`、`agent_base_stream uuid`、`agent_base_seq bigint`、`agent_base_ordinal int`、`native_inbox_id bigint`、`native_inbox_created bigint`、`native_inbox_seq bigint`、`native_inbox_ordinal int`。
- **`messages`**　按 Flow 写入的原生正文、配置、采用证据、工具意图、封口与中断文字。 `tenant_id uuid!`、`pi_session_id uuid!`、`entry_id bigint`、`document_id bigint`、`conversation_id bigint`、`navigation_caption text`、`assistant_entry_id bigint`、`tool_task_id bigint`、`role text!`、`content text!`、`source_input_id text`、`commit_seq bigint`、`attachment_refs jsonb`、`context_head bigint`、`ordinal int`、`created_at timestamptz!`、`source_topic text`、`source_partition int`、`source_offset bigint`、`sealed_writer_id uuid`、`display_through bigint`、`compact_task_id bigint`、`source_session_id uuid`、`source_generation bigint`、`source_writer_id uuid`、`source_first_offset bigint`、`compact_request_id uuid`、`compact_range_task_id bigint`、`retry_task_id bigint`、`retry_attempt int`、`native_max_id bigint`、`native_world_change bigint`、`input_display jsonb`。
- **`flow_segments`**　一个目标 Flow 继承的源 Flow、分段顺序及可见上界。 `tenant_id uuid!`、`destination_flow uuid!`、`segment_no int!`、`source_flow uuid!`、`conversation_id bigint!`、`first_entry bigint!`、`last_entry bigint!`、`through_seq bigint!`、`through_position bigint!`、`tail_coverage bigint`。
- **`turns`**　一次执行的调度、设置快照、停止请求和结算；也含仍需清理的输入字段。 `id uuid!`、`tenant_id uuid!`、`session_id uuid!`、`mailbox_position bigint!`、`idempotency_key uuid!`、`initial_input text!`、`state text!`、`lease_id uuid`、`created_at timestamptz!`、`started_at timestamptz`、`settled_at timestamptz`、`input_text text`、`input_uploads jsonb`、`pruned_at timestamptz`、`operation_kind text`、`stop_reason text`、`scheduled_origin jsonb`、`output_seal_id uuid`、`output_sealed_at timestamptz`、`root_input_receipts jsonb`、`root_human_inputs text`、`root_input_seq bigint!`、`workspace_grant jsonb`、`fencing_token bigint`、`stop_on_resume bool!`、`seal_offer_after timestamptz`、`recovery_requested_at timestamptz`、`output_seal_offset bigint`、`model_snapshot jsonb!`、`stop_request jsonb`、`ready_at timestamptz`、`execution_target_snapshot jsonb!`。
- **`user_or_agent_messages`**　到达 Session 的输入，含来源、投递方式、到达与展示次序、采用状态和来源回执。 `tenant_id uuid!`、`session_id uuid!`、`id uuid!`、`sender_id uuid!`、`starts_turn bool!`、`source text!`、`mode text!`、`request_key text!`、`body text!`、`uploads jsonb!`、`fingerprint text!`、`turn_id uuid`、`position bigint!`、`accepted_at timestamptz!`、`state text!`、`return_requested bool!`、`return_ack bool!`、`withdrawing bool!`、`native_id bigint`、`boundary_task bigint`、`steer_notice bigint`、`steer_seen_epoch bigint`、`scheduled_origin jsonb`、`command_flow uuid`、`opening_display jsonb`、`arrival_position bigint!`。
- **`control_seal_positions`**　控制服务已经同步结算的分区位置。 `topic text!`、`partition int!`、`through_offset bigint!`。
- **`fork_requests`**　创建分支的幂等请求和目标。 `tenant_id uuid!`、`source_id uuid!`、`request_key text!`、`target_id uuid!`、`fingerprint text!`。
- **`fork_gc`**　等待物理回收的 Flow、宽限时间与分页扫描位置。 `tenant_id uuid!`、`flow_id uuid!`、`after_seq bigint!`、`after_ordinal int!`、`not_before timestamptz!`。
- **`session_history_edits`**　记录操作主体、旧分支、目标分支与可见锚点。 `tenant_id uuid!`、`requested_session_id uuid!`、`operation_key text!`、`session_id uuid!`、`old_flow_id uuid!`、`kind text!`、`new_flow_id uuid`、`anchor_flow_id uuid`、`anchor_turn_id uuid`、`anchor_lane bigint`、`anchor_entry_id bigint`、`through_seq bigint`、`changed_at timestamptz!`。
- **`session_input_changes`**　保留用户调序、变更为 steer 等队列操作的幂等身份。 `tenant_id uuid!`、`session_id uuid!`、`id uuid!`、`message_id uuid!`、`other_id uuid`、`action text!`。
- **`session_input_queue_versions`**　用户待发队列的修订号。 `tenant_id uuid!`、`session_id uuid!`、`sender_id uuid!`、`version bigint!`。
- **`flow_input_assets`**　共享历史持有的输入附件引用。 `tenant_id uuid!`、`source_flow uuid!`、`run_id uuid!`、`request_key text!`、`attachment_id uuid!`。
- **`session_workspace_changes`**　操作工作区的幂等键和回执。 `tenant_id uuid!`、`session_id uuid!`、`request_key text!`、`fingerprint text!`、`receipt jsonb!`。
- **`subagent_deliveries`**　会话命令执行器的回包队列及去重身份。 `operation_id uuid!`、`root_id uuid!`、`writer uuid!`、`caller_task bigint!`、`caller_lane bigint!`、`operation_hash text!`、`destination text!`、`call_id text!`、`tool text!`、`child_id uuid`、`kind text!`、`value jsonb!`、`due_at timestamptz`、`claim uuid`、`sent bool!`、`created_at timestamptz!`。
- **`conversation_worlds`**　投影后的执行环境状态和该状态的来源位置。 `tenant_id uuid!`、`pi_session_id uuid!`、`conversation_id bigint!`、`seen_offset bigint`、`state jsonb!`。
- **`installation`**　候选 schema 版本和绑定的 Kafka Topic、分区数。 `singleton bool!`、`version int!`、`topic text!`、`partitions int!`。

### pma_segments 的 7 个视图

- **`chat_frozen_history`**　`tenant_id`、`pi_session_id`、`conversation_id`、`entry_id`、`commit_seq`、`ordinal`、`role`、`content`、`input_display`、`tool_task_id`、`assistant_entry_id`、`source_input_id`、`created_at`、`display_through`、`source_topic`、`source_partition`、`source_offset`。
- **`chat_history_records`**　`tenant_id`、`pi_session_id`、`conversation_id`、`entry_id`、`commit_seq`、`ordinal`、`role`、`content`、`input_display`、`tool_task_id`、`assistant_entry_id`、`source_input_id`、`created_at`、`display_through`、`source_topic`、`source_partition`、`source_offset`。
- **`chat_history_windows`**　`tenant_id`、`id`、`flow_id`。
- **`flow_session_tips`**　`tenant_id`、`id`、`flow_id`、`family_id`、`parent_session_id`、`agent_name`、`creation_hash`、`title`、`parent_turn_id`、`parent_call_entry`、`parent_call_seq`、`parent_call_block`、`parent_call_id`、`parent_input_entry`、`context_mode`、`desired_model`、`desired_workspace`、`owner_user_id`、`tip_run_id`。
- **`inboxes`**　`tenant_id`、`pi_session_id`、`conversation_id`、`doc_id`、`commit_seq`、`ordinal`、`items`、`created_seq`。
- **`message_entries`**　`tenant_id`、`pi_session_id`、`entry_id`、`document_id`、`conversation_id`、`navigation_caption`、`assistant_entry_id`、`tool_task_id`、`role`、`content`、`source_input_id`、`commit_seq`、`attachment_refs`、`context_head`、`ordinal`、`created_at`、`source_topic`、`source_partition`、`source_offset`、`sealed_writer_id`、`display_through`、`compact_task_id`、`source_session_id`、`source_generation`、`source_writer_id`、`source_first_offset`、`compact_request_id`、`compact_range_task_id`、`retry_task_id`、`retry_attempt`、`native_max_id`、`native_world_change`、`input_display`。
- **`settled_history_turns`**　`tenant_id`、`session_id`、`id`、`native_seq`、`next_open_id`、`mailbox_position`、`state`。

### pma_session_reads 的 2 个视图

- **`sessions`**　`id`、`tenant_id`、`project_id`、`workspace_id`、`desired_model_profile_id`、`state`、`next_event_seq`、`row_version`、`created_at`、`updated_at`、`last_active_at`、`next_mailbox_position`、`pruned_at`、`title`、`execution_mode`、`conversation_parent_session_id`、`conversation_fork_turn_id`、`conversation_fork_entry_id`、`tool_capabilities`、`session_kind`、`working_directory`、`sandbox_profile_key`、`development_environment_id`、`agent_revision_id`、`created_by_user_id`、`desired_thinking_level`、`desired_service_tier`、`pi_session_id`、`compute_session_id`、`pi_conversation_id`、`workspace_directory_missing`。
- **`turn_tool_contexts`**　`id`、`tenant_id`、`session_id`、`parent_session_id`、`execution_target_snapshot`、`tools`。

<details>
<summary>public 的 92 张实表</summary>

- **`accepted_fact_projection_offsets`**　`topic text!`、`partition int!`、`next_offset bigint!`。
- **`agent_definitions`**　`id uuid!`、`key text!`、`display_name text!`、`created_at timestamptz!`。
- **`agent_revisions`**　`id uuid!`、`definition_id uuid!`、`revision_number int!`、`runtime_kind text!`、`runtime_version text!`、`harness_version text!`、`session_storage_kind text!`、`state text!`、`created_at timestamptz!`。
- **`compute_service_periods`**　`id uuid!`、`tenant_id uuid!`、`resource_key text!`、`opened_at timestamptz!`、`observed_at timestamptz!`、`cutoff_at timestamptz`、`ended_at timestamptz`、`end_reason text`、`settled_through timestamptz!`、`needs_settlement bool!`、`updated_at timestamptz!`。
- **`conversation_fork_operations`**　`tenant_id uuid!`、`source_session_id uuid!`、`idempotency_key text!`、`request_sha256 text!`、`source_turn_id uuid!`、`source_entry_id text!`、`child_session_id uuid!`、`created_at timestamptz!`。
- **`conversation_prune_operations`**　`tenant_id uuid!`、`session_id uuid!`、`idempotency_key text!`、`request_sha256 text!`、`anchor_turn_id uuid!`、`anchor_entry_id text!`、`pruned_turn_count int!`、`pruned_session_count int!`、`created_at timestamptz!`。
- **`conversation_workspace_rebind_operations`**　`operation_id uuid!`、`tenant_id uuid!`、`session_id uuid!`、`from_workspace_id uuid!`、`to_workspace_id uuid!`、`idempotency_key text!`、`request_sha256 character(64)!`、`created_at timestamptz!`。
- **`credential_bindings`**　`id uuid!`、`tenant_id uuid!`、`provider text!`、`kind text!`、`secret_ref text!`、`version bigint!`、`status text!`、`created_at timestamptz!`、`updated_at timestamptz!`。
- **`development_environment_operations`**　`id uuid!`、`tenant_id uuid!`、`environment_id uuid!`、`actor_user_id uuid!`、`idempotency_key character varying(256)!`、`action character varying(16)!`、`request_sha256 character(64)!`、`result_state character varying(20)!`、`created_at timestamptz!`、`intent_revision bigint!`。
- **`development_environments`**　`id uuid!`、`tenant_id uuid!`、`owner_user_id uuid!`、`project_id uuid!`、`workspace_id uuid!`、`sandbox_domain_id character varying(64)!`、`environment_version_id uuid`、`owner_instance_id uuid`、`owner_base_url character varying(2048)`、`generation bigint!`、`runtime_id character varying(256)`、`runtime_name character varying(128)`、`state character varying(20)!`、`failure_code character varying(128)`、`idempotency_key character varying(256)!`、`request_sha256 character(64)!`、`created_at timestamptz!`、`updated_at timestamptz!`、`released_at timestamptz`、`profile_key text!`、`cpu_count int!`、`memory_mib int!`、`system_disk_gib int!`、`agent_activation_id uuid`、`terminal_active bool!`、`runtime_capsule text`、`creation_spec jsonb`、`allocation_closed bool!`、`desired_state character varying(16)!`、`intent_revision bigint!`、`allocation_id uuid!`、`allocation_absent bool!`、`provider_create_started_at timestamptz`、`provider_receipt text`。
- **`directory_revisions`**　`tenant_id uuid!`、`directory text!`、`scope_kind text!`、`scope_id uuid!`、`revision bigint!`。
- **`environment_validations`**　`id uuid!`、`tenant_id uuid!`、`project_id uuid!`、`environment_version_id uuid!`、`run_id uuid`、`status text!`、`report jsonb`、`failure_code text`、`validated_at timestamptz!`。
- **`environment_versions`**　`id uuid!`、`tenant_id uuid!`、`project_id uuid!`、`version_number int!`、`profile_key text!`、`profile_version text!`、`image_revision text!`、`spec_sha256 text!`、`state text!`、`active bool!`、`validated_at timestamptz`、`created_at timestamptz!`、`updated_at timestamptz!`、`recipe jsonb!`、`recipe_sha256 text!`、`created_by_user_id uuid`、`failure_code text`。
- **`execution_target_bindings`**　`id uuid!`、`tenant_id uuid!`、`target_id uuid!`、`run_id uuid!`、`session_id uuid!`、`pi_session_id text!`、`writer_id uuid!`、`fencing_token bigint!`、`conversation_id bigint!`、`target_revision bigint!`、`admission_generation bigint!`、`executor_boot_id uuid!`、`endpoint text!`、`capabilities jsonb!`、`closed bool!`、`revision bigint!`、`created_at timestamptz!`。
- **`execution_targets`**　`id uuid!`、`tenant_id uuid!`、`kind text!`、`name text!`、`endpoint text!`、`capabilities jsonb!`、`revision bigint!`、`admission_generation bigint!`、`bound_session_id uuid`、`enabled bool!`、`created_at timestamptz!`、`updated_at timestamptz!`、`compute_service jsonb`。
- **`kysely_migration`**　`name character varying(255)!`、`timestamp character varying(255)!`。
- **`kysely_migration_lock`**　`id character varying(255)!`、`is_locked int!`。
- **`mcp_connections`**　`id uuid!`、`tenant_id uuid!`、`owner_user_id uuid!`、`name text!`、`endpoint text!`、`visibility text!`、`enabled bool!`、`revision bigint!`、`last_change_hash text!`、`allowed_tools jsonb`、`credential text`、`credential_revision bigint!`、`status text!`、`checked_revision bigint`、`checked_at timestamptz`、`next_check_at timestamptz!`、`last_error text`、`tools jsonb!`、`deleted_at timestamptz`、`created_at timestamptz!`、`updated_at timestamptz!`、`admission_generation bigint!`、`tool_generations jsonb!`。
- **`model_execution_writers`**　`writer_id uuid!`、`tenant_id uuid!`、`pi_session_id text!`、`run_id uuid!`、`fencing_token bigint!`、`topic text!`、`partition int!`、`close_offset bigint!`、`fingerprint text!`、`closed_at timestamptz!`。
- **`model_invocations`**　`id uuid!`、`tenant_id uuid!`、`session_id uuid!`、`work_id uuid!`、`requested_at timestamptz!`、`provider text!`、`model text!`、`purpose text!`、`context jsonb!`、`context_hash text!`、`received_at timestamptz!`。
- **`model_metering_events`**　`id text!`、`invocation_id uuid!`、`kind text!`、`execution_id uuid`、`occurred_at timestamptz!`、`payload jsonb!`、`payload_hash text!`、`valuation jsonb`、`received_at timestamptz!`。
- **`model_profiles`**　`id uuid!`、`tenant_id uuid!`、`name text!`、`provider text!`、`model_id text!`、`default_thinking_level text!`、`allowed_thinking_levels text[]!`、`credential_binding_id uuid!`、`credential_binding_version bigint!`、`enabled bool!`、`created_at timestamptz!`、`updated_at timestamptz!`。
- **`model_rate_versions`**　`id uuid!`、`tenant_id uuid!`、`kind text!`、`provider text!`、`model text!`、`service_tier text!`、`effective_at timestamptz!`、`definition jsonb!`、`created_at timestamptz!`。
- **`outbox`**　`id uuid!`、`tenant_id uuid!`、`aggregate_type text!`、`aggregate_id uuid!`、`topic text!`、`payload jsonb!`、`attempts int!`、`available_at timestamptz!`、`created_at timestamptz!`、`published_at timestamptz`、`last_error text`、`control_transaction uuid`、`applied_at timestamptz`。
- **`pi_durable_bases`**　`tenant_id uuid!`、`session_id text!`、`through_seq bigint!`、`next_id bigint!`、`entry_root uuid`、`entry_digest text`、`history_count bigint!`、`history_fingerprint text!`、`current_hashes jsonb!`。
- **`pi_durable_commits`**　`tenant_id uuid!`、`session_id text!`、`seq bigint!`、`next_id bigint!`、`fingerprint text!`、`write_count int!`、`committed_at timestamptz!`、`history_write_count int!`、`history_fingerprint text!`、`current_hashes jsonb!`、`cloud_metadata text`。
- **`pi_durable_current`**　`tenant_id uuid!`、`session_id text!`、`id bigint!`、`kind text!`、`seq bigint!`、`ordinal int!`、`body text!`、`delta_count int!`、`created_seq bigint`、`retired_seq bigint`、`cloud_origin jsonb`、`replay_topic text`、`replay_partition int`、`replay_offset bigint`、`replay_seq bigint`、`base_state bool!`、`committed_at timestamptz!`、`commit_seq bigint`。
- **`pi_durable_document_revisions`**　`tenant_id uuid!`、`session_id text!`、`document_id bigint!`、`seq bigint!`、`ordinal int!`、`kind text!`、`version int!`、`delta_count int!`、`checkpoint text`。
- **`pi_durable_owned_records`**　`tenant_id uuid!`、`session_id text!`、`id bigint!`、`kind text!`、`seq bigint!`、`ordinal int!`、`fields jsonb!`、`created_seq bigint`、`retired_seq bigint`、`retained_record_id uuid`、`body_fork bool!`。
- **`pi_durable_write_refs`**　`tenant_id uuid!`、`session_id text!`、`seq bigint!`、`ordinal int!`、`retained_record_id uuid!`、`base bool!`、`clear_owner bool!`、`commit_seq bigint`。
- **`pi_history_blocks`**　`tenant_id uuid!`、`id uuid!`、`source_session_id uuid!`、`source_pi_session_id text!`、`owner_pi_session_id text`、`turn_id uuid!`、`origin_session_id uuid!`、`position bigint!`、`header_body_id uuid`、`fields jsonb!`、`pending_gc bool!`、`assets_indexed bool!`、`bootstrap_pending bool!`。
- **`pi_history_bodies`**　`tenant_id uuid!`、`body_kind text!`、`id uuid!`、`sha256 text!`、`payload_text text!`、`payload_bytes bigint!`。
- **`pi_history_frames`**　`tenant_id uuid!`、`block_id uuid!`、`seq bigint!`、`ordinal int!`、`record_id bigint!`、`entry_id bigint`、`entry_record_id uuid`、`assistant_id bigint`、`assistant_record_id uuid`、`body_id uuid!`、`body_bytes bigint!`、`fields jsonb!`。
- **`pi_history_header_attachments`**　`tenant_id uuid!`、`body_id uuid!`、`attachment_id uuid!`。
- **`pi_history_nodes`**　`tenant_id uuid!`、`id uuid!`、`left_id uuid`、`right_id uuid`、`source_id text`、`conversation_id bigint`、`through_seq bigint`、`clear_task bool`、`retained_tasks bigint[]`、`min_id bigint!`、`max_id bigint!`、`item_count bigint!`、`height int!`、`digest text!`、`node jsonb!`。
- **`pi_history_record_attachments`**　`tenant_id uuid!`、`retained_record_id uuid!`、`attachment_id uuid!`。
- **`pi_history_records`**　`tenant_id uuid!`、`session_id text!`、`seq bigint!`、`ordinal int!`、`record_kind text!`、`record_id bigint!`、`body text`、`phase text`、`cloud_origin jsonb`、`entry_body_id uuid`、`entry_conversation_id bigint`、`entry_task_id bigint`、`id uuid!`、`committed_at timestamptz!`、`assets_indexed bool!`、`fields jsonb!`。
- **`pi_history_streams`**　`tenant_id uuid!`、`id text!`、`pending_gc bool!`。
- **`pi_history_view_nodes`**　`tenant_id uuid!`、`id uuid!`、`left_id uuid`、`right_id uuid`、`block_id uuid`、`header_body_id uuid`、`header_fields jsonb`、`through_seq bigint`、`through_ordinal int`、`min_position bigint!`、`max_position bigint!`、`turn_count bigint!`、`height int!`、`node jsonb!`。
- **`pi_history_views`**　`tenant_id uuid!`、`session_id uuid!`、`root_id uuid!`。
- **`pi_sessions`**　`tenant_id uuid!`、`id text!`、`lease_epoch bigint!`、`session_hash bigint`、`history_bootstrap_pending bool!`。
- **`platform_runtime_setting_changes`**　`id uuid!`、`revision bigint!`、`actor_tenant_id uuid!`、`actor_user_id uuid!`、`cube_proxy_enabled bool!`、`cube_proxy_url_sha256 text`、`created_at timestamptz!`。
- **`platform_runtime_settings`**　`settings_key text!`、`cube_proxy_enabled bool!`、`cube_proxy_url text`、`revision bigint!`、`updated_by_tenant_id uuid`、`updated_by_user_id uuid`、`updated_at timestamptz!`。
- **`projects`**　`id uuid!`、`tenant_id uuid!`、`name text!`、`created_at timestamptz!`、`updated_at timestamptz!`、`deleted_at timestamptz`。
- **`resource_metering_events`**　`id uuid!`、`resource_key text!`、`tenant_id uuid!`、`workspace_id uuid`、`resource_kind text!`、`from_at timestamptz!`、`to_at timestamptz!`、`quality text!`、`payload jsonb!`、`payload_hash text!`、`valuation jsonb!`、`received_at timestamptz!`。
- **`resource_metering_resources`**　`id text!`、`tenant_id uuid!`、`workspace_id uuid`、`kind text!`、`resource_id text!`、`context jsonb!`、`context_hash text!`、`received_at timestamptz!`、`provider_binding jsonb`、`service_contract jsonb`、`reclamation jsonb`。
- **`resource_rate_versions`**　`id uuid!`、`tenant_id uuid!`、`kind text!`、`resource_kind text!`、`effective_at timestamptz!`、`definition jsonb!`、`created_at timestamptz!`。
- **`run_transitions`**　`id uuid!`、`tenant_id uuid!`、`run_id uuid!`、`from_state text`、`to_state text!`、`reason text!`、`occurred_at timestamptz!`。
- **`runs`**　`id uuid!`、`tenant_id uuid!`、`project_id uuid!`、`workspace_id uuid!`、`session_id uuid!`、`turn_id uuid!`、`idempotency_key text!`、`state text!`、`stop_reason text`、`failure_code text`、`failure_message text`、`failure_retryable bool`、`row_version bigint!`、`started_at timestamptz`、`settled_at timestamptz`、`created_at timestamptz!`、`updated_at timestamptz!`、`trace_id text!`、`environment_version_id uuid!`、`tool_capability_snapshot jsonb!`、`agent_system_prompt text`、`working_directory text!`、`sandbox_profile_key text!`、`mailbox_position bigint!`、`request_sha256 character(64)!`、`available_at timestamptz!`、`agent_revision_id uuid!`、`compute_session_id uuid`、`ready_at timestamptz`、`worker_id uuid`、`lease_id uuid`、`fencing_token bigint`、`execution_released_at timestamptz`、`agent_exited_at timestamptz`、`last_event_seq bigint!`、`output_seal_id uuid`、`output_seal_offset bigint`、`output_sealed_at timestamptz`、`output_first_topic text`、`output_first_partition int`、`output_first_offset bigint`、`output_display_seq bigint!`、`output_display_native_seq bigint!`、`output_publication jsonb`、`recovery_requested_at timestamptz`、`input_text text!`、`input_uploads jsonb!`、`model_profile_id uuid!`、`provider text!`、`model_id text!`、`thinking_level text!`、`service_tier text`、`credential_binding_id uuid!`、`credential_binding_version bigint!`、`pruned_at timestamptz`、`model_runtime_snapshot jsonb`、`operation_kind text!`、`execution_target_snapshot jsonb!`、`scheduled_origin jsonb`。
- **`sandbox_control_instances`**　`instance_id uuid!`、`sandbox_domain_id character varying(64)!`、`owner_base_url character varying(2048)!`、`state character varying(16)!`、`lease_expires_at timestamptz!`、`last_heartbeat_at timestamptz!`、`created_at timestamptz!`、`updated_at timestamptz!`。
- **`sandbox_domains`**　`id character varying(64)!`、`display_name character varying(128)!`、`state character varying(16)!`、`sandbox_control_base_url character varying(2048)!`、`workspace_storage_key character varying(128)!`、`maximum_active_sandboxes int`、`created_at timestamptz!`、`updated_at timestamptz!`、`assigned_workspaces bigint!`、`storage_pool_id text`、`backend_revision bigint!`、`backend_endpoint text`、`backend_location text!`、`backend_configuration text`、`backend_catalog jsonb`。
- **`sandbox_http_services`**　`id uuid!`、`tenant_id uuid!`、`target_kind text!`、`target_id uuid!`、`workspace_id uuid!`、`session_id uuid`、`development_environment_id uuid`、`runtime_id text!`、`tool_binding_id uuid!`、`last_operation_id uuid!`、`port int!`、`protocol text!`、`state text!`、`first_seen_at timestamptz!`、`last_seen_at timestamptz!`、`ended_at timestamptz`。
- **`sandbox_tool_bindings`**　`binding_id uuid!`、`tenant_id uuid!`、`run_id uuid!`、`writer_id uuid!`、`sandbox_domain_id character varying(64)!`、`owner_instance_id uuid!`、`dispatch_closed bool!`、`descriptor jsonb!`、`snapshot jsonb!`、`revision bigint!`、`pi_session_id text!`、`cancel_outstanding bool!`。
- **`session_attachment_objects`**　`tenant_id uuid!`、`id uuid!`、`source_work_id uuid`、`state text!`、`sha256 text!`、`byte_length bigint!`、`mime_type text!`、`created_at timestamptz!`、`cleanup_available_at timestamptz!`、`cleanup_failures int!`、`write_completed_at timestamptz`。
- **`session_attachment_references`**　`tenant_id uuid!`、`session_id text!`、`attachment_id uuid!`。
- **`session_leases`**　`tenant_id uuid!`、`pi_session_id text!`、`lease_id uuid!`、`worker_id uuid!`、`fencing_token bigint!`、`valid_until timestamptz!`、`acquired_at timestamptz!`、`renewed_at timestamptz!`、`released_at timestamptz`、`writer_failed_at timestamptz`、`writer_sealed_at timestamptz`、`writer_seal_offset bigint`、`tool_bindings_closed_at timestamptz`。
- **`session_schedules`**　`id uuid!`、`tenant_id uuid!`、`session_id uuid!`、`name text!`、`prompt text!`、`timing jsonb!`、`missed text!`、`enabled bool!`、`revision bigint!`、`next_fire_at timestamptz`、`available_at timestamptz`、`last_run_id uuid`、`last_skipped_at timestamptz`、`error_code text`、`error_message text`、`retry_count int!`、`create_request_sha256 text!`、`created_at timestamptz!`、`updated_at timestamptz!`、`behavior text!`、`last_input_id uuid`。
- **`session_terminal_events`**　`event_id uuid!`、`tenant_id uuid!`、`session_id uuid!`、`turn_id uuid!`、`agent_id text!`、`seq bigint!`、`schema_version int!`、`type text!`、`payload jsonb!`、`occurred_at timestamptz!`、`persisted_at timestamptz!`、`run_id uuid!`、`interrupted_prefix text`。
- **`session_upload_pins`**　`tenant_id uuid!`、`session_id uuid!`、`input_id uuid!`、`upload_id uuid!`。
- **`session_uploads`**　`id uuid!`、`tenant_id uuid!`、`session_id uuid!`、`pi_session_id text!`、`workspace_id uuid!`、`actor_user_id uuid!`、`working_directory text!`、`name text!`、`path text!`、`mime_type text!`、`byte_length bigint!`、`sha256 text!`、`state text!`、`claim_token uuid!`、`lease_expires_at timestamptz!`、`attachment_id uuid`、`source_reference jsonb`、`accepted_at timestamptz`、`created_at timestamptz!`、`expires_at timestamptz!`。
- **`sessions`**　`id uuid!`、`tenant_id uuid!`、`project_id uuid!`、`workspace_id uuid!`、`desired_model_profile_id uuid!`、`state text!`、`next_event_seq bigint!`、`row_version bigint!`、`created_at timestamptz!`、`updated_at timestamptz!`、`last_active_at timestamptz!`、`next_mailbox_position bigint!`、`pruned_at timestamptz`、`title text!`、`execution_mode text!`、`conversation_parent_session_id uuid`、`conversation_fork_turn_id uuid`、`conversation_fork_entry_id text`、`tool_capabilities jsonb!`、`session_kind text!`、`working_directory text!`、`sandbox_profile_key text!`、`development_environment_id uuid`、`agent_revision_id uuid!`、`created_by_user_id uuid`、`desired_thinking_level text!`、`desired_service_tier text`、`pi_session_id text!`、`compute_session_id uuid`、`pi_conversation_id bigint`、`workspace_directory_missing bool!`。
- **`skill_installations`**　`tenant_id uuid!`、`package_id uuid!`、`version_id uuid!`、`scope_kind text!`、`scope_id uuid!`、`enabled bool!`、`revision bigint!`。
- **`skill_packages`**　`id uuid!`、`tenant_id uuid!`、`owner_user_id uuid!`、`name text!`、`created_at timestamptz!`。
- **`skill_versions`**　`id uuid!`、`tenant_id uuid!`、`package_id uuid!`、`digest text!`、`object_key text!`、`byte_length bigint!`、`label text!`、`description text!`、`compatibility text!`、`requirements jsonb!`、`source jsonb!`、`published bool!`、`created_at timestamptz!`、`runtime_metadata jsonb`。
- **`source_control_credentials`**　`tenant_id uuid!`、`installation_id uuid!`、`provider text!`、`version int!`、`key_version int!`、`nonce text!`、`ciphertext text!`、`auth_tag text!`、`secret_sha256 character(64)!`、`created_at timestamptz!`、`updated_at timestamptz!`。
- **`source_control_installations`**　`id uuid!`、`tenant_id uuid!`、`connected_by_user_id uuid!`、`provider text!`、`provider_installation_id text!`、`account_id text!`、`account_login text!`、`account_type text!`、`repository_selection text!`、`state text!`、`suspended_at timestamptz`、`installed_at timestamptz!`、`updated_at timestamptz!`、`provider_base_url text!`。
- **`source_control_issue_claims`**　`tenant_id uuid!`、`issue_job_id uuid!`、`user_id uuid!`、`username text!`、`display_name text!`、`claimed_at timestamptz!`。
- **`source_control_issue_jobs`**　`id uuid!`、`tenant_id uuid!`、`provider text!`、`webhook_delivery_id text!`、`repository_id uuid!`、`issue_number int!`、`issue_title text!`、`issue_body text!`、`issue_url text!`、`trigger_kind text!`、`trigger_actor text!`、`state text!`、`project_id uuid`、`workspace_id uuid`、`session_id uuid`、`run_id uuid`、`branch_name text!`、`owner_id text`、`lease_expires_at timestamptz`、`attempt_count int!`、`failure_code text`、`failure_message text`、`available_at timestamptz!`、`created_at timestamptz!`、`updated_at timestamptz!`、`settled_at timestamptz`、`started_by_user_id uuid`、`execution_mode text`、`sandbox_profile_key text`、`development_environment_id uuid`、`working_directory text`、`session_title text!`。
- **`source_control_repositories`**　`id uuid!`、`tenant_id uuid!`、`installation_id uuid!`、`provider text!`、`provider_repository_id text!`、`owner text!`、`name text!`、`full_name text!`、`private bool!`、`default_branch text!`、`clone_url text!`、`state text!`、`created_at timestamptz!`、`updated_at timestamptz!`、`provider_base_url text!`。
- **`source_control_webhook_deliveries`**　`provider text!`、`delivery_id text!`、`event_name text!`、`action text`、`payload_sha256 character(64)!`、`installation_id uuid`、`repository_id uuid`、`state text!`、`issue_job_id uuid`、`failure_code text`、`received_at timestamptz!`、`settled_at timestamptz`。
- **`subagent_conversations`**　`id uuid!`、`tenant_id uuid!`、`root_run_id uuid!`、`root_session_id uuid!`、`parent_session_id uuid!`、`parent_turn_id uuid!`、`parent_tool_call_id text!`、`parent_execution_id uuid`、`depth int!`、`source_sequence bigint!`、`source_record_id bigint!`、`source_kind text!`、`request_sha256 text!`、`child_session_id uuid!`、`child_turn_id uuid!`、`agent_name text!`、`context_mode text!`、`pi_context_base_entry_id bigint`、`sandbox_mode text!`、`output_display_seq bigint!`、`output_display_native_seq bigint!`、`created_at timestamptz!`、`updated_at timestamptz!`。
- **`subagent_supervisor_requests`**　`id uuid!`、`tenant_id uuid!`、`execution_id uuid!`、`reason text!`、`message text!`、`interview jsonb`、`expects_reply bool!`、`reply_message text`、`created_at timestamptz!`、`expires_at timestamptz`、`replied_at timestamptz`、`native_task_id bigint!`、`writer_id uuid!`。
- **`supervisor_boot_credentials`**　`credential_id uuid!`、`credential_sha256 character(64)!`、`provision_request_id uuid!`、`worker_id uuid!`、`supervisor_id text!`、`boot_id uuid!`、`created_at timestamptz!`、`expires_at timestamptz!`、`revoked_at timestamptz`。
- **`supervisor_connections`**　`connection_id uuid!`、`transport_id uuid!`、`registration_message_id uuid!`、`registered_message_id uuid!`、`worker_id uuid!`、`supervisor_id text!`、`boot_id uuid!`、`control_plane_instance_id uuid!`、`state text!`、`close_reason text`、`registration_fingerprint character(64)!`、`supervisor_version text!`、`pi_package_name text!`、`pi_version text!`、`supported_protocol_versions integer[]!`、`capabilities text[]!`、`selected_protocol_version int!`、`heartbeat_interval_ms int!`、`heartbeat_timeout_ms int!`、`accepting_assignments bool!`、`registered_at timestamptz!`、`last_heartbeat_at timestamptz!`、`expires_at timestamptz!`、`closed_at timestamptz`。
- **`supervisor_hosts`**　`supervisor_id text!`、`maximum_capacity int`、`created_at timestamptz!`、`updated_at timestamptz!`、`management_base_url text!`。
- **`tenant_api_credentials`**　`credential_id uuid!`、`tenant_id uuid!`、`user_id uuid!`、`label text!`、`role text!`、`secret_sha256 text!`、`created_at timestamptz!`、`expires_at timestamptz`、`revoked_at timestamptz`、`last_used_at timestamptz`。
- **`tenant_runtime_policies`**　`tenant_id uuid!`、`default_model_profile_id uuid!`、`enabled bool!`、`maximum_projects int`、`maximum_sessions int`、`created_at timestamptz!`、`updated_at timestamptz!`、`maximum_model_requests_per_run int`、`maximum_tool_calls_per_run int`、`maximum_tool_output_bytes int!`、`compaction_reserve_tokens int!`、`compaction_keep_recent_tokens int!`。
- **`tenants`**　`id uuid!`、`slug text!`、`created_at timestamptz!`。
- **`tool_catalog_publication`**　`scope text!`、`generation bigint!`、`release_id text!`、`catalog text!`、`replayable jsonb!`、`published_generation bigint`、`updated_at timestamptz!`、`mcp jsonb`。
- **`tool_host_revocations`**　`tool_name text!`、`disabled bool!`、`revoked_through bigint!`。
- **`tool_host_versions`**　`generation bigint!`、`release_id text!`、`endpoint text!`、`manifest_hash text!`、`publication jsonb!`、`expires_at timestamptz`、`session_commands jsonb`。
- **`turn_control_requests`**　`id uuid!`、`tenant_id uuid!`、`session_id uuid!`、`turn_id uuid!`、`target_run_id uuid!`、`idempotency_key text!`、`kind text!`、`state text!`、`request_sha256 character(64)!`、`payload jsonb!`、`attempts int!`、`available_at timestamptz!`、`created_at timestamptz!`、`dispatched_at timestamptz`、`acknowledged_at timestamptz`、`completed_at timestamptz`、`failure_code text`。
- **`user_password_credentials`**　`username text!`、`tenant_id uuid!`、`user_id uuid!`、`role text!`、`password_salt text!`、`password_hash text!`、`scrypt_n int!`、`scrypt_r int!`、`scrypt_p int!`、`created_at timestamptz!`、`updated_at timestamptz!`。
- **`users`**　`id uuid!`、`tenant_id uuid!`、`display_name text!`、`created_at timestamptz!`。
- **`web_sessions`**　`session_id uuid!`、`tenant_id uuid!`、`user_id uuid!`、`role text!`、`secret_sha256 text!`、`created_at timestamptz!`、`expires_at timestamptz!`、`revoked_at timestamptz`、`last_used_at timestamptz`。
- **`worker_retirements`**　`worker_id uuid!`、`supervisor_id text!`、`boot_id uuid!`、`reason text!`、`state text!`、`attempts int!`、`available_at timestamptz!`、`claim_id uuid`、`claim_owner_id uuid`、`claim_until timestamptz`、`last_error text`、`created_at timestamptz!`、`updated_at timestamptz!`、`completed_at timestamptz`。
- **`workers`**　`id uuid!`、`supervisor_id text!`、`boot_id uuid!`、`state text!`、`max_concurrent_sessions int`、`created_at timestamptz!`、`updated_at timestamptz!`、`terminated_at timestamptz`。
- **`workspace_delete_operations`**　`operation_id uuid!`、`tenant_id uuid!`、`workspace_id uuid!`、`idempotency_key text!`、`deleted_at timestamptz!`、`created_at timestamptz!`、`detached_session_count int!`。
- **`workspace_file_transfers`**　`id uuid!`、`tenant_id uuid!`、`session_id uuid!`、`workspace_id uuid!`、`actor_user_id uuid!`、`working_directory text!`、`development_environment_id uuid`、`name text!`、`relative_path text!`、`create_parents bool!`、`byte_length bigint!`、`sha256 text!`、`claim_token uuid!`、`state text!`、`cleanup_confirmed_at timestamptz`、`created_at timestamptz!`、`expires_at timestamptz!`。
- **`workspace_runtimes`**　`workspace_runtime_id uuid!`、`sandbox_domain_id character varying(64)!`、`owner_instance_id uuid!`、`owner_base_url character varying(2048)!`、`tenant_id uuid!`、`project_id uuid!`、`workspace_id uuid!`、`supervisor_id text!`、`boot_id uuid!`、`sandbox_id uuid!`、`session_id uuid!`、`turn_id uuid!`、`lease_id uuid!`、`fencing_token bigint!`、`turn_context_sha256 character(64)!`、`execution_context_sha256 character(64)!`、`environment_sha256 character(64)!`、`runtime_id character varying(256)`、`runtime_name character varying(128)`、`state character varying(20)!`、`failure_code character varying(128)`、`created_at timestamptz!`、`updated_at timestamptz!`、`run_id uuid!`、`compute_session_id uuid`、`sandbox_profile_key character varying(32)!`、`runtime_capsule text`、`creation_spec jsonb`、`allocation_closed bool!`、`provider_create_started_at timestamptz`、`provider_receipt text`、`idle_expires_at timestamptz`。
- **`workspace_terminal_sessions`**　`terminal_id uuid!`、`sandbox_domain_id character varying(64)!`、`owner_instance_id uuid!`、`owner_base_url character varying(2048)!`、`tenant_id uuid!`、`user_id uuid!`、`project_id uuid!`、`workspace_id uuid!`、`session_id uuid!`、`runtime_id character varying(256)`、`runtime_name character varying(128)`、`state character varying(16)!`、`failure_code character varying(128)`、`created_at timestamptz!`、`updated_at timestamptz!`、`fencing_token bigint!`、`creation_spec jsonb`、`allocation_closed bool!`、`provider_create_started_at timestamptz`、`provider_receipt text`、`idle_expires_at timestamptz`。
- **`workspaces`**　`id uuid!`、`tenant_id uuid!`、`project_id uuid!`、`created_at timestamptz!`、`updated_at timestamptz!`、`row_version bigint!`、`sandbox_domain_id character varying(64)!`、`deleted_at timestamptz`、`storage_purged_at timestamptz`、`workspace_kind text!`、`seed_kind text!`、`storage_purge_available_at timestamptz!`、`storage_purge_failures int!`、`capacity_bytes bigint!`、`capacity_revision bigint!`、`capacity_pending bool!`、`persistence_state text!`、`persistence_generation text`、`backend_template_id text`。

</details>

<details>
<summary>public 的 14 个视图</summary>

- **`active_execution_scopes`**　`session_id`、`lease_id`、`worker_id`、`fencing_token`、`tenant_id`、`project_id`、`workspace_id`、`run_id`、`turn_id`、`last_event_seq`、`valid_until`、`acquired_at`、`renewed_at`、`pi_session_id`、`writer_id`、`accepting_effects`。
- **`conversation_turns`**　`id`、`tenant_id`、`session_id`、`turn_id`、`input_text`、`input_uploads`、`state`、`mailbox_position`、`created_at`、`started_at`、`settled_at`、`pruned_at`、`output_seal_id`、`output_sealed_at`、`output_display_seq`、`output_display_native_seq`、`input_source`、`operation_kind`、`stop_reason`、`scheduled_origin`。
- **`model_billing_events`**　`id`、`invocation_id`、`kind`、`execution_id`、`occurred_at`、`payload`、`payload_hash`、`valuation`、`received_at`、`eligibility_reason`、`customer_eligibility`、`billing_valuation`。
- **`pi_durable_inherited_entries`**　`tenant_id`、`session_id`、`seq`、`ordinal`、`record_id`、`entry_body_id`、`entry_conversation_id`、`entry_task_id`、`fields`、`cloud_origin`、`retained_record_id`、`committed_at`、`clear_task`。
- **`pi_durable_log`**　`tenant_id`、`session_id`、`seq`、`ordinal`、`record_kind`、`record_id`、`body`、`phase`、`cloud_origin`、`body_bytes`、`entry_body_id`、`retained_record_id`、`committed_at`。
- **`pi_durable_record_bodies`**　`tenant_id`、`session_id`、`seq`、`ordinal`、`record_kind`、`record_id`、`body`、`phase`、`cloud_origin`。
- **`pi_durable_records`**　`tenant_id`、`session_id`、`id`、`kind`、`seq`、`ordinal`、`fields`、`created_seq`、`retired_seq`、`retained_record_id`、`body_fork`。
- **`pi_durable_writes`**　`tenant_id`、`session_id`、`seq`、`ordinal`、`record_kind`、`record_id`、`body`、`phase`、`cloud_origin`、`entry_body_id`、`entry_conversation_id`、`entry_task_id`、`retained_record_id`、`committed_at`。
- **`pi_history_live_turns`**　`tenant_id`、`session_id`、`origin_session_id`、`turn_id`、`run_id`、`pi_session_id`、`mailbox_position`、`operation_kind`、`state`、`stop_reason`、`output_display_seq`、`output_display_native_seq`、`waiting_for_seal`、`created_at`、`frozen`。
- **`pi_history_snapshots`**　`tenant_id`、`session_id`、`turn_id`、`origin_session_id`、`kind`、`record_id`、`seq`、`ordinal`、`position`、`entry_id`、`assistant_id`、`body_id`、`fields`、`body_bytes`、`entry_record_id`、`assistant_record_id`。
- **`pi_history_turns`**　`tenant_id`、`session_id`、`origin_session_id`、`turn_id`、`run_id`、`pi_session_id`、`mailbox_position`、`operation_kind`、`state`、`stop_reason`、`output_display_seq`、`output_display_native_seq`、`waiting_for_seal`、`created_at`、`frozen`。
- **`pi_history_visible_blocks`**　`tenant_id`、`session_id`、`block_id`、`through_seq`、`through_ordinal`、`position`、`header_body_id`、`header_fields`。
- **`subagent_executions`**　`id`、`tenant_id`、`root_run_id`、`root_session_id`、`parent_session_id`、`parent_turn_id`、`parent_tool_call_id`、`parent_execution_id`、`depth`、`source_sequence`、`source_record_id`、`source_kind`、`request_sha256`、`child_session_id`、`child_turn_id`、`agent_name`、`context_mode`、`pi_context_base_entry_id`、`sandbox_mode`、`output_display_seq`、`output_display_native_seq`、`created_at`、`updated_at`、`state`、`failure_code`、`failure_message`、`settled_at`。
- **`workspace_execution_compute_grants`**　`tenant_id`、`session_id`、`turn_id`、`compute_session_id`、`environment_version_id`。

</details>

数据来自正式迁移完成后的 `pg_class`、`pg_attribute`、`pg_constraint`、`pg_trigger`、`pg_proc`、`pg_indexes` 和 `pg_views`。未采集业务数据或凭据。
