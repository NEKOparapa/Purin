# Purin 支援 Agent 实现方案

**实现说明 · SQLite v67**　支援 Agent 已接入核心服务。本文保留设计依据、协议示例与验收目标。实际入口、权限、配置和当前限制见[使用与排查](support-agent-usage.md)。[规则样本](examples/support/rules.json) 和 [离线演示](examples/support/rule_demo.py) 使用运行时的匹配器。

## 1. 先定义用户能感受到的变化

支援 Agent 从近期聊天和获准的日常感知中找出仍未解决的问题。例如，用户多次遇到 ESP32 烧录失败，它可以回查历史、核对已试过的办法，查证资料后把排查步骤和来源放进「为你」。没有新价值时静默结束。

支援 Agent 可以根据近期线索或主 Agent 安排的日程更新计划，按需安排一次或定期复查。

例如，用户周一说想把数据库原理用到自己的项目里。周三到了预定复查时间，支援 Agent 从近期阅读进度确认用户已读完这本书。它查阅获准使用的项目笔记，把一道练习和提示放到「为你」。如果有必要联系用户，主动模式下它可以在日程表里安排主 Agent 跟进。

> 你最近在看事务。我用 Purin 给你出了一道题。事件已经写进 SQLite，调度器却还没收到唤醒信号，这时断电，重启后该从哪里找回它？我准备了两条提示，要试试吗？

用户可在「调度中心」暂停或停用复查规则。用户没有回复时，不能据此认定用户接受了建议。

这条体验要求系统分别解决四件事。

| 责任 | 要回答的问题 | 持久化对象 |
|---|---|---|
| 发现 | 最近有什么尚未解决、现在能帮忙的问题？ | 近期线索、已投递的「为你」资料 |
| 等待 | 什么时候值得再看一眼？ | 定时工作、版本、到期时间 |
| 判断与准备 | 现在还有价值吗？能提前完成什么？ | 支援运行、准备好的材料、行动记录 |
| 协作 | 何时请主 Agent 跟进？ | 共享日程、主会话运行记录 |

**关键决定**　每次唤醒都使用同一套提示词和工具，具体可用能力由授权和配置决定。支援 Agent 用 `memory_edit` 局部修改计划，用 `memory_write` 新建或重写计划，用共享日程表安排定时工作。工作到点后交给指定的 Agent。主 Agent 根据授权、时效和联系间隔判断是否联系用户。设备提醒、即时通知和异步提问的用法见[会话消息、日程与设备通知](support-agent-usage.md#会话消息日程与设备通知)。

[自主发现](#4-自主发现的数据来源) · [时间规则](#5-时间规则) · [自编与维护](#6-agent-怎样自己编写和维护规则) · [存储迁移](#9-sqlite-状态设计与迁移) · [日程协作](#11-日程协作) · [实施与验收](#13-实施顺序与验收)

### 阅读路线

- 想先理解日程表和定时工作，读第 3 至 7 节。
- 想看如何接入现有工程，读第 2、8、9、12 节。
- 想验证模型实际能获得哪些信息、能执行哪些操作，读第 10、11 节。
- 第 13 节给出了自动化测试和离线演示。

## 2. 和现有架构的衔接

当前 [RunScheduler._wake_consumer](../src/purin/events/runtime/scheduler.py) 分流各层事件。感知变化唤醒感知 Worker，记录和记忆计划唤醒记忆 Worker，交流与通知进入主会话调度。[ContextAssembler](../src/purin/events/runtime/context.py) 在主会话运行时附加共享黑板。黑板更新本身没有负责后续支援的消费者。

`SupportWorker` 与现有后台任务由同一调度器租约管理。支援信号使用内部索引，沿用原有四个事件层。

```mermaid
flowchart TD
    A[交流与通知入库] --> M[现有主会话调度]
    M --> D[用户参与的会话回合结束]
    B[感知输入] --> P[过滤与活动投影]
    P --> K[感知 Agent 发布黑板]
    D --> S[(近期动态)]
    P --> S
    S --> A1[有新动态且间隔满 4 小时]
    A1 --> W
    C[当前时间] --> T[定时复查到期]
    R[(共享日程表)] --> T
    T --> W[(持久化候选队列)]
    W --> G[按账号调度与权限检查]
    G --> X[支援 Agent]
    X --> I[静默投递或补充「为你」资料]
    X --> F[(支援计划 support/plan.md)]
    X --> |安排工作| R
    M --> |安排工作| R
    R --> |主 Agent 日程到点| M
    M --> J[主 Agent 决定如何推进]
    J --> U[交流、发文件或调用已授权工具]
    J --> Y[延后或静默结束]
```

| 现有位置 | 可复用的行为 | 改动要点 |
|---|---|---|
| [EventGateway](../src/purin/events/ingress/gateway.py) | 提交后轻量唤醒、重复回执识别 | 回调只有 `source, user_id`，将它当作提前检查的提示。可靠性由 SQLite 保证 |
| [TimelineStore._project_activity](../src/purin/events/storage/repositories/timeline.py) | 过滤、活动版本、延迟处理后的投影 | 只从有效的规范变化构造白名单字段，独立于感知积分桶 |
| [SessionStore._complete_run](../src/purin/events/storage/repositories/sessions.py) | 一个主会话运行可以吸收多条输入，也可以静默结束 | 根据被接纳的用户输入生成一次“回合结束”，不按每条助手输出触发 |
| [日常感知摘要](../src/purin/events/runtime/support_perception.py) | 读取当前账号已获授权的近期活动 | 对应用、窗口标题与阅读进度等线索做筛选和合并，排除键入内容及原始屏幕 |
| [AccountWorkerLoop](../src/purin/events/runtime/account_worker.py)、[AgentRunStore.track](../src/purin/events/storage/repositories/agent_runs.py) | 用户级唤醒、退避、租约校验、运行轨迹、提交回调 | 新增支援角色，分开执行快速匹配和异步模型调用 |
| [ToolFactory](../src/purin/application/tool_factory.py)、[工具注册表](../src/purin/agent/tools/registry.py) | 会话绑定、时间、检索 | `support()` 提供时间和获准的网络工具，支援 Worker 组装统一工具集 |

## 3. 支援计划和唤醒入口

`support/plan.md` 只记录仍值得跟进的问题、进展和下一步。写计划不会设置复查时间、发送消息或发布卡片。支援 Agent 需要定时复查时使用 `schedule_write`，有值得保存的资料时使用 `user_inbox_write`。

在「调度中心 → 日程表」可以管理单条安排。下列入口共用支援运行队列。

| 入口 | 何时检查 | 限制模型调用的办法 |
|---|---|---|
| 自主发现 | 新对话结束后默认等 90 秒（`dialogue_delay`），新获准感知信号默认等 30 秒（`merge_seconds`） | 按会话合并近 7 天的新动态，距启用或上一次自主发现至少 4 小时 |
| 工具回执 | 兼容旧版未读的设备或工具结果 | 按原运行所属会话处理 |
| 定时工作 | 指定时刻、每天或每周选定日期的本地时间 | 到点时核对暂停状态和有效期。观察模式只记录到点情况 |

服务启动本身不会触发模型。没有新动态、工具回执或到期复查时，支援 Agent 保持安静。

## 4. 自主发现的数据来源

主会话结束时，程序记录已接纳的用户输入引用。用户允许感知时，支援 Agent 可以查看经过筛选的近期活动，例如应用使用、窗口标题和阅读进度。位置数据还需单独授权。查询时可检索同一账号下不同设备的获准活动。

这些记录用于判断近期是否有新动态、生成摘要和回查线索。定时工作独立计算下次运行时间。阅读到末页、切换应用、到达某地、结束聊天或其他日程到点，都不会触发一条自定义规则。

## 5. 时间规则

| 复查方式 | 创建时填写 | 示例 |
|---|---|---|
| 指定时刻 | `trigger_at`，必须包含时区 | `2026-12-20T09:00:00+08:00` |
| 每天 | `daily_time`，使用账号本地时间 | `19:30` |
| 每周指定日 | `daily_time` 和 `weekdays`，周一为 1，周日为 7 | `10:00` 和 `[2, 6]` |

单次工作执行后结束。周期工作按账号时区计算，跳过夏令时不存在的分钟，时钟回拨时只选第一次。可用 `until_at` 指定截止时间。

重启后只考虑最近一次到点的时间。周期工作和支援日程默认允许迟到 10 分钟。过期时跳过这次复查，重复规则仍会排到下一次。

## 6. Agent 怎样自己编写和维护规则

### 6.1 给模型的工具

通过 [Tool](../src/purin/agent/core/tools.py) 的 Pydantic 参数模型生成工具定义。每个工具闭包绑定 `user_id`、可用会话、`run_id`、来源权限及当前运行的暂存区。模型不自行选择账号。

所有唤醒方式共用下面的工具。全量配置有 12 个工具，关闭联网后不提供网络工具。只有 `proactive` 允许给主 Agent 安排工作，`observe` 不运行支援模型。支援 Agent 可以维护支援计划，跟进卡片仍需用户明确委托。

`event_query` 是主 Agent、感知 Agent 和支援 Agent 共用的只读工具。它在当前账号下查询全部可见历史，包括不同设备和会话中的交流、获准感知、通知和导入记录。聊天命中附带原对话中半小时内紧随的至多两条消息。结果先返回片段，可通过 `ref` 和 `cursor` 继续阅读。支援 Agent 沿用授权期、有效期和隐私筛选。后台运行日志只保存查询命中和上下文条数。详见[查询示例](support-agent-usage.md#查询历史)。

| 工具 | 输入与输出 | 用途 |
|---|---|---|
| `schedule_read`、`schedule_write`、`schedule_edit` | 查阅、新建、修改或取消当前会话的日程 | 两个 Agent 可分别给自己或对方安排工作，支援端不能给设备发通知 |
| `user_inbox_write` | 主 Agent 和支援 Agent 共用，向本会话的「为你」投递资料或用户委托的跟进卡片 | 静默投递，写入即时生效 |
| `user_inbox_read` | 分页查看「为你」，用 `id` 读取详情 | 不改变用户已读状态 |
| `user_inbox_edit` | 通过 `id` 和 `expected_version` 更新部分字段 | 保留归档和阅读状态，用户暂停的卡片禁止更新 |
| `event_query` | 查看近期记录或按关键词回查 | 核对问题背景、尝试过的办法和后续进展 |
| `memory_read` | 只读查询获准的长期记忆 | 了解相关项目和偏好 |
| `memory_edit` | `path` 和 `edits`，每项包含 `old_text` 和 `new_text` | 局部修改计划或笔记。原文须唯一且互不重叠，任一处匹配失败就整批不写入 |
| `memory_write` | `path` 和完整 `content` | 新建或重写 `support/plan.md` 或 `note/` 下的 Markdown 笔记 |
| `time_query` | 查询时间 | 核对当前时间与复查安排 |
| `web_search`、`web_fetch` | 搜索公开资料、查阅网页 | 按需核实依据，受联网授权限制 |

计划、笔记和「为你」每次写入时校验当前运行、授权及用户输入，成功后立即保存。支援日程先返回 `staged`，在本次运行成功、版本和授权有效时提交。

### 6.2 如何管理日程

`schedule_write` 填写标题 `title`、工作说明 `content` 和执行时间。工作接收方 `recipient` 可选 `main` 或 `support`，默认自己。主 Agent 可用 `action="notify_device"` 设置单次或周期设备提醒。支援 Agent 只能查询本会话的工作安排，且只能修改自己创建的日程。

### 6.3 一次完整的工具往返

主 Agent 为支援 Agent 安排每周六 10:00 复查学习进度，调用 `schedule_write`。

```json
{
  "title": "复查事务学习进度",
  "content": "核对阅读进度。如果已经读完，准备一道项目练习题。",
  "recipient": "support",
  "daily_time": "10:00",
  "weekdays": [6]
}
```

返回的 `schedule_id` 用于查阅、修改或取消，`item.trigger_at` 是下次执行时间。支援 Agent 自己写日程时会收到 `staged=true`，整轮成功后生效。

## 7. 修改、暂停和停止日程

用 `schedule_edit` 修改内容和时间，传 `pause=true` 暂停或 `delete=true` 取消。可用 `expected_version` 核对日程的 `revision`。后台「调度中心 → 日程表」展示安排方向、下次时间、最近执行记录。用户在后台暂停的安排只能由用户恢复。

## 8. 运行时、并发和恢复

统一调度器在事务中分发到期日程并更新下次时间。交给支援 Agent 的工作独立入队。交给主 Agent 的工作通过 `schedule.due` 进入主会话。自主发现单独检查近期动态。

执行前与提交前均核对支援开关、当前日程版本和有效期。模型调用期间不持有写事务。运行失败时，已写入的计划、笔记和「为你」内容保留。默认每次最多 16 轮模型调用，已有写入或耗尽轮数后不自动重跑。

## 9. SQLite 状态设计与迁移

| 数据 | 保存位置 |
|---|---|
| 近期活动、运行队列、执行记录 | `support_signals`、`support_candidates`、`agent_runs` |
| 日程与执行记录 | `schedules`、`schedule_runs` |
| 「为你」资料与跟进卡片 | `user_materials`、`user_followups`，按账号和会话隔离 |

[升级到 v65](../src/purin/events/storage/schema.py) 时移除旧任务表、任务偏好和关联字段。升级会取消旧任务的待执行复查，并停用受暂停、到期或限制影响的规则和交接。已有投递的正文、版本、阅读及归档状态随原记录保留。支援计划仍从记忆目录读取，升级不会将历史任务写入计划。

v66 将旧定时工作并入日程表，保留原有版本资料和已停用状态。v67 将历史通讯表归档，取消未送达的旧消息，保留日程、「为你」和运行历史。新库不再创建旧通讯表。

## 10. 长期上下文和行动记录

支援 Agent 每次从新会话开始。它和其他 Agent 共用用户画像、笔记和共享黑板，自己维护一份近期计划。

### 10.1 支援计划

后台「Agent 记忆」在「共享黑板」下方显示「支援计划」。支援 Agent 可直接根据启动时提供的 `support/plan.md` 全文，用 `memory_edit` 修改个别事项。计划被他人更新时会保留新版本。已完成的事项移出计划，详细过程写进 `note/` 下的 Markdown 笔记。修改已有笔记前先用 `memory_read` 查阅。

```markdown
# 支援计划

- ESP32 换线后仍烧录超时，下一步确认开发板型号和下载模式。
```

每件事一行，写入后立即保存。保存前核对原文件，遇到并发修改会保留现有文件。升级时旧关注文件和每日记录移至记忆目录的 `.trash/`，已有计划保留。定时工作、跟进状态、行动和反馈保存在 SQLite，后台的状态变化不会改写计划。

### 10.2 每次唤醒怎样拼上下文

后台按以下顺序展示。基础提示词作为系统指令，其余六段作为本轮工作资料。

| 输入 | 内容 |
|---|---|
| 基础提示词 | 内置 `SUPPORT_SYSTEM_PROMPT` |
| 用户画像 | 原有的简短用户信息与偏好 |
| 记忆概览 | `note/` 内所有笔记的标题、路径、日期和摘要，标出归档或过期状态 |
| 本次唤醒 | 时间和原因、到期日程详情、工具回执 |
| 共享黑板 | `blackboard/shared.md` 全文 |
| 支援计划 | `support/plan.md` 全文 |
| 最近事项 | 本会话「为你」中可见的资料与跟进卡片，包含阅读、归档或跟进状态 |

四层事件通过 `event_query` 回查。用户的暂停、屏蔽等限制仍由程序执行。查看概览不会改变已读状态。投递到「为你」的资料不会自动生成消息或通知。

## 11. 日程协作

两个 Agent 共用会话日程。主 Agent 通过 `recipient="support"` 分配定时工作。支援 Agent 在主动模式下可用 `recipient="main"` 安排主 Agent 跟进。

支援 Agent 安排给主 Agent 的日程使用 `when_idle`，在主会话空闲时处理。仅因这类日程唤醒时，主 Agent 可以查询日程和「为你」，在允许联系的时段发送聊天回复或即时文字通知，也可以静默结束。它不能借这次唤醒发起异步提问、发送附件或继续排期。

## 12. 工程落点和配置

### 12.1 已接入模块

| 入口 | 职责 |
|---|---|
| [events/core/support.py](../src/purin/events/core/support.py) | 时间参数校验、时区计算、时间槽和去重指纹 |
| [support.sql](../src/purin/events/storage/support.sql) 与 [repositories/support.py](../src/purin/events/storage/repositories/support.py) | 账号状态、信号、候选、行动与统计 |
| [schedules.py](../src/purin/events/storage/repositories/schedules.py) | 统一到期分发、循环时间和执行记录 |
| [support_discovery.py](../src/purin/events/storage/repositories/support_discovery.py) | 近期动态检查 |
| [support_worker.py](../src/purin/events/runtime/support_worker.py) | 账号循环、上下文、用量统计、租约和 Markdown 发布 |
| [agent/tools/support.py](../src/purin/agent/tools/support.py) | 支援计划、笔记、「为你」和日程的工具装配 |
| [conversation/schedule.py](../src/purin/agent/tools/conversation/schedule.py) | 两个 Agent 共用的日程工具 |
| [调度中心](../src/purin/interfaces/admin/templates/fragments/dispatch.html) | 查看日程、执行情况和投递内容 |

### 12.2 原有模块修改清单

| 位置 | 建议变更 |
|---|---|
| [config/models.py](../src/purin/config/models.py) | 添加 `SupportAgentSettings` 和 `EventSettings.support_agent`，默认开启主动支援，设置联系间隔、支援日程数量、信号授权和允许的主会话唤醒策略 |
| [config/api_keys.py](../src/purin/config/api_keys.py)、[application/models.py](../src/purin/application/models.py)、[application/setup.py](../src/purin/application/setup.py) | 增加 `support` 模型槽和 `ModelSet.support_model`，可继承主模型配置。保持密钥槽隔离，设置页展示模型调用范围和可能费用 |
| [application/runtime.py](../src/purin/application/runtime.py)、[application/service.py](../src/purin/application/service.py) | 在 `create_scheduler` 中构造 Worker，绑定 `activity.observe("support")` 与专用 `ToolFactory.support`，有独立开关 |
| [events/runtime/scheduler.py](../src/purin/events/runtime/scheduler.py) | 扩展构造参数、`_enabled_workers`、`_wake_consumer`、重试与健康状态。重用后台任务监督机制 |
| [events/storage/sqlite.py](../src/purin/events/storage/sqlite.py)、[时间线](../src/purin/events/storage/repositories/timeline.py)、[会话](../src/purin/events/storage/repositories/sessions.py)、[感知发布](../src/purin/events/storage/repositories/perception_agent.py) | 按第 4 节追加信号并处理接管恢复。禁用时不增加模型调用及支援数据收集 |
| [日程事件](../src/purin/events/core/schedule.py)、[会话执行](../src/purin/events/runtime/session.py) | 标识支援 Agent 安排的日程，按唤醒来源提供工具 |
| [application/agent_architecture.py](../src/purin/application/agent_architecture.py)、[历史视图](../src/purin/events/storage/history.py)、[管理路由](../src/purin/interfaces/admin/routes.py)、[admin-ui](../admin-ui/) | 增加角色、输入来源、行动历史、规则管理和时间预览视图。检查现有“非记忆即感知”的二选一分支 |
| [memory](../src/purin/memory/)、[记忆工具](../src/purin/agent/tools/memory/) | 目录、检索范围、读写授权、脱敏、版本冲突与恢复，防止支援材料进入主 Agent 常驻上下文 |

### 12.3 建议配置

以下配置可合并到现有设置中。默认开启主动支援，可以切换为只准备或只观察。首版沿用按用户建立的记忆目录，无需强制启用感知模型。感知授权独立核验，关闭后不向历史查询提供设备感知信号。

```json
{
  "events": {
    "support_agent": {
      "enabled": true,
      "model": null,
      "mode": "proactive",
      "poll_interval": 15,
      "max_turns": 16,
      "model_timeout": 60,
      "max_rules": 20,
      "min_contact_interval_s": 10800,
      "quiet_hours": {"start": "22:30", "end": "08:00"},
      "allow_perception": false,
      "allow_location": false,
      "allow_web": true
    }
  }
}
```

`mode` 提供 `observe`（只记录支援日程到点情况）、`prepare_only`（静默准备资料并维护自己的日程）和 `proactive`（还可以给主 Agent 安排日程）。

联网检索需要同时开启 `events.support_agent.allow_web` 和 `tools.web.enabled`。检索时只提交必要的公开关键词，避免对外发送用户姓名、位置、私密笔记和完整日程。

### 12.4 管理后台

「调度中心」展示双方日程和投递内容。「Agent 记忆」可以查看支援计划。「Agent 运行」可以查看实际运行。「Agent 架构」展示当前模式、提示词和工具。

健康检查提供 `last_signal_at`、`last_match_at`、`last_run_at`、`next_due_at`、`pending_candidates`、`blocked_reason` 和 `retrying`。

## 13. 实施顺序与验收

[定时工具测试](../tests/test_agent_calendar.py) 覆盖一次、每天和按周复查，拒绝事件参数，验证版本、暂停、去重、会话隔离及旧规则兼容。[支援集成测试](../tests/test_support.py) 验证重启、过期、夏令时和日程调度。[自主跟进测试](../tests/test_support_research.py) 验证发现线索后设定时间，到点再复查。

在仓库根目录运行以下命令。需要 Python 3.12+、项目已有的 Pydantic 和时区数据。使用 Windows 项目虚拟环境时也可直接调用 `.venv\Scripts\python.exe`。

```powershell
uv run --locked python docs/examples/support/rule_demo.py
```

[离线演示](examples/support/rule_demo.py) 用固定时钟检查[三类时间规则](examples/support/rules.json)的下一次复查时间和迟到边界，无需连接模型或设备。
