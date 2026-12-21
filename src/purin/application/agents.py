"""按配置创建主 Agent、子 Agent、上下文管理器和基础工具。"""

from collections.abc import Sequence
from pathlib import Path
from typing import Any, Literal

from purin.agent import AgentRunner, Message, Model, Tool
from purin.agent.context import (
    ContextBudget,
    ContextManager,
    MainContextManager,
    ModelSummarizer,
    SubagentContextManager,
)
from purin.agent.core.activity import AgentActivity, RoleActivity
from purin.agent.tools import (
    DEFAULT_DYNAMIC_SUBAGENT_NAME,
    DEFAULT_DYNAMIC_SUBAGENT_PROMPT,
    BackgroundNotificationPublisher,
    BackgroundSubagentManager,
    SubagentConfig,
    create_builtin_tools,
)
from purin.agent.workspace import Workspace, Workspaces
from purin.application.models import ModelSet
from purin.application.paths import _path
from purin.config.models import (
    AppConfig,
    ConfigError,
    ContextSettings,
    SubagentSettings,
    ToolsSettings,
)


def create_context_manager(
    settings: ContextSettings,
    model: Model,
    *,
    role: Literal["main", "subagent"] = "main",
) -> ContextManager | None:
    if not settings.enabled:
        return None
    manager = MainContextManager if role == "main" else SubagentContextManager
    return manager(
        ContextBudget(
            context_window=settings.context_window,
            reserve_tokens=settings.reserve_tokens,
            keep_recent_tokens=settings.keep_recent_tokens,
            max_summary_tokens=settings.max_summary_tokens,
        ),
        ModelSummarizer(
            model,
            input_limit=settings.summary_input_limit,
            timeout=settings.summary_timeout,
        ),
    )


def create_tools(
    settings: ToolsSettings, *, base_dir: str | Path = ".", workspace: Workspace | None = None
) -> tuple[Tool[Any], ...]:
    """Bind only enabled local tools to a role's default directory."""
    return create_builtin_tools(
        workspace.path if workspace else _path(settings.cwd, base_dir),
        enabled=settings.enabled,
        shell=settings.shell,
        command_timeout=settings.command_timeout,
        max_output_bytes=settings.max_output_bytes,
        max_output_lines=settings.max_output_lines,
    )


def _default_workspace(config: AppConfig, base_dir: str | Path) -> Workspace:
    return Workspaces(_path(config.tools.cwd, base_dir) / "workspaces").for_role("local", "main")


def create_runner(
    config: AppConfig,
    model: Model,
    *,
    base_dir: str | Path = ".",
    workspace: Workspace | None = None,
    additional_tools: Sequence[Tool[Any]] = (),
    messages: Sequence[Message] = (),
    activity: RoleActivity | None = None,
) -> AgentRunner:
    """从快照创建独立主 Runner，自定义工具仍由应用显式注入。"""
    workspace = workspace or _default_workspace(config, base_dir)
    return AgentRunner(
        model,
        system_prompt=workspace.prompt(config.agent.system_prompt),
        tools=(*create_tools(config.tools, workspace=workspace), *additional_tools),
        messages=messages,
        activity=activity,
        max_turns=config.agent.max_turns,
        tool_timeout=config.agent.tool_timeout,
        model_timeout=config.agent.model_timeout,
        context_manager=create_context_manager(config.context, model),
        inbox_input_limit=config.context.context_window - config.context.reserve_tokens,
    )


def create_subagent(
    settings: SubagentSettings, model: Model, *, workspace: Workspace,
    activity: RoleActivity | None = None,
) -> SubagentConfig:
    """每次子任务创建独立压缩器，不共享主会话或其他子任务的摘要。"""

    def context_factory() -> ContextManager:
        manager = create_context_manager(settings.context, model, role="subagent")
        assert manager is not None
        return manager

    return SubagentConfig(
        settings.name,
        model,
        description=settings.description,
        system_prompt=workspace.prompt(settings.agent.system_prompt),
        tools=create_tools(settings.tools, workspace=workspace),
        max_turns=settings.agent.max_turns,
        tool_timeout=settings.agent.tool_timeout,
        model_timeout=settings.agent.model_timeout,
        timeout=settings.timeout,
        context_manager_factory=context_factory if settings.context.enabled else None,
        activity=activity,
    )


def _deduplicate_tools(tools: Sequence[Tool[Any]]) -> tuple[Tool[Any], ...]:
    seen: set[str] = set()
    unique: list[Tool[Any]] = []
    for tool in tools:
        if tool.name not in seen:
            seen.add(tool.name)
            unique.append(tool)
    return tuple(unique)


def create_dynamic_subagent(
    config: AppConfig,
    model: Model,
    *,
    base_dir: str | Path = ".",
    workspace: Workspace | None = None,
    additional_tools: Sequence[Tool[Any]] = (),
    activity: RoleActivity | None = None,
) -> SubagentConfig:
    """创建主 Agent 按需动态委派的默认子 Agent 模板。"""

    def context_factory() -> ContextManager:
        manager = create_context_manager(config.context, model, role="subagent")
        assert manager is not None
        return manager

    workspace = workspace or _default_workspace(config, base_dir)
    tools = _deduplicate_tools(
        (*create_tools(config.tools, workspace=workspace), *additional_tools)
    )
    return SubagentConfig(
        DEFAULT_DYNAMIC_SUBAGENT_NAME,
        model,
        description="由主 Agent 按需自定义角色名称与提示词，独立并发协助完成任务",
        system_prompt=workspace.prompt(DEFAULT_DYNAMIC_SUBAGENT_PROMPT),
        tools=tools,
        max_turns=config.agent.max_turns,
        tool_timeout=config.agent.tool_timeout,
        model_timeout=config.agent.model_timeout,
        timeout=180.0,
        context_manager_factory=context_factory if config.context.enabled else None,
        activity=activity,
    )


def create_background_manager(
    config: AppConfig,
    models: ModelSet,
    *,
    base_dir: str | Path = ".",
    workspace: Workspace | None = None,
    dynamic_tools: Sequence[Tool[Any]] = (),
    notification_publisher: BackgroundNotificationPublisher | None = None,
    activity: AgentActivity | None = None,
) -> BackgroundSubagentManager:
    if any(settings.name not in models.subagents for settings in config.subagents):
        raise ConfigError("子 Agent 缺少对应模型实例")
    workspace = workspace or _default_workspace(config, base_dir)
    default_agent = create_dynamic_subagent(
        config,
        models.main,
        workspace=workspace,
        additional_tools=dynamic_tools,
        activity=activity.observe("subagent:dynamic") if activity else None,
    )
    return BackgroundSubagentManager(
        [
            create_subagent(
                settings, models.subagents[settings.name], workspace=workspace,
                activity=activity.observe(f"subagent:{settings.name}") if activity else None,
            )
            for settings in config.subagents
        ],
        default_agent=default_agent,
        max_concurrency=config.background.max_concurrency,
        max_tasks=config.background.max_tasks,
        max_output_bytes=config.background.max_output_bytes,
        notification_publisher=notification_publisher,
    )
