"""前台委派、后台任务及子 Agent 配置。"""

from purin.agent.tools.subagent.background import (
    BackgroundNotificationPublisher,
    BackgroundSubagentEvent,
    BackgroundSubagentListener,
    BackgroundSubagentManager,
    BackgroundTaskState,
    SubagentControlInput,
    SubagentStatusInput,
)
from purin.agent.tools.subagent.foreground import (
    DEFAULT_DYNAMIC_SUBAGENT_NAME,
    DEFAULT_DYNAMIC_SUBAGENT_PROMPT,
    SubagentConfig,
    SubagentEvent,
    SubagentInput,
    SubagentListener,
    SubagentTask,
    create_subagent_tool,
)

__all__ = [
    "DEFAULT_DYNAMIC_SUBAGENT_NAME",
    "DEFAULT_DYNAMIC_SUBAGENT_PROMPT",
    "BackgroundNotificationPublisher",
    "BackgroundSubagentEvent",
    "BackgroundSubagentListener",
    "BackgroundSubagentManager",
    "BackgroundTaskState",
    "SubagentConfig",
    "SubagentControlInput",
    "SubagentEvent",
    "SubagentInput",
    "SubagentListener",
    "SubagentStatusInput",
    "SubagentTask",
    "create_subagent_tool",
]
