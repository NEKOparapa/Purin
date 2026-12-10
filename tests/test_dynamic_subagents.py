import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path

from purin.agent import AgentContext, AssistantMessage, ModelEvent, ToolContext
from purin.agent.tools import (
    DEFAULT_DYNAMIC_SUBAGENT_NAME,
    DEFAULT_DYNAMIC_SUBAGENT_PROMPT,
    BackgroundTaskState,
    SubagentConfig,
    SubagentControlInput,
    SubagentInput,
    SubagentTask,
    create_subagent_tool,
)
from purin.application.agents import create_background_manager
from purin.application.models import ModelSet
from purin.config.models import AppConfig


class RecordingModel:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        user_text = context.messages[-1].text if context.messages else ""
        self.calls.append((context.system_prompt, user_text))
        yield AssistantMessage(text=f"done:{user_text}")


def test_foreground_dynamic_subagent_custom_roles_and_prompts() -> None:
    model = RecordingModel()
    default_agent = SubagentConfig(
        DEFAULT_DYNAMIC_SUBAGENT_NAME,
        model,
        system_prompt=DEFAULT_DYNAMIC_SUBAGENT_PROMPT,
    )
    tool = create_subagent_tool(default_agent=default_agent)

    async def run() -> None:
        # 单任务模式：省略 agent 时自动使用默认角色名
        single = await tool.execute(
            SubagentInput(task="整理今日待办", system_prompt="按优先级输出三条"),
            ToolContext("call-1", 1),
        )
        assert not single.is_error
        single_results = json.loads(single.content)["results"]
        assert single_results[0]["agent"] == DEFAULT_DYNAMIC_SUBAGENT_NAME
        assert single_results[0]["output"] == "done:整理今日待办"

        # 并行多任务模式：自定义多个不同角色与指令
        batch = await tool.execute(
            SubagentInput(
                tasks=[
                    SubagentTask(
                        agent="日志排查员",
                        system_prompt="重点提取报错堆栈",
                        task="检查运行日志",
                    ),
                    SubagentTask(
                        agent="资料检索员",
                        task="核对接口字段",
                    ),
                ]
            ),
            ToolContext("call-2", 1),
        )
        assert not batch.is_error
        batch_results = json.loads(batch.content)["results"]
        assert [item["agent"] for item in batch_results] == ["日志排查员", "资料检索员"]

    asyncio.run(run())
    assert len(model.calls) == 3
    first_prompt, _ = model.calls[0]
    assert first_prompt.startswith(DEFAULT_DYNAMIC_SUBAGENT_PROMPT)
    assert f"当前委派角色：{DEFAULT_DYNAMIC_SUBAGENT_NAME}" in first_prompt
    assert "角色指令：\n按优先级输出三条" in first_prompt

    prompts_by_task = {task_text: sys_prompt for sys_prompt, task_text in model.calls[1:]}
    assert "当前委派角色：日志排查员" in prompts_by_task["检查运行日志"]
    assert "角色指令：\n重点提取报错堆栈" in prompts_by_task["检查运行日志"]
    assert "当前委派角色：资料检索员" in prompts_by_task["核对接口字段"]
    assert "角色指令：" not in prompts_by_task["核对接口字段"]


def test_background_manager_works_without_predefined_subagents(tmp_path: Path) -> None:
    cfg = AppConfig.model_validate(
        {
            "interfaces": {"http": {"enabled": True, "port": 0}},
            "tools": {"cwd": ".", "enabled": ["read"], "web": {"enabled": False}},
            "subagents": [],
        }
    )
    model = RecordingModel()
    published: list[BackgroundTaskState] = []

    async def publish(state: BackgroundTaskState) -> None:
        published.append(state)

    async def run() -> None:
        manager = create_background_manager(
            cfg,
            ModelSet(model, {}),
            base_dir=tmp_path,
            notification_publisher=publish,
        )
        async with manager:
            tools = {t.name: t for t in manager.tools}
            assert set(tools) == {"subagent_status", "subagent_control"}
            res = await tools["subagent_control"].execute(
                SubagentControlInput(
                    action="start",
                    agent="代码审查员",
                    system_prompt="只列出高风险问题",
                    task="审查配置加载模块",
                ),
                ToolContext("bg-call-1", 1),
            )
            assert not res.is_error
            started = json.loads(res.content)["tasks"]
            assert len(started) == 1
            assert started[0]["agent"] == "代码审查员"
            await manager.wait_until_idle()

    asyncio.run(run())
    assert len(published) == 1
    assert published[0].agent == "代码审查员"
    assert published[0].status == "completed"
    assert published[0].output == "done:审查配置加载模块"
    assert "当前委派角色：代码审查员" in model.calls[0][0]
    assert "角色指令：\n只列出高风险问题" in model.calls[0][0]
