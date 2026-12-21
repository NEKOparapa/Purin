"""Role directories are defaults for existing tools, independent of memory paths."""

import asyncio
from pathlib import Path

import pytest

from purin.agent import AssistantMessage, ToolCall, ToolResultMessage
from purin.agent.workspace import Workspaces
from purin.application.agents import create_background_manager, create_runner
from purin.application.models import ModelSet
from purin.config.bootstrap import initial_config
from purin.config.manager import load_config, save_config
from purin.config.models import AppConfig


def test_new_install_and_examples_enable_all_host_tools(tmp_path):
    expected = ["read", "write", "edit", "exec"]
    config = tmp_path / "settings.json"
    save_config(initial_config(), config)
    assert load_config(config).tools.enabled == expected
    for name in ("settings", "interfaces", "audio"):
        path = Path(__file__).parents[1] / "config" / f"{name}.example.json"
        assert load_config(path).tools.enabled == expected


def test_main_and_both_subagent_types_share_relative_paths(tmp_path):
    cfg = AppConfig.model_validate({
        "tools": {"cwd": ".", "enabled": ["write"]},
        "subagents": [{"name": "preset", "tools": {"cwd": "unused", "enabled": ["write"]}}],
    })
    original = Path.cwd()
    root = tmp_path / "workspaces" / "local" / "main"
    paths = iter(("main.txt", "dynamic.txt", "preset.txt", "../outside.txt"))
    written = []

    class Model:
        async def stream(self, context):
            assert context.system_prompt.count(str(root)) == 1
            if isinstance(context.messages[-1], ToolResultMessage):
                assert not context.messages[-1].is_error
                written.append(context.messages[-1])
                yield AssistantMessage("完成")
                return
            call = ToolCall("w", "write", {"path": next(paths), "content": "ok"})
            yield AssistantMessage("", tool_calls=(call,))

    async def run():
        models = ModelSet(Model(), {"preset": Model()})

        async def publish(state):
            pass

        manager = create_background_manager(
            cfg, models, base_dir=tmp_path, notification_publisher=publish
        )
        try:
            await create_runner(cfg, models.main, base_dir=tmp_path).run("写入文件")
            for agent in ("dynamic", "preset", "dynamic"):
                task_id = manager.start(agent, "写入文件", system_prompt="附加指令")
                state = await manager.wait(task_id)
                assert state.status != "error", state.error
        finally:
            await manager.aclose()

    asyncio.run(run())
    assert len(written) == 4
    assert Path.cwd() == original
    assert {p.name for p in root.iterdir()} == {"main.txt", "dynamic.txt", "preset.txt"}
    assert (root.parent / "outside.txt").read_text() == "ok"
    assert not (tmp_path / "unused").exists()


def test_account_and_role_defaults(tmp_path):
    root = tmp_path / "workspaces"
    workspaces = Workspaces(root)
    main = workspaces.for_role("a", "main")
    assert main == workspaces.for_role("a", "subagent")
    assert main != workspaces.for_role("a", "support")
    assert main != workspaces.for_role("b", "main")
    assert workspaces.for_role("../a", "main").path.parent.parent == root
    for role in ("perception", "memory"):
        with pytest.raises(ValueError):
            workspaces.for_role("a", role)
    with pytest.raises(ValueError):
        Workspaces(root, memory_roots=(root / "memory",))
