"""Perception's system prompt uses a budgeted, account-local directory index."""

import asyncio
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

from purin.agent import AssistantMessage
from purin.agent.core.activity import AgentActivity
from purin.application.agent_architecture import AgentArchitecture
from purin.application.runtime import create_scheduler
from purin.config.models import AppConfig
from purin.events.core.types import Device, EventInput
from purin.events.ingress import EventGateway
from purin.events.runtime.memory_diaries import daily_index
from purin.events.runtime.perception_agent import DAILY_INDEX_HEADING
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault, build_memory_prompt
from purin.memory.prompt import DefaultPromptBudgets
from purin.memory.security import CURRENT_PATH

TODAY = date(2026, 12, 22)


def write(vault, path, text):
    file = vault.root / path
    file.parent.mkdir(exist_ok=True, parents=True)
    file.write_text(text, encoding="utf8")
    return file


def test_recursive_index_excludes_current_and_refreshes_on_disk(tmp_path):
    vault = MemoryVault(tmp_path)
    vault.initialize()
    write(vault, CURRENT_PATH, "CURRENT_ONLY")
    write(vault, "support/plan.md", "SUPPORT_ONLY")
    write(vault, "note/work.md", "NOTE_ONLY")
    budget = DefaultPromptBudgets()
    assert not daily_index(vault, TODAY, budget)
    old = write(
        vault,
        "perception/过去/一/二/2026-12-20.md",
        "---\ntitle: 实验\nsummary: 改版完成\nstatus: archived\n---\n正文不应重复",
    )
    write(
        vault, "perception/专题/线索.md", "# 自建标题\n\n## 今日概览\n继续查资料\n\n很长的其他细节"
    )
    write(vault, "perception/专题/current.md", "---\nexpires_at: 2026-12-01\n---\n关联记录")
    write(vault, "perception/其他.md", '---\nsummary: ""\n---\n## 今日概览\n补记昨日进展')
    write(vault, "perception/敏感.md", "---\nsummary: 密码：sample-secret\n---\n")
    write(vault, "perception/2026-12-22.md", "今日第一条")
    index = daily_index(vault, TODAY, budget)
    assert "过去/一/二/2026-12-20.md" in index and "实验" in index and "改版完成" in index
    assert "已归档" in index and "已过期" in index
    assert "自建标题" in index and "继续查资料" in index
    assert "关联记录" in index and "今日第一条" in index and "补记昨日进展" in index
    assert "敏感信息已隐藏" in index
    for private in (
        CURRENT_PATH,
        "CURRENT_ONLY",
        "SUPPORT_ONLY",
        "NOTE_ONLY",
        "正文不应重复",
        "很长的其他细节",
        "sample-secret",
    ):
        assert private not in index
    assert "改版完成" not in build_memory_prompt(vault).text
    assert "NOTE_ONLY" in build_memory_prompt(vault).text
    old.write_text("补充新观察", encoding="utf8")
    refreshed = daily_index(vault, TODAY, budget)
    assert "补充新观察" in refreshed and "改版完成" not in refreshed
    old.rename(old.with_name("整理后.md"))
    moved = daily_index(vault, TODAY, budget)
    assert "整理后.md" in moved and "2026-12-20.md" not in moved


def test_daily_index_fits_whole_entries_and_prioritizes_recent_days(tmp_path):
    vault = MemoryVault(tmp_path)
    vault.initialize()
    for day in range(19, 23):
        write(vault, f"perception/2026-12-{day}.md", "示例" * 400)
    index = daily_index(vault, TODAY, DefaultPromptBudgets(max_index_bytes=600))
    assert "2026-12-22.md" in index and "2026-12-21.md" not in index
    assert len(index.encode()) <= 600 and "已省略 3 条日常记录" in index
    index = daily_index(vault, TODAY, DefaultPromptBudgets(max_index_entries=2))
    assert index.index("2026-12-22.md") < index.index("2026-12-21.md")
    assert "已省略 2 条日常记录" in index and "memory_read" in index


def test_perception_request_matches_preview_and_keeps_original_index(tmp_path):
    cfg = AppConfig.model_validate(
        {
            "events": {
                "memory": {
                    "user_dirs": {"u": "user", "other": "other"},
                    "prompt_budgets": {"max_index_entries": 1},
                }
            }
        }
    )
    captured = []

    class Model:
        async def stream(self, context):
            captured.append(context)
            yield AssistantMessage("OK")

    async def run(store):
        gateway = EventGateway(store)
        gateway.register_device(Device(device_id="pc", user_id="u"))
        gateway.register_conversation("room", "u")
        scheduler = create_scheduler(
            cfg.events, gateway, lambda _: None, main_model=Model(), base_dir=tmp_path
        )
        activity = AgentActivity()
        worker = scheduler.perception_worker
        worker.activity = activity.observe("perception")
        arch = AgentArchitecture(
            SimpleNamespace(
                scheduler=scheduler, gateway=gateway, config=cfg, agent_activity=activity
            )
        )
        vault = scheduler.memory_vaults["u"]
        write(scheduler.memory_vaults["other"], "perception/other.md", "NOT_MY_RECORD")
        write(vault, CURRENT_PATH, "ONLY_CURRENT")
        write(vault, "perception/2026-12-20.md", "OLDER")
        latest = write(vault, "perception/自设/2026-12-21.md", "PREVIOUS_DAY")
        preview = await arch.inspect("perception", request_id=None, conversation="room")
        now = store.now_utc()
        store.append(
            EventInput(
                device_id="pc",
                producer_event_id="sample",
                layer="perception",
                conversation_id="room",
                type="state.observed",
                occurred_at=now,
                payload={
                    "subject": "device:pc",
                    "state_key": "desktop.window_span",
                    "value": {
                        "foreground_app": "editor",
                        "window_title": "项目文本",
                        "started_at": (now - timedelta(seconds=60)).isoformat(),
                        "ended_at": now.isoformat(),
                        "duration_seconds": 60,
                    },
                },
            )
        )
        worked, _ = await worker.process_user("u", force=True)
        assert worked
        prompt = captured[0].system_prompt
        assert preview["assembled_prompt"] == prompt
        body = prompt.split(DAILY_INDEX_HEADING)[1]
        assert "PREVIOUS_DAY" in body and "已省略 1 条日常记录" in body
        assert all(s not in body for s in ("ONLY_CURRENT", CURRENT_PATH, "NOT_MY_RECORD", "OLDER"))
        assert "ONLY_CURRENT" in captured[0].messages[0].text
        latest.write_text("UPDATED_DAY", encoding="utf8")
        request = activity.requests("perception")[0]
        actual = await arch.inspect("perception", request_id=request.id, conversation=None)
        assert actual["assembled_prompt"] == prompt
        assert actual["prompt_sections"][1]["title"] == "日常记录索引"
        assert actual["prompt_sections"][1]["content"] == body
        new = await arch.inspect("perception", request_id=None, conversation="room")
        assert (
            "UPDATED_DAY" in new["assembled_prompt"]
            and "PREVIOUS_DAY" not in new["assembled_prompt"]
        )

    with SQLiteStore(
        clock=lambda: datetime(2026, 12, 22, 4, tzinfo=UTC),
        records_storage_path=tmp_path / "records",
    ) as store:
        asyncio.run(run(store))
