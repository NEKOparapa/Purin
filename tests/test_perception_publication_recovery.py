import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from purin.agent import AgentContext, AssistantMessage, ModelEvent
from purin.config.models import PerceptionAgentSettings
from purin.events.core import Device
from purin.events.core.types import SchedulerBusyError
from purin.events.ingress import EventGateway
from purin.events.runtime.memory_diaries import apply_diary_marks, collect_diaries
from purin.events.runtime.perception_agent import (
    format_blackboard_document,
    merge_daily_markdown,
    parse_blackboard_text,
)
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault
from purin.memory.frontmatter import parse_frontmatter
from purin.memory.security import MAX_BLACKBOARD_BYTES, MAX_FILE_BYTES, SHARED_BLACKBOARD_PATH


@pytest.mark.parametrize("character", ["中", "🌙"], ids=["chinese", "emoji"])
def test_blackboard_byte_budget_includes_metadata(character: str) -> None:
    now = datetime(2026, 12, 8, 12, 34, 56, 987654, tzinfo=UTC)
    settings = PerceptionAgentSettings(max_blackboard_chars=4000)
    body = character * settings.max_blackboard_chars
    doc = format_blackboard_document(body, now=now, max_chars=settings.max_blackboard_chars)

    assert len(doc.encode("utf-8")) <= MAX_BLACKBOARD_BYTES
    metadata = parse_frontmatter(doc, path=SHARED_BLACKBOARD_PATH, modified=date.min)
    assert metadata.title == "共享黑板"
    assert metadata.summary == body[:100]
    assert metadata.updated_at == now.date()
    assert metadata.tags == ("blackboard",)
    assert metadata.sources == ("perception_agent",)
    snapshot = parse_blackboard_text(doc)
    assert snapshot.updated_at == now
    assert snapshot.body.startswith(character)
    assert body.startswith(snapshot.body.removesuffix("…"))


class _Model:
    def __init__(self, response: str = "新活动已处理") -> None:
        self.response = response
        self.calls = 0

    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        self.calls += 1
        yield AssistantMessage(self.response)


def test_restart_recovers_oversized_pending_board_once(tmp_path: Path) -> None:
    async def scenario() -> None:
        db = tmp_path / "events.sqlite3"
        vault = MemoryVault(tmp_path / "memory", timezone="UTC")
        vault.initialize()
        then = datetime(2026, 12, 8, 12, tzinfo=UTC)
        now = then + timedelta(days=1)
        model = _Model()
        settings = PerceptionAgentSettings(bucket_threshold=2, debounce_seconds=0)
        with SQLiteStore(db, clock=lambda: then) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="esp", user_id="user"))
            device = gateway.perception.connect("esp")
            await device.observe("device.state", "first", occurred_at=then)
            repo = store.perception_agent
            state = await repo.refresh_bucket("user", threshold=2)
            assert state.scored_seq > 0
            # Stage a legacy document after the model run committed but before file publication.
            board = format_blackboard_document("旧黑板", now=then, max_chars=4000)
            with repo.track_page("user", after_seq=0, through_seq=state.scored_seq) as run:
                run.stage_perception_publication(json.dumps({
                    "id": "a" * 32, "day": str(then.date()),
                    "blackboard": board + "记录🌙" * 1200 + "\n", "blackboard_base": None,
                    "daily_base": None, "summary": "昨日摘要", "overview": "昨日概览",
                    "entry": "旧活动已处理", "mode": "append",
                }))

        with SQLiteStore(db, clock=lambda: now) as store:
            worker = PerceptionWorker(store, {"user": vault}, model, settings, timezone="UTC")
            # Lose the acknowledgement after the files are saved, then retry the same publication.
            with patch.object(
                store.perception_agent, "finish_publication", side_effect=OSError("lost ack")
            ):
                with pytest.raises(OSError, match="lost ack"):
                    await worker.process_user("user")
            board, _ = vault.read_blackboard()
            assert len(board.encode("utf-8")) <= MAX_BLACKBOARD_BYTES
            snapshot = parse_blackboard_text(board)
            assert snapshot.updated_at == then
            assert snapshot.body.startswith("旧黑板")
            assert vault.read_text(f"note/daily/{then.date()}.md").count("旧活动已处理") == 1
            assert model.calls == 0

        with SQLiteStore(db, clock=lambda: now) as store:
            device = EventGateway(store).perception.connect("esp")
            await device.observe("device.state", "second", occurred_at=now)
            worker = PerceptionWorker(store, {"user": vault}, model, settings, timezone="UTC")
            worked, _ = await worker.process_user("user")
            assert worked and model.calls == 1
            assert store.perception_agent.pending_publication("user") is None
            latest = store.perception_agent.get_state("user")
            assert latest.processed_seq == latest.scored_seq > state.scored_seq
            assert parse_blackboard_text(vault.read_blackboard()[0]).body == "新活动已处理"
            assert vault.read_text(f"note/daily/{then.date()}.md").count("旧活动已处理") == 1
            assert vault.read_text(f"note/daily/{now.date()}.md").count("新活动已处理") == 1

    asyncio.run(scenario())


def test_restart_after_rotating_full_diary_and_replay_after_archive(tmp_path: Path) -> None:
    async def scenario() -> None:
        db = tmp_path / "events.sqlite3"
        vault = MemoryVault(tmp_path / "memory", timezone="UTC")
        vault.initialize()
        now = datetime(2026, 12, 8, 12, tzinfo=UTC)
        day = now.date()
        path = f"note/daily/{day}.md"
        older = f"note/daily/{day}.part-0001.md"
        rotated = f"note/daily/{day}.part-0002.md"
        await vault.write_perception_markdown(older, "更早的记录")
        source = merge_daily_markdown(
            "", today=day, summary="原摘要", overview="原概览", entry="旧活动", mode="append",
        )
        source += "x" * (MAX_FILE_BYTES - len(source.encode()))
        await vault.write_perception_markdown(path, source)
        original = vault.read_text(path)
        model = _Model()
        settings = PerceptionAgentSettings(bucket_threshold=2, debounce_seconds=0)
        write = vault.write_perception_markdown

        async def interrupted(target: str, content: str, **kwargs: Any) -> None:
            if target == path:
                raise OSError("disk unavailable")
            await write(target, content, **kwargs)

        with SQLiteStore(db, clock=lambda: now) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="esp", user_id="user"))
            await gateway.perception.connect("esp").observe("device.state", 1, occurred_at=now)
            worker = PerceptionWorker(store, {"user": vault}, model, settings, timezone="UTC")
            with patch.object(vault, "write_perception_markdown", side_effect=interrupted):
                with pytest.raises(OSError, match="disk unavailable"):
                    await worker.process_user("user")
            assert store.perception_agent.pending_publication("user") is not None
            assert vault.read_text(older) == "更早的记录"
            assert vault.read_text(rotated) == original
            assert not (vault.root / path).exists()

        later = now + timedelta(days=2)
        with SQLiteStore(db, clock=lambda: later) as store:
            worker = PerceptionWorker(store, {"user": vault}, model, settings, timezone="UTC")
            with patch.object(store.perception_agent, "finish_publication", side_effect=OSError):
                with pytest.raises(OSError):
                    await worker.process_user("user")
            assert vault.read_text(path).count(model.response) == 1
            review = collect_diaries(vault, later.date(), 2, 24000)
            assert "旧活动" in "".join(review.pages[rotated])
            assert model.response in review.evidence
            await apply_diary_marks(vault, review.manifest, lambda: None)
            assert vault.read_text(f"note/archive/daily/{day}.part-0002.md") == original
            assert not (vault.root / path).exists()

        with SQLiteStore(db, clock=lambda: later) as store:
            device = EventGateway(store).perception.connect("esp")
            await device.observe("device.state", 2, occurred_at=later)
            worker = PerceptionWorker(store, {"user": vault}, model, settings, timezone="UTC")
            worked, _ = await worker.process_user("user")
            assert worked and model.calls == 2
            assert store.perception_agent.pending_publication("user") is None
            assert not (vault.root / path).exists()
            assert vault.read_text(f"note/archive/daily/{day}.md").count(model.response) == 1
            assert vault.read_text(f"note/daily/{later.date()}.md").count(model.response) == 1

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "entry", ["无效\x00正文", "密钥\n: 示例", "长" * 45000],
    ids=["nul", "rejected-content", "oversized-entry"],
)
def test_invalid_document_fails_only_its_run(tmp_path: Path, entry: str) -> None:
    async def scenario() -> None:
        vault = MemoryVault(tmp_path / "memory", timezone="UTC")
        vault.initialize()
        now = datetime(2026, 12, 8, 12, tzinfo=UTC)
        path = f"note/daily/{now.date()}.md"
        await vault.write_perception_markdown(path, "已有记录")
        settings = PerceptionAgentSettings(bucket_threshold=2, debounce_seconds=0)
        model = _Model(
            f"<shared_blackboard_md>当前活动</shared_blackboard_md><daily_entry>{entry}</daily_entry>"
        )
        with SQLiteStore(tmp_path / "events.sqlite3", clock=lambda: now) as store:
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id="esp", user_id="user"))
            device = gateway.perception.connect("esp")
            worker = PerceptionWorker(store, {"user": vault}, model, settings, timezone="UTC")
            await device.observe("device.state", 1, occurred_at=now)
            await worker.process_user("user", force=True)
            assert store.perception_agent.pending_publication("user") is None
            assert vault.read_text(path) == "已有记录"
            model.response = "恢复后的新活动"
            await device.observe("device.state", 2, occurred_at=now)
            await worker.process_user("user", force=True)
            assert model.calls == 2
            assert vault.read_text(path).count(model.response) == 1
            runs = store._connection.execute(
                "SELECT status,error FROM agent_runs WHERE agent='perception' ORDER BY id"
            ).fetchall()
            assert [row["status"] for row in runs] == ["failed", "completed"]
            assert "感知发布失败" in runs[0]["error"] and entry not in runs[0]["error"]

    asyncio.run(scenario())


def test_bad_pending_document_requires_lease_and_does_not_log_content(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    async def scenario() -> None:
        vault = MemoryVault(tmp_path / "memory", timezone="UTC")
        vault.initialize()
        model = _Model()
        with SQLiteStore(tmp_path / "events.sqlite3") as store:
            with store.agent_runs.track("user", "perception", "activity") as run:
                run.stage_perception_publication('{"private": "DO_NOT_LOG"}')
            store.sessions.acquire_scheduler("current")
            worker = PerceptionWorker(
                store, {"user": vault}, model, PerceptionAgentSettings(), timezone="UTC",
            )
            with pytest.raises(SchedulerBusyError):
                await worker.process_user("user", owner_id="expired")
            assert store.perception_agent.pending_publication("user") is not None
            await worker.process_user("user", owner_id="current")
            assert store.perception_agent.pending_publication("user") is None
            status, error = store._connection.execute(
                "SELECT status,error FROM agent_runs"
            ).fetchone()
            assert status == "failed" and "文档格式无效" in error
            assert "DO_NOT_LOG" not in caplog.text + error
            assert model.calls == 0

    asyncio.run(scenario())
