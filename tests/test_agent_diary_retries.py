import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest

from purin.agent import AgentContext, AssistantMessage
from purin.config.models import MemorySettings, PerceptionAgentSettings
from purin.events.core.types import Device
from purin.events.ingress import EventGateway
from purin.events.runtime.memory_worker import MemoryWorker
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault


def test_perception_retries_publish_one_entry_after_restart(tmp_path: Path) -> None:
    class Model:
        calls = 0

        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            self.calls += 1
            yield AssistantMessage(
                '<shared_blackboard_md>board</shared_blackboard_md>'
                '<daily_entry mode="append">- annual review</daily_entry>'
            )

    async def exercise() -> None:
        now = datetime(2026, 3, 3, 3, tzinfo=UTC)
        database = tmp_path / "events.sqlite"
        model = Model()
        vault = MemoryVault(tmp_path / "vault")
        vault.initialize()
        path = "note/daily/2026-03-03.md"
        settings = PerceptionAgentSettings()
        with SQLiteStore(database, clock=lambda: now) as store:
            store.register_device(Device(device_id="phone", user_id="owner"))
            await EventGateway(store).perception.connect("phone").observe(
                "activity", "reading", occurred_at=now,
            )
            worker = PerceptionWorker(store, {"owner": vault}, model, settings, timezone="UTC")
            with patch.object(store.perception_agent, "_advance_cursor", side_effect=OSError):
                with pytest.raises(OSError):
                    await worker.process_user("owner", force=True)
            assert not (vault.root / path).exists()
            # A process can stop after the atomic Markdown write but before SQLite confirms it.
            write = vault.write_perception_markdown

            async def interrupted(target, content, **kwargs):
                if target == path and kwargs["create_only"] and not (vault.root / path).exists():
                    await vault.write(
                        "create", path, actor="human_api", reason="手工新增一条活动",
                        content="## 时段行为纪要\n- manually kept\n",
                    )
                result = await write(target, content, **kwargs)
                if target == path:
                    raise OSError("stopped after writing")
                return result

            with patch.object(vault, "write_perception_markdown", side_effect=interrupted):
                with pytest.raises(OSError, match="stopped after writing"):
                    await worker.process_user("owner", force=True)
            assert vault.read_text(path).count("- annual review") == 1
            assert "- manually kept" in vault.read_text(path)
            calls_before_restart = model.calls

        # Memory may already have archived the written file before perception restarts.
        archive = "note/archive/daily/2026-03-03.md"
        await vault.write(
            "rename", path, new_path=archive, actor="memory_agent", channel="daily_behavior",
            reason="归档已复盘的历史文件",
        )
        now += timedelta(days=2)
        with SQLiteStore(database, clock=lambda: now) as store:
            worker = PerceptionWorker(store, {"owner": vault}, model, settings, timezone="UTC")
            await worker.process_user("owner")
            assert model.calls == calls_before_restart
            assert not (vault.root / path).exists()
            assert not (vault.root / "note/daily/2026-03-05.md").exists()
            assert vault.read_text(archive).count("- annual review") == 1
            assert not store.perception_agent.pending_publication("owner")

    asyncio.run(exercise())


@pytest.mark.parametrize("edit_after_review", [False, True])
def test_archive_checks_whether_reviewed_version_is_still_current(
    tmp_path: Path, edit_after_review: bool,
) -> None:
    class Model:
        evidence: list[str]

        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            self.evidence.extend(m.text for m in context.messages if "行为记录文件" in m.text)
            yield AssistantMessage("finished")

    async def exercise() -> None:
        now = datetime(2026, 3, 2, 3, tzinfo=UTC)
        model = Model()
        model.evidence = []
        vault = MemoryVault(tmp_path / "vault")
        vault.initialize()
        path = "note/daily/2026-03-01.md"
        await vault.write(
            "create", path, actor="human_api", reason="创建待复盘档案",
            content=("---\nreview_at: 2026-03-02\n---\n\n- first entry\n"
                     f"<!-- purin-perception: {'a' * 32} -->\n"),
        )
        with SQLiteStore(tmp_path / "events.sqlite", clock=lambda: now) as store:
            store.memory.set_schedule("owner", local_time="03:00", timezone="UTC")
            worker = MemoryWorker(
                store, {"owner": vault}, model, MemorySettings(), timezone="UTC",
            )
            assert await worker.process_user("owner")
            assert len(model.evidence) == 1
            assert (vault.root / path).exists()
            if edit_after_review:
                await vault.write(
                    "insert", path, actor="human_api", reason="补录",
                    content="\n- late entry\n",
                )
            now += timedelta(days=1)
            assert await worker.process_user("owner")
            assert (vault.root / "note/archive/daily/2026-03-01.md").is_file()
            assert len(model.evidence) == (2 if edit_after_review else 1)
            if edit_after_review:
                assert "- late entry" in model.evidence[-1]
            assert all(
                "purin-perception" not in entry and "reviewed_hash:" not in entry
                for entry in model.evidence
            )

    asyncio.run(exercise())


@pytest.mark.parametrize("frontmatter", ["---\nreview_at: 2026-03-02\n---\n\n", ""])
def test_long_diary_is_reviewed_through_its_tail_before_archiving(
    tmp_path: Path, frontmatter: str,
) -> None:
    class Model:
        fail_at_tail = True
        pages: list[str]

        async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
            reference, = (m.text for m in context.messages if "行为记录文件" in m.text)
            reference = reference.removesuffix("\n[/本轮外部参考资料]")
            evidence = reference[reference.index("行为记录文件"):]
            self.pages.append(evidence)
            if self.fail_at_tail and "LAST_SOURCE_LINE" in evidence:
                raise RuntimeError("interrupted on last page")
            yield AssistantMessage("finished")

    async def exercise() -> None:
        now = datetime(2026, 3, 3, 3, tzinfo=UTC)
        model = Model()
        model.pages = []
        database = tmp_path / "events.sqlite"
        vault = MemoryVault(tmp_path / "vault")
        vault.initialize()
        path = "note/daily/2026-03-01.md"
        archive = "note/archive/daily/2026-03-01.md"
        body = "FIRST_SOURCE_LINE\n" + "early " * 290 + "middle " * 195 + "\nLAST_SOURCE_LINE"
        original = frontmatter + body
        (vault.root / path).parent.mkdir(parents=True, exist_ok=True)
        (vault.root / path).write_text(original, encoding="utf-8", newline="\n")
        settings = MemorySettings(max_batch_chars=1024)
        with SQLiteStore(database, clock=lambda: now) as store:
            store.memory.set_schedule("owner", local_time="03:00", timezone="UTC")
            worker = MemoryWorker(store, {"owner": vault}, model, settings, timezone="UTC")
            with pytest.raises(RuntimeError, match="last page"):
                await worker.process_user("owner")
            assert vault.read_text(path) == original
            assert not (vault.root / archive).exists()
            assert all(len(page) <= settings.max_batch_chars for page in model.pages)
            assert len(model.pages) >= 4
            assert original == "".join(page.split("\n\n", 1)[1] for page in model.pages)
            unique = "SELECT batch_key FROM agent_runs WHERE channel='daily_behavior' ORDER BY id"
            first_keys = [r[0] for r in store._connection.execute(unique)]
            assert len(set(first_keys)) == len(model.pages)
        model.fail_at_tail = False
        with SQLiteStore(database, clock=lambda: now) as store:
            worker = MemoryWorker(store, {"owner": vault}, model, settings, timezone="UTC")
            assert await worker.process_user("owner")
            assert not (vault.root / path).exists()
            assert body in vault.read_text(archive)
            assert "review_at:" not in vault.read_text(archive)
            keys = [r[0] for r in store._connection.execute(unique)]
            assert set(keys) == set(first_keys)

    asyncio.run(exercise())
