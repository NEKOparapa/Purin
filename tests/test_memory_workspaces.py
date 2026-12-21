"""Exercise a real vault, an isolated SQLite store and the rendered admin reader."""

import asyncio
import json
from datetime import UTC, date, datetime
from types import SimpleNamespace

import pytest

from purin.agent import AssistantMessage, ToolCall, ToolContext, ToolResultMessage
from purin.agent.tools.memory import (
    MemoryReadInput,
    MemoryWriteInput,
    create_memory_read_tool,
    create_memory_tools,
)
from purin.config.models import MemorySettings, SupportAgentSettings
from purin.events.runtime.memory_diaries import (
    diary_version,
    list_pending_diaries,
    reviewed_versions,
    today_record,
)
from purin.events.runtime.memory_worker import MemoryWorker
from purin.events.runtime.support_worker import SupportWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault, build_memory_prompt
from purin.memory.security import CURRENT_PATH, SUPPORT_PLAN_PATH

TODAY = date(2026, 12, 21)
LEGACY_EXPERIENCE = "support/experience.md"
YESTERDAY = "perception/今年/十二月/2026-12-20.md"


def put(root, path, text):
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(text.encode())
    return target


def open_vault(root):
    vault = MemoryVault(root)
    vault.initialize()
    vault.initialize_support_plan()
    return vault


def test_first_upgrade_and_free_subfolders(tmp_path):
    legacy = {
        "blackboard/shared.md": "昨日动态\r\n第二行",
        "blackboard/自建/记录.md": "记录",
        "note/daily/我的日记/2026-12-21.md": "当日观察",
        "note/archive/daily/2026-12-01.md": "旧日记",
    }
    for name, text in legacy.items():
        put(tmp_path, name, text)
    put(tmp_path, "note/archive/旧主题.md", "# 旧主题\n旧内容")
    put(tmp_path, SUPPORT_PLAN_PATH, "原计划")
    put(tmp_path, LEGACY_EXPERIENCE, "原经验")
    vault = open_vault(tmp_path)
    assert vault.moved_files["blackboard/shared.md"] == CURRENT_PATH
    for old, text in legacy.items():
        new = vault.moved_files[old]
        assert new.startswith("perception/")
        assert not (tmp_path / old).exists()
        assert (tmp_path / new).read_bytes() == text.encode()
        assert vault.read(old)["path"] == new
    assert vault.read_text(SUPPORT_PLAN_PATH) == "原计划"
    assert vault.read_text(LEGACY_EXPERIENCE) == "原经验"
    assert today_record(vault, TODAY)[1] == "当日观察"
    assert "旧主题" not in build_memory_prompt(vault).text
    assert "2026-12-01" not in list_pending_diaries(vault, TODAY, 2)
    put(tmp_path, "note/daily/自定.md", "日常研究")
    put(tmp_path, "note/archive/正常.md", "独立主题")
    again = open_vault(tmp_path)
    assert again.moved_files == vault.moved_files
    assert "旧主题" not in build_memory_prompt(again).text
    assert "独立主题" in build_memory_prompt(again).text
    assert again.read_text("note/daily/自定.md") == "日常研究"


def test_resume_collision_preserves_both_versions(tmp_path, monkeypatch):
    put(tmp_path, CURRENT_PATH, "新版")
    put(tmp_path, "blackboard/shared.md", "旧版")
    put(tmp_path, "note/daily/2026-12-19.md", "原文")
    put(tmp_path, "perception/daily/2026-12-19.md", "独立内容")
    original = MemoryVault._changed

    def interrupt(*args):
        raise RuntimeError("restart")

    monkeypatch.setattr(MemoryVault, "_changed", interrupt)
    with pytest.raises(RuntimeError, match="restart"):
        open_vault(tmp_path)
    monkeypatch.setattr(MemoryVault, "_changed", original)
    vault = open_vault(tmp_path)
    assert vault.read_text(CURRENT_PATH) == "新版"
    assert vault.read_text(vault.moved_files["blackboard/shared.md"]) == "旧版"
    assert vault.read_text("perception/daily/2026-12-19.md") == "独立内容"
    assert vault.read_text(vault.moved_files["note/daily/2026-12-19.md"]) == "原文"
    before = vault.file_stamps()
    assert open_vault(tmp_path).file_stamps() == before


@pytest.mark.parametrize("actor,allowed", [
    ("main_agent", set()),
    ("perception_agent", {"perception"}),
    ("support_agent", {"support"}),
    ("memory_agent", {"agent-character", "note", "about-user"}),
])
def test_role_boundaries(tmp_path, actor, allowed):
    vault = open_vault(tmp_path)
    assert not list((tmp_path / "perception").iterdir())
    assert not list((tmp_path / "note").iterdir())
    assert list((tmp_path / "support").iterdir()) == [tmp_path / SUPPORT_PLAN_PATH]
    areas = ("perception", "support", "agent-character", "note", "about-user", "log")
    for area in areas:
        put(tmp_path, f"{area}/项目/主题/一/资料.md", "check")
    read = create_memory_read_tool(vault, actor=actor)

    def query(**kwargs):
        r = asyncio.run(read.execute(MemoryReadInput(**kwargs), ToolContext("c", 1)))
        assert not r.is_error, r.content
        return json.loads(r.content)

    assert len(query(action="search", query="check")) == len(areas)
    assert len(query(action="search", scope="support", query="check")) == 1
    assert any(i["path"] == "support/项目/主题/一/资料.md" for i in query(action="list"))
    for area in areas:
        path = f"{area}/项目/主题/一/资料.md"
        assert "check" in query(path=path)["content"]
        if area in allowed:
            asyncio.run(vault.write("edit", path, actor=actor, edits=[("check", "saved")]))
            assert vault.read_text(path) == "saved"
            with pytest.raises(PermissionError):
                asyncio.run(vault.write("rename", path, actor=actor, new_path="log/x.md"))
            new = f"{area}/自由分类/新文件.md"
            asyncio.run(vault.write("rename", path, actor=actor, new_path=new))
            asyncio.run(vault.write("delete", new, actor=actor))
            assert not (tmp_path / new).exists()
        else:
            for action in ("write", "edit", "rename", "delete"):
                with pytest.raises(PermissionError):
                    asyncio.run(vault.write(action, path, actor=actor, new_path="note/stolen.md"))
            assert vault.read_text(path) == "check"
    for path in ("unknown/file.md", "outside.md", "blackboard/shared.md"):
        with pytest.raises(PermissionError):
            asyncio.run(vault.write("write", path, actor=actor, content="no"))


@pytest.mark.parametrize("channel", ["conversation", "maintenance", "record:document"])
def test_memory_workspace_is_the_same_for_every_source(tmp_path, channel):
    vault = open_vault(tmp_path)
    path = "agent-character/a.md"

    async def change(action, **values):
        await vault.write(action, path, actor="memory_agent", channel=channel, **values)

    asyncio.run(change("write", content="old"))
    asyncio.run(change("edit", edits=[("old", "new")]))
    assert vault.read_text(path) == "new"
    for area in ("perception", "support", "log"):
        with pytest.raises(PermissionError):
            asyncio.run(change("rename", new_path=f"{area}/b.md"))
    asyncio.run(change("rename", new_path="agent-character/b.md"))
    assert vault.read_text("agent-character/b.md") == "new"


def test_multiline_pagination_and_new_versions(tmp_path):
    vault = open_vault(tmp_path)
    file = put(tmp_path, YESTERDAY, "a" * 45_000 + "\n末尾")
    first = vault.read(YESTERDAY)
    second = vault.read(
        YESTERDAY, start_line=first["next_line"], start_column=first["next_column"]
    )

    def page(info):
        return ToolResultMessage("c", "memory_read", json.dumps(info))

    assert not reviewed_versions([page(first)])
    assert not reviewed_versions([page(second)])
    assert not reviewed_versions([page(vault.read(YESTERDAY, end_line=1))])
    done = reviewed_versions([page(first), page(second)])
    assert done and YESTERDAY not in list_pending_diaries(vault, TODAY, 2, done)
    file.write_text("changed", encoding="utf-8")
    assert YESTERDAY in list_pending_diaries(vault, TODAY, 2, done)


@pytest.mark.parametrize("fail", [True, False])
def test_maintenance_progress_follows_run_commit(tmp_path, fail):
    vault = open_vault(tmp_path / "user")
    put(vault.root, YESTERDAY, "真实观察")
    now = datetime(2026, 12, 21, 5, tzinfo=UTC)
    store = SQLiteStore(clock=lambda: now, records_storage_path=tmp_path / "records")

    class Model:
        calls = 0

        async def stream(self, context):
            self.calls += 1
            if self.calls == 1:
                yield AssistantMessage(
                    tool_calls=(ToolCall("c", "memory_read", {"path": YESTERDAY}),),
                    finish_reason="tool_calls",
                )
            elif fail:
                raise RuntimeError("model failed")
            else:
                yield AssistantMessage("done")

    try:
        worker = MemoryWorker(
            store, {"u": vault}, Model(), MemorySettings(), timezone="Asia/Shanghai"
        )
        run = worker._run("u", "maintenance", "复盘", now, batch_key="day", owner_id=None)
        if fail:
            with pytest.raises(RuntimeError, match="model failed"):
                asyncio.run(run)
        else:
            asyncio.run(run)
        worker._clear_legacy_diaries("u", None)
        reviewed = store.memory.reviewed_diaries("u")
        assert (YESTERDAY in list_pending_diaries(vault, TODAY, 2, reviewed)) == fail
        assert vault.read_text(YESTERDAY) == "真实观察"
    finally:
        store.close()


@pytest.mark.parametrize("auto", [False, True])
def test_support_inputs(tmp_path, auto):
    vault = open_vault(tmp_path / "user")
    put(vault.root, CURRENT_PATH, "SAMPLE_CURRENT")
    put(vault.root, SUPPORT_PLAN_PATH, "SAMPLE_PLAN")
    put(vault.root, LEGACY_EXPERIENCE, "SAMPLE_EXPERIENCE")
    put(vault.root, "support/自定/清单.md", "SAMPLE_BODY")
    put(vault.root, "note/旧事.md", "---\nstatus: archived\n---\n# SAMPLE_ARCHIVE")
    captured = []

    class Model:
        async def stream(self, context):
            captured.append(context)
            yield AssistantMessage("OK")

    db = SQLiteStore(records_storage_path=tmp_path / "records")
    try:
        db.register_conversation("room", "u")
        db.sessions.acquire_scheduler("support-test")
        db.support.configure(SupportAgentSettings(allow_perception=auto), {"u"})
        worker = SupportWorker(db, {"u": vault}, Model())
        now = db.support.now()
        db.support.enqueue("u", "room", "discovery", "测试", now, now + 60)
        assembled, sections = asyncio.run(worker.preview_startup("u", "room"))
        assert [s["id"] for s in sections] == [
            "support-base", "support-memory", "support-notes", "support-wake",
            "support-blackboard", "support-plan", "support-inbox",
        ]
        asyncio.run(worker.work("u", owner_id="support-test"))
        assert len(captured) == 1
        assert "experience.md" not in captured[0].system_prompt
        for text in (assembled, captured[0].messages[0].text):
            assert "SAMPLE_PLAN" in text and "## 七、最近事项" in text
            assert ("SAMPLE_CURRENT" in text) == auto
            assert "工作经验" not in text and "SAMPLE_EXPERIENCE" not in text
            assert "SAMPLE_ARCHIVE" not in text and "SAMPLE_BODY" not in text
            assert LEGACY_EXPERIENCE in text and "support/自定/清单.md" in text

        moved = "support/自定/复盘.md"
        asyncio.run(vault.write("rename", LEGACY_EXPERIENCE, actor="support_agent", new_path=moved))
        vault.initialize_support_plan()
        refreshed, _ = asyncio.run(worker.preview_startup("u", "room"))
        assert "experience.md" not in refreshed and moved in refreshed
        assert vault.read_text(moved) == "SAMPLE_EXPERIENCE"
    finally:
        db.close()


def test_admin_tree_and_old_link(tmp_path):
    pytest.importorskip("aiohttp")
    pytest.importorskip("segno")
    from aiohttp.test_utils import make_mocked_request
    from aiohttp.web import Application

    from purin.config.models import HTTPAdminSettings
    from purin.interfaces.admin.routes import AdminPanel
    from purin.interfaces.http_routes.common import HTTP_INTERFACE

    app = Application()
    auth = SimpleNamespace(session=lambda req: SimpleNamespace(csrf="demo"))
    panel = AdminPanel(HTTPAdminSettings(), {}, bucket_threshold=100, auth=auth)
    put(tmp_path, "blackboard/shared.md", "old content")
    put(tmp_path, LEGACY_EXPERIENCE, "old support notes")
    put(tmp_path, "support/查询/来源/说明.md", "full content")
    app[HTTP_INTERFACE] = SimpleNamespace(memory_vaults={"u": open_vault(tmp_path)},
                                          memory_user_id="u")

    async def render(path):
        request = make_mocked_request("GET", f"/admin/memory?path={path}", app=app)
        res = await panel.memory(request)
        assert res.status == 200
        return res.text

    text = asyncio.run(render("support/查询/来源/说明.md"))
    assert "支援计划" in text and "日常记录" in text and "full content" in text
    assert 'data-area="support/查询/来源" open' in text
    text = asyncio.run(render(LEGACY_EXPERIENCE))
    assert "experience.md" in text and "old support notes" in text and "工作经验" not in text
    text = asyncio.run(render("blackboard/shared.md"))
    assert "old content" in text and "perception/current.md" in text


def test_tools_enforce_ownership_and_report_review_status(tmp_path):
    vault = open_vault(tmp_path)
    assert [t.name for t in create_memory_tools(vault, actor="main_agent")] == ["memory_read"]
    done = set()
    read, write, _ = create_memory_tools(
        vault, actor="perception_agent", channel="perception",
        review_check=lambda path, digest: diary_version(path, digest) in done,
    )
    ctx = ToolContext("task", 1)
    for path in ("support/plan.md", "note/x.md", "perception/../note/x.md", "log/x.md"):
        result = asyncio.run(write.execute(MemoryWriteInput(path=path, content="no"), ctx))
        assert result.is_error
    put(tmp_path, YESTERDAY, "日记")
    first = asyncio.run(read.execute(MemoryReadInput(path=YESTERDAY), ctx))
    assert json.loads(first.content)["reviewed"] is False
    done.update(reviewed_versions([ToolResultMessage("c", "memory_read", first.content)]))
    renamed = "perception/自由归档/2026-12-20.md"
    asyncio.run(vault.write("rename", YESTERDAY, actor="perception_agent", new_path=renamed))
    moved = asyncio.run(read.execute(MemoryReadInput(path=renamed), ctx))
    assert json.loads(moved.content)["reviewed"] is True
    put(tmp_path, "perception/2026-12-19.md", "日记")
    pending = list_pending_diaries(vault, TODAY, 2, done)
    assert renamed not in pending and "2026-12-19" in pending


def test_current_activity_is_reused_and_stays_transient(tmp_path):
    from purin.events.runtime.perception_agent import parse_blackboard_text

    vault = open_vault(tmp_path)
    asyncio.run(vault.write_perception_markdown(CURRENT_PATH, "## 晚间\n研究天文"))
    body = vault.read_text(CURRENT_PATH)
    assert parse_blackboard_text(body).body == "## 晚间\n研究天文"
    asyncio.run(vault.write(
        "edit", CURRENT_PATH, actor="perception_agent", channel="perception",
        edits=[("## 晚间", "## 夜晚")],
    ))
    current, _ = vault.read_blackboard()
    assert parse_blackboard_text(current).body == "## 夜晚\n研究天文"
    assert "研究天文" not in build_memory_prompt(vault).text
    assert CURRENT_PATH not in list_pending_diaries(vault, TODAY, 2)
