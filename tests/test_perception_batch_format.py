import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from pydantic import JsonValue

from purin.agent import AgentContext, AssistantMessage, ModelEvent, UserMessage
from purin.agent.tools.calendar.time_query import time_tool
from purin.config.models import PerceptionAgentSettings
from purin.events.core.activity import perception_activity
from purin.events.core.perception_batch import format_perception_batch
from purin.events.core.perception_display import display_activity
from purin.events.core.perception_rules import SHORT_DWELL_SECONDS, perception_line
from purin.events.core.types import Device, EventRecord
from purin.events.ingress import EventGateway
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault

ZONE = ZoneInfo("Asia/Shanghai")
BASE = datetime(2026, 12, 8, 7, 15, tzinfo=UTC)
PC = "desktop-a1d24d7275574dd89c1be81d84af53c2"
PHONE = "mobile-460a793cc53c46b78973ffce1d9325d4"


def _stamp(seconds: int) -> str:
    return (BASE + timedelta(seconds=seconds)).isoformat()


def _observation(
    key: str, value: JsonValue, at: int, *, device: str, room: str = "main"
) -> EventRecord:
    when = BASE + timedelta(seconds=at)
    event_id = f"evt-{device}-{at}-{room}"
    return EventRecord(
        event_id=event_id,
        producer_event_id=event_id,
        user_id="user",
        device_id=device,
        conversation_id=room,
        layer="perception",
        type="state.observed",
        occurred_at=when,
        received_at=when,
        payload={"subject": f"device:{device}", "state_key": key, "value": value},
    )


def _visit(
    app: str,
    start: int,
    seconds: int,
    *,
    title: str = "",
    device: str = PC,
    room: str = "main",
    fields: dict[str, JsonValue] | None = None,
) -> EventRecord:
    end = start + seconds
    mobile = device == PHONE
    value = {
        "foreground_app": app,
        "device_platform": "android" if mobile else "windows",
        "started_at": _stamp(start),
        "ended_at": _stamp(end),
        "duration_seconds": seconds,
        **({"window_title": title} if title else {}),
        **(fields or {}),
    }
    return _observation(
        "mobile.app_usage" if mobile else "desktop.window_span",
        value,
        end,
        device=device,
        room=room,
    )


def _format(*events: EventRecord):
    entries = []
    for event in events:
        item = perception_activity(event)
        projection = perception_line(item, zone=ZONE)
        assert projection
        display = display_activity(
            item, projection, ZONE, threshold=SHORT_DWELL_SECONDS, deduct_short=True
        )
        entries.append((item, display))
    return format_perception_batch(entries, ZONE)


def test_overlapping_devices_order_by_local_start_and_preserve_member_mapping() -> None:
    phone = _visit("相册", 60, 30, device=PHONE)
    desktop = _visit("Editor", 0, 300, title="发布计划")
    batch = _format(phone, desktop)
    assert batch.start == BASE and batch.end == BASE + timedelta(minutes=5)
    phone_line, desktop_line = batch.lines
    assert "相册" in phone_line and "发布计划" in desktop_line
    assert batch.text.index(desktop_line) < batch.text.index(phone_line)
    header = batch.text.splitlines()[0]
    assert "15:15" in header and "15:20" in header and "15:15:00" not in header
    assert "15:15:00" in desktop_line and "15:20:00" in desktop_line and "15:16" in phone_line
    assert "main" not in batch.text and PC not in batch.text and PHONE not in batch.text


def test_same_page_and_app_switches_sum_active_seconds_without_gaps() -> None:
    book = [
        _visit("Chrome", at, seconds, title="用户手册 - Google Chrome")
        for at, seconds in [(0, 20), (25, 15)]
    ]
    batch = _format(*book)
    assert batch.lines[0] == batch.lines[1]
    summary = batch.lines[0].replace(" ", "")
    assert "用户手册" in summary and "35秒" in summary and "2次" in summary
    assert batch.text.count("用户手册") == 1

    visits = [
        _visit("Editor", 0, 19),
        _visit("Mail", 20, 12),
        _visit("Editor", 35, 22),
        _visit("Mail", 60, 15),
    ]
    batch = _format(*visits)
    assert len(batch.lines) == 4 and len(set(batch.lines)) == 1
    summary = batch.lines[0].replace(" ", "")
    for part in ("Editor", "Mail", "41秒", "27秒"):
        assert part in summary


def test_inputs_rooms_devices_and_midnight_separate_visits() -> None:
    visits = [
        _visit("Editor", 0, 12),
        _visit(
            "Editor",
            13,
            12,
            fields={"input_segments": [{"occurred_at": _stamp(17), "text": "修改验收条件"}]},
        ),
        _visit("Editor", 26, 12),
        _visit("Editor", 39, 12, room="work"),
    ]
    batch = _format(*visits)
    assert len(set(batch.lines)) == 4
    assert "修改验收条件" in batch.lines[1] and "work" in batch.lines[-1]

    other_pc = "desktop-78cd13eb2e074656a0633dcd612b1326"
    batch = _format(_visit("Editor", 0, 12), _visit("Editor", 0, 12, device=other_pc))
    assert batch.lines[0] != batch.lines[1]
    assert PC not in batch.text and other_pc not in batch.text

    midnight = int((datetime(2026, 12, 9, tzinfo=ZONE) - BASE).total_seconds())
    batch = _format(_visit("Editor", midnight - 15, 12), _visit("Editor", midnight, 12))
    assert len(set(batch.lines)) == 2
    assert batch.start.astimezone(ZONE).day == 8 and batch.end.astimezone(ZONE).day == 9
    assert "23:59" in batch.lines[0] and "00:00" in batch.lines[1]


def test_default_league_title_does_not_split_alternating_apps() -> None:
    batch = _format(
        _visit("LeagueClientUx", 0, 11, title="League of Legends"),
        _visit("LeagueClientUx", 12, 12),
        _visit("QQ", 25, 14),
        _visit("LeagueClientUx", 40, 13),
        _visit("QQ", 54, 15),
    )
    assert len(batch.lines) == 5 and len(set(batch.lines)) == 1
    line = batch.lines[0].replace(" ", "")
    for detail in ("英雄联盟客户端", "QQ", "3次", "2次", "36秒", "29秒"):
        assert detail in line


def test_generic_state_and_resolved_location_keep_observed_facts() -> None:
    state = _observation("sensor.contact", {"door": "阳台", "state": "关闭"}, 5, device=PC)
    location = _observation(
        "mobile.location",
        {"accuracy_m": 5, "wifi": {"state": "connected", "ssid": "StudyNet"}},
        10,
        device=PHONE,
    )
    location.payload["map_location"] = {"provider": "photon", "address": "北海市 · 大框"}
    state_line, location_line = _format(state, location).lines
    assert "阳台" in state_line and "关闭" in state_line
    for detail in ("北海市", "大框", "5", "StudyNet"):
        assert detail in location_line
    assert PC not in state_line and PHONE not in location_line


def test_compose_fragments_collapse_only_within_the_same_window() -> None:
    samples = [
        (2, "git status"),
        (4, "ge"),
        (5, "sh'j"),
        (6, "修改这份文档"),
        (14, "don't"),
        (15, "发布前再确认"),
        (29, "z'l"),
        (31, "记录不同窗口"),
        (34, "go"),
        (35, "sh'r"),
        (36, "完整输入内容"),
    ]
    visit = _visit(
        "Editor",
        0,
        50,
        fields={
            "work_objects": [
                {"occurred_at": _stamp(0), "window_title": "文档"},
                {"occurred_at": _stamp(30), "window_title": "终端"},
            ],
            "input_segments": [{"occurred_at": _stamp(at), "text": text} for at, text in samples],
        },
    )
    (line,) = _format(visit).lines
    for keep in (
        "git status",
        "go",
        "don't",
        "修改这份文档",
        "发布前再确认",
        "z'l",
        "记录不同窗口",
        "完整输入内容",
        "文档",
        "终端",
    ):
        assert keep in line
    for transient in ("ge", "sh'j", "sh'r"):
        assert transient not in line
    assert "2个短输入片段" in line.replace(" ", "")
    projection = perception_line(perception_activity(visit), zone=ZONE)
    assert all(text in projection for _, text in samples)


def test_worker_prompt_and_read_receipts_match_filtered_activity_lines(tmp_path: Path) -> None:
    class CaptureModel:
        prompt = ""

        async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
            assert any(tool.name == "time_query" for tool in context.tools)
            self.prompt = "\n".join(m.text for m in context.messages if isinstance(m, UserMessage))
            yield AssistantMessage("已记录编辑活动与阅读进度。")

    async def run() -> None:
        # The first title lasted just two seconds; its input was dropped. The next
        # title and its retained text should survive the ordinary projection path.
        visit = _visit(
            "Editor",
            0,
            45,
            fields={
                "work_objects": [
                    {"occurred_at": _stamp(0), "window_title": "已过滤的短窗口"},
                    {"occurred_at": _stamp(2), "window_title": "交付清单"},
                ],
                "input_segments": [
                    {"occurred_at": _stamp(1), "text": "x" * 501},
                    {"occurred_at": _stamp(20), "text": "整理交接，验证码 314159"},
                ],
            },
        )
        reading = _observation("reader.progress", {"text": "读到附录乙"}, 120, device=PC)
        model = CaptureModel()
        with SQLiteStore(clock=lambda: BASE + timedelta(minutes=3)) as store:
            vault = MemoryVault(tmp_path / "memory", timezone=ZONE.key)
            vault.initialize()
            vault.initialize_templates()
            gateway = EventGateway(store)
            gateway.register_device(Device(device_id=PC, user_id="user"))
            gateway.register_conversation("main", "user")
            endpoint = gateway.perception.connect(PC, conversation_id="main")
            ids = []
            for event in (visit, reading):
                receipt = await endpoint.publish(
                    event.type, event.payload, occurred_at=event.occurred_at
                )
                ids.append(receipt.event.event_id)
            worker = PerceptionWorker(
                store,
                {"user": vault},
                model,
                PerceptionAgentSettings(bucket_threshold=2, debounce_seconds=0),
                timezone=ZONE.key,
                tool_factory=lambda _user, _room: (time_tool(store.now_utc, ZONE),),
            )
            worked, _ = await worker.process_user("user")
            assert worked
            expected = _format(visit, reading)
            assert expected.text in model.prompt
            assert "15:15:00" in expected.lines[0] and "15:15:45" not in expected.lines[0]
            for kept in ("交付清单", "整理交接", "读到附录乙"):
                assert kept in model.prompt
            for removed in ("已过滤的短窗口", "314159", "x" * 501, PC, "main"):
                assert removed not in model.prompt
            items, _ = store.history.browse_history(
                user_id="user", conversation_id="main", view="perception"
            )
            (run_item,) = (item for item in items if item.run)
            assert {m["id"]: m["text"] for m in run_item.members} == dict(
                zip(ids, expected.lines, strict=True)
            )
            assert run_item.run is not None
            detail = store.history.perception_run_activities("user", "main", run_item.run["id"])
            assert not detail["partial"] and detail["formatted"] == expected.text
            assert [row["id"] for row in detail["raw"]] == ids
            raw_visit = detail["raw"][0]["text"]
            assert "已过滤的短窗口" in raw_visit and "314159" not in raw_visit
            first = store._connection.execute(
                "SELECT json_extract(message, '$.perception_batch_text') FROM agent_run_messages "
                "WHERE run_id=? ORDER BY seq LIMIT 1", (run_item.run["id"],),
            ).fetchone()
            assert first[0] == expected.text

    asyncio.run(run())
