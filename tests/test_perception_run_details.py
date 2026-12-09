import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from purin.agent import UserMessage
from purin.events.core.types import Device
from purin.events.ingress import EventGateway
from purin.events.storage.repositories.perception_agent import IndexedActivity
from purin.events.storage.sqlite import SQLiteStore

NOW = datetime(2026, 12, 8, 8, tzinfo=UTC)


def _activities(store: SQLiteStore, *rooms: str | None) -> tuple[IndexedActivity, ...]:
    gateway = EventGateway(store)
    gateway.register_device(Device(device_id="reader", user_id="u"))
    for room in ("main", "other", "empty"):
        gateway.register_conversation(room, "u")
    gateway.register_conversation("foreign", "another-user")
    for index, room in enumerate(rooms):
        endpoint = gateway.perception.connect("reader", conversation_id=room)
        asyncio.run(endpoint.observe(
            "sensor.info", {"reading": f"原始第{index}项", "nested": {"password": "private-value"}},
            occurred_at=NOW + timedelta(seconds=index),
        ))
    _, rows = store.perception_agent.pending_page(
        "u", after_seq=0, through_seq=len(rooms), timezone="Asia/Shanghai",
    )
    assert len(rows) == len(rooms)
    return rows


def test_run_details_scope_global_events_and_only_tool_room() -> None:
    with SQLiteStore(clock=lambda: NOW) as store:
        rows = _activities(store, "main", None, "other", "empty")
        batch = tuple(replace(row, line=line) for row, line in zip(
            rows[:3], ("主会话输入", "全局活动", "其他会话私有"), strict=True,
        ))
        saved = "12月8日 16:00（北京时间）｜3 条活动\n\n主会话输入\n全局活动\n其他会话私有"
        with store.perception_agent.track_page(
            "u", after_seq=0, through_seq=3, bucket_score=3, threshold=2, anchor_seq=1,
        ) as run:
            run.record_reads("batch", batch)
            run.record_reads("tool", (rows[3], batch[0]))
            run.append(UserMessage("黑板和日报。\n\n" + saved, origin="感知归纳输入"), saved)

        get = store.history.perception_run_activities
        for room, expected in (("main", [0, 1]), ("other", [1, 2]), ("empty", [1])):
            detail = get("u", room, 1)
            assert detail["partial"]
            assert detail["formatted"] == "\n".join(batch[i].line for i in expected)
            assert detail.get("paragraph_breaks", []) == list(range(1, len(expected)))
            assert [r["id"] for r in detail["raw"]] == [batch[i].item.activity_id for i in expected]
            assert "private-value" not in str(detail) and "黑板" not in str(detail)
            for raw, i in zip(detail["raw"], expected, strict=True):
                assert raw["device_id"] == "reader" and raw["occurred_at"].endswith("Z")
                assert f"原始第{i}项" in raw["text"] and "敏感信息已隐藏" in raw["text"]
        with pytest.raises(LookupError):
            get("another-user", "foreign", 1)
        with pytest.raises(LookupError):
            get("u", "main", 42)

        with store.perception_agent.track_page(
            "u", after_seq=0, through_seq=1, bucket_score=2, threshold=2, anchor_seq=1,
        ) as run:
            run.record_reads("batch", (batch[0],))
            run.record_reads("tool", (rows[3],))
            run.append(UserMessage("另一会话正文", origin="感知归纳输入"), "此内容其他会话不可见")
        assert get("u", "empty", 2) == {"formatted": None, "partial": True, "raw": []}
        with pytest.raises(LookupError):
            get("u", "other", 2)
        with store.agent_runs.track("u", "perception", "activity"):
            pass
        with pytest.raises(LookupError):
            get("u", "main", 3)


def test_historical_headers_require_the_actual_multiline_member_snapshots() -> None:
    with SQLiteStore(clock=lambda: NOW) as store:
        rows = _activities(store, "main", "main")
        marker = "\n\n【新到的感知工具回执】\n"
        first = "编辑文档" + marker + "原样引用的分隔符"
        lines = (first, "单独一行")
        batch = [replace(row, line=line) for row, line in zip(rows, lines, strict=True)]
        header = "【本批感知活动（共 2 条）】"
        body = "\n".join("[来源会话 main] " + line for line in lines)
        section = header + "\n" + body
        receipt = '{"run_id":"background:1","type":"job.completed","result":"不应显示回执"}'
        prompt = f"【今日活动记录】\n{header}\n其他记忆\n\n{section}{marker}{receipt}"
        with store.perception_agent.track_page(
            "u", after_seq=0, through_seq=2, bucket_score=3, threshold=2, anchor_seq=1,
        ) as run:
            run.record_reads("batch", batch)
            run.append(UserMessage(prompt, origin="感知归纳输入"))
        details = store.history.perception_run_activities("u", "main", 1)
        assert details["formatted"] == section and not details["partial"]
        assert details["paragraph_breaks"] == [1, 5]
        assert len(details["raw"]) == 2

        for index, (origin, text) in enumerate((
            ("其他用户消息", section), ("感知归纳输入", section + "\n不可归属的多余文本"),
        ), start=2):
            with store.perception_agent.track_page(
                "u", after_seq=0, through_seq=2, bucket_score=3, threshold=2, anchor_seq=1,
            ) as run:
                run.record_reads("batch", batch)
                run.append(UserMessage(text, origin=origin))
                run.append(UserMessage(prompt, origin="感知归纳输入"))
            detail = store.history.perception_run_activities("u", "main", index)
            assert detail["formatted"] is None and not detail["partial"]


def test_merged_and_coincident_historical_rows_keep_the_saved_multiplicity() -> None:
    with SQLiteStore(clock=lambda: NOW) as store:
        rows = _activities(store, "main", "main", "main", "main", "other")
        shared = "16:00:00  电脑  一组共 2 次"
        same = "16:00:00  手机  相同内容"
        elsewhere = "16:00:00  设备  其他会话"
        snapshots = [shared, same, shared, same, elsewhere]
        batch = [replace(row, line=line) for row, line in zip(rows, snapshots, strict=True)]
        for index, size in enumerate((4, 5), start=1):
            actual = [shared, same, same] + ([elsewhere] if size == 5 else [])
            body = "\n".join(actual)
            header = f"12月8日 16:00（北京时间）｜{size} 条活动"
            section = f"{header}\n\n{body}"
            with store.perception_agent.track_page(
                "u", after_seq=0, through_seq=size, bucket_score=4, threshold=2, anchor_seq=1,
            ) as run:
                run.record_reads("batch", batch[:size])
                prompt = f"【今日活动记录】\n黑板及其他信息\n\n{section}"
                run.append(UserMessage(prompt, origin="感知归纳输入"))
            detail = store.history.perception_run_activities("u", "main", index)
            assert detail["partial"] == (size == 5)
            assert detail["formatted"] == (section if size == 4 else "\n".join(actual[:3]))
            assert detail["paragraph_breaks"] == ([3, 4] if size == 4 else [1, 2])
            assert len(detail["raw"]) == 4


@pytest.mark.parametrize(("first", "breaks"), [("第一行\n续行", [4]), ("第一行\n续行\n", [])])
def test_saved_batch_paragraphs_preserve_multiline_text(first: str, breaks: list[int]) -> None:
    with SQLiteStore(clock=lambda: NOW) as store:
        rows = _activities(store, "main", "main")
        batch = [replace(rows[0], line=first), replace(rows[1], line="第二条")]
        saved = f"12月8日 16:00（北京时间）｜2 条活动\n\n{first}\n第二条"
        with store.perception_agent.track_page(
            "u", after_seq=0, through_seq=2, bucket_score=3, threshold=2, anchor_seq=1,
        ) as run:
            run.record_reads("batch", batch)
            run.append(UserMessage(saved, origin="感知归纳输入"), saved)
        detail = store.history.perception_run_activities("u", "main", 1)
        assert detail["formatted"] == saved
        assert detail.get("paragraph_breaks", []) == breaks


def test_failed_before_input_and_tool_only_run_never_return_a_prompt() -> None:
    with SQLiteStore(clock=lambda: NOW) as store:
        (row,) = _activities(store, "main")
        with pytest.raises(RuntimeError, match="before model"):
            with store.perception_agent.track_page(
                "u", after_seq=0, through_seq=1, bucket_score=3, threshold=2, anchor_seq=1,
            ):
                raise RuntimeError("before model")
        empty = {"raw": [], "formatted": None, "partial": False}
        assert store.history.perception_run_activities("u", "main", 1) == empty
        with store.perception_agent.track_page(
            "u", after_seq=0, through_seq=1, bucket_score=3, threshold=2, is_continuation=True,
        ) as run:
            run.record_reads("tool", (row,))
            run.append(UserMessage("无批次输入", origin="感知归纳输入"), "保密内容")
        assert store.history.perception_run_activities("u", "main", 2) == empty
