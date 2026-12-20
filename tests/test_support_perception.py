"""Use the real perception ingress and signal projections for startup hints."""

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path

from purin.config.models import SupportAgentSettings
from purin.events.core.types import Device
from purin.events.ingress.gateway import EventGateway
from purin.events.runtime.support_perception import recent_perception, search_perception
from purin.events.storage.sqlite import SQLiteStore

NOW = datetime(2026, 12, 16, 10, tzinfo=UTC)


def setup(store: SQLiteStore, *, location: bool = False) -> EventGateway:
    store.register_device(Device(device_id="private-device", user_id="u"))
    store.register_conversation("chat", "u")
    store.support.configure(
        SupportAgentSettings(enabled=True, allow_perception=True, allow_location=location),
        {"u"},
    )
    return EventGateway(store)


def test_titles_without_input_visuals_or_short_visits(tmp_path: Path) -> None:
    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        gateway = setup(store)
        device = gateway.perception.connect("private-device")
        for _ in range(2):
            start = now.isoformat()
            now += timedelta(seconds=90)
            brief = (now - timedelta(seconds=1)).isoformat()
            asyncio.run(
                device.observe(
                    "desktop.window_span",
                    {
                        "foreground_app": "Chrome",
                        "started_at": start,
                        "ended_at": now.isoformat(),
                        "duration_seconds": 90,
                        "window_title": "Brief",
                        "work_objects": [
                            {
                                "occurred_at": start,
                                "window_title": "ESP32 串口超时 - Google Chrome",
                            },
                            {"occurred_at": brief, "window_title": "Brief"},
                        ],
                        "input_segments": [{"occurred_at": brief, "text": "private input"}],
                        "visual_observations": [{"occurred_at": start, "text": "private pixel"}],
                    },
                    occurred_at=now,
                )
            )
        r = store.support
        lines = recent_perception(r, "u", 0)
        assert len(lines) == 1
        ref = r.fetch("SELECT source_ref FROM support_signals ORDER BY seq DESC")[0]
        assert lines[0].startswith(f"- [{ref}] 12-16 ")
        assert lines[0].endswith(" · Chrome · ESP32 串口超时（共 2 次）")
        assert "private" not in lines[0]
        assert not recent_perception(r, "u", now.timestamp() + 1)
        hits = search_perception(r, "u", 0, "  esp32  ", 5)
        assert len(hits) == 2 and hits[0].startswith(f"- [{ref}] 2026-12-16 ")
        assert hits[0].split("]")[0] != hits[1].split("]")[0]
        assert all(hit.endswith(" · Chrome · ESP32 串口超时") for hit in hits)
        assert search_perception(r, "u", 0, "串口", 1) == hits[:1]
        assert search_perception(r, "u", now.timestamp() - 91, "串口", 5) == hits[:1]
        assert not search_perception(r, "u", 0, "串口", 0)
        for term in [" ", "private", "Brief", "%", "Google"]:
            assert not search_perception(r, "u", 0, term, 5)
        r.db.execute("UPDATE activity_projections SET perception_line=''")
        assert not recent_perception(r, "u", 0)
        assert not search_perception(r, "u", 0, "串口", 5)


def test_scope_expiry_and_permissions(tmp_path: Path) -> None:
    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        gateway = setup(store)
        store.register_conversation("other", "u")
        store.register_conversation("foreign", "v")
        r = store.support
        for room, app, stamp in [
            ("chat", "Recent", now),
            ("chat", "BeforeCoverage", now - timedelta(seconds=1)),
            ("other", "Elsewhere", now),
            (None, "Unscoped", now),
        ]:
            device = gateway.perception.connect("private-device", conversation_id=room)
            asyncio.run(
                device.observe(
                    "mobile.app_usage",
                    {"foreground_app": app},
                    occurred_at=stamp,
                    valid_until=now + timedelta(seconds=5),
                    subject=app,
                )
            )
        lines = recent_perception(r, "u", 0)
        assert len(lines) == 3 and "BeforeCoverage" not in str(lines)
        hits = search_perception(r, "u", 0, "手机", 5)
        assert {s.rsplit(" · ", 1)[1] for s in hits} == {"Recent", "Elsewhere", "Unscoped"}
        assert not search_perception(r, "v", 0, "手机", 5)
        assert not recent_perception(r, "v", 0)
        r.db.execute("UPDATE support_state SET paused=1")
        assert not recent_perception(r, "u", 0)
        assert not search_perception(r, "u", 0, "手机", 5)
        r.db.execute("UPDATE support_state SET paused=0")
        now += timedelta(seconds=6)
        assert not recent_perception(r, "u", 0)
        assert not search_perception(r, "u", 0, "手机", 5)
        r.configure(SupportAgentSettings(enabled=True, allow_perception=False), {"u"})
        assert not recent_perception(r, "u", 0)
        assert not search_perception(r, "u", 0, "手机", 5)


def test_location_and_credential_guards(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        device = setup(store, location=True).perception.connect("private-device")
        r = store.support
        fix = {
            "latitude": 31.123456,
            "longitude": 120.123456,
            "accuracy_m": 5,
            "coordinate_system": "wgs84",
        }
        receipt = asyncio.run(
            device.observe("mobile.location", {**fix, "kind": "arrival"}, occurred_at=NOW)
        )
        store.finish_mobile_location(receipt.event.event_id, "private address")
        for title in ["api_key=abcdef", "private@example.org", "31.123456", "foo\nbar"]:
            asyncio.run(
                device.observe(
                    "desktop.window_span",
                    {"foreground_app": "Code", "window_title": title, "duration_seconds": 60},
                    occurred_at=NOW,
                )
            )
        lines = recent_perception(r, "u", 0)
        assert [line.split(" · ", 1)[1] for line in lines] == ["Code（共 4 次）", "到达"]
        (arrival,) = search_perception(r, "u", 0, "到达", 5)
        assert arrival.endswith(" · 到达") and "address" not in arrival
        for term in ["abcdef", "private", "31.123456", "foo"]:
            assert not search_perception(r, "u", 0, term, 5)
        r.configure(SupportAgentSettings(enabled=True, allow_perception=True), {"u"})
        receipt = asyncio.run(
            device.observe("mobile.location", {**fix, "kind": "departure"}, occurred_at=NOW)
        )
        store.finish_mobile_location(receipt.event.event_id, "private address")
        assert not recent_perception(r, "u", 0)
        assert not search_perception(r, "u", 0, "离开", 5)


def test_recent_limit_and_malformed_title_history(tmp_path: Path) -> None:
    with SQLiteStore(tmp_path / "db", clock=lambda: NOW) as store:
        device = setup(store).perception.connect("private-device", conversation_id="chat")
        for index in range(20):
            asyncio.run(
                device.observe(
                    "reader.progress",
                    {"format": "agent", "book_id": "Python", "chapter": index},
                    occurred_at=NOW,
                )
            )
        asyncio.run(
            device.observe(
                "desktop.window_span",
                {
                    "foreground_app": "Code",
                    "window_title": "fallback",
                    "work_objects": [{"window_title": "unverified"}],
                    "duration_seconds": 45,
                },
                occurred_at=NOW,
            )
        )
        lines = recent_perception(store.support, "u", 0)
        assert len(lines) == 12
        assert lines[0].endswith(" · Code")
        assert lines[1].endswith(" · Python · 第 19 章")
        assert lines[-1].endswith(" · Python · 第 9 章")
        assert not search_perception(store.support, "u", 0, "unverified", 5)


def test_old_problems_and_repeated_work_survive_a_burst_of_recent_noise(tmp_path: Path) -> None:
    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        device = setup(store).perception.connect("private-device", conversation_id="chat")

        def visit(title: str) -> None:
            nonlocal now
            start = now.isoformat()
            now += timedelta(seconds=15)
            asyncio.run(
                device.observe(
                    "desktop.window_span",
                    {
                        "foreground_app": "Chrome",
                        "window_title": title,
                        "duration_seconds": 15,
                        "started_at": start,
                        "ended_at": now.isoformat(),
                    },
                    occurred_at=now,
                )
            )

        visit("过期的报错")
        now += timedelta(days=2)
        visit("同步一直失败")
        now += timedelta(days=3)
        visit("编曲教程")
        now += timedelta(days=2)
        for _ in range(3):
            visit("电路图设计")
        now += timedelta(hours=3)
        for i in range(145):
            visit("新标签页 - Google Chrome" if i % 2 else f"普通页面 {i}")
        visit("当前项目")

        lines = recent_perception(store.support, "u", 0)
        assert len(lines) == 12 and lines[0].endswith("当前项目")
        text = "\n".join(lines)
        assert "同步一直失败" in text and "编曲教程" in text
        assert "电路图设计（共 3 次）" in text
        assert "过期" not in text and "新标签页" not in text
        assert not search_perception(store.support, "u", 0, "过期", 5)
        assert not search_perception(store.support, "u", 0, "新标签页", 5)


def test_search_keeps_specific_evidence_ahead_of_more_recent_brief_visits(tmp_path: Path) -> None:
    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        device = setup(store).perception.connect("private-device")

        def visit(*titles: str) -> None:
            nonlocal now
            start = now
            changes = []
            for title in titles:
                changes.append({"window_title": title, "occurred_at": now.isoformat()})
                now += timedelta(seconds=4 if title.startswith("短访") else 15)
            asyncio.run(
                device.observe(
                    "desktop.window_span",
                    {
                        "foreground_app": "Chrome",
                        "started_at": start.isoformat(),
                        "ended_at": now.isoformat(),
                        "duration_seconds": (now - start).total_seconds(),
                        "work_objects": changes,
                    },
                    occurred_at=now,
                )
            )

        visit("RP2040 编译失败", "RP2040 文档", "RP2040 登录", "另一项工作")
        visit("RP2040 构建指南", "短访 RP2040 私有标题")
        for _ in range(4):
            visit("另一项工作", "短访 RP2040 私有标题")

        def search(limit: int) -> list[str]:
            return search_perception(store.support, "u", 0, "rp2040", limit)

        hits = search(3)
        assert len(hits) == 3
        assert hits[0].endswith("Chrome · 多次短暂查看 RP2040（弱线索）")
        assert hits[1].endswith("Chrome · RP2040 构建指南")
        assert hits[2].endswith("Chrome · RP2040 编译失败")
        assert search(2) == hits[1:]
        assert len(search(10)) == 6
        assert not any(s in str(search(10)) for s in ("登录", "私有标题", "另一项工作"))


def test_brief_revisits_yield_only_a_weak_topic_after_enough_dwell(tmp_path: Path) -> None:
    now = NOW
    with SQLiteStore(tmp_path / "db", clock=lambda: now) as store:
        device = setup(store).perception.connect("private-device")

        def visit(topic: str, seconds: float = 1.2) -> None:
            nonlocal now
            start = now.isoformat()
            brief = (now + timedelta(seconds=15)).isoformat()
            finish = (now + timedelta(seconds=15 + seconds)).isoformat()
            now += timedelta(seconds=30)
            asyncio.run(
                device.observe(
                    "desktop.window_span",
                    {
                        "foreground_app": "Chrome",
                        "started_at": start,
                        "ended_at": now.isoformat(),
                        "duration_seconds": 30,
                        "work_objects": [
                            {"window_title": "常规资料", "occurred_at": start},
                            {"window_title": topic, "occurred_at": brief, "ended_at": finish},
                        ],
                        "input_segments": [{"occurred_at": brief, "text": "private input"}],
                        "visual_observations": [{"occurred_at": brief, "text": "private pixel"}],
                    },
                    occurred_at=now,
                )
            )

        # Explicit ended_at controls duration, even though the visit continues for 15 seconds.
        topic = "工作区私有标题 - STM32 开发板 - Google Chrome"
        for _ in range(6):
            visit(topic)
        assert "STM32" not in str(recent_perception(store.support, "u", 0))
        assert not search_perception(store.support, "u", 0, "STM32", 5)
        for _ in range(5):
            visit(topic)
        for _ in range(3):
            visit("API_KEY=hidden AB123", 5)
            visit("联系 private@example.org AB124", 5)
            visit("登录校验码 AB126", 5)
            visit("AB127", 5)
            visit("另一个资料主题 AB128", 5)
        for _ in range(2):
            visit("AB125 手册", 6)
        now += timedelta(days=1)
        for index in range(140):
            asyncio.run(
                device.observe(
                    "reader.progress",
                    {"format": "agent", "book_id": "技术书", "chapter": index},
                    occurred_at=now,
                )
            )
        now += timedelta(hours=2)
        # Even a wall of frequently revisited controls cannot crowd out the best
        # weak cue. Keep a genuine error and the latest detail from another app.
        for name in ["编译失败", *[f"控制面板 {i}" for i in range(13)] * 7]:
            now += timedelta(seconds=10)
            asyncio.run(
                device.observe(
                    "desktop.window_span",
                    {
                        "foreground_app": "Chrome",
                        "window_title": name,
                        "duration_seconds": 10,
                    },
                    occurred_at=now,
                )
            )
        lines = recent_perception(store.support, "u", 0)
        assert len(lines) == 12
        (weak,) = (line for line in lines if "STM32" in line)
        assert "弱线索" in weak and "共 11 次" in weak
        assert "编译失败" in str(lines) and "第 139 章" in str(lines)
        assert not any(s in str(lines) for s in ("private", "私有标题", "开发板", "AB12"))
        # Search can see a specific book entry even beyond the 96 per-hour startup sample.
        (chapter,) = search_perception(store.support, "u", 0, "第 1 章", 5)
        assert chapter.endswith("阅读 · 技术书 · 第 1 章")
        hits = search_perception(store.support, "u", 0, "stm32", 4)
        assert len(hits) == len({line.split("]")[0] for line in hits}) == 4
        assert all(line.endswith(" · Chrome · 多次短暂查看 STM32（弱线索）") for line in hits)
        for term in ["开发板", "私有标题", "private", "AB123", "AB124", "AB125", "AB126", "AB127"]:
            assert not search_perception(store.support, "u", 0, term, 5)
        now += timedelta(minutes=22)
        assert recent_perception(store.support, "u", 0) == lines

        # Re-evaluate visibility on every run. A revoked projection cannot tip the threshold.
        store._connection.execute(
            "UPDATE activity_projections SET perception_line='' WHERE activity_seq<=5"
        )
        assert "STM32" not in str(recent_perception(store.support, "u", 0))
        assert not search_perception(store.support, "u", 0, "STM32", 5)
