"""Exercise the administrator's read-only views with real scheduled and delivered items."""

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path

from aiohttp.test_utils import TestClient, TestServer
from bs4 import BeautifulSoup
from pydantic import SecretStr

from purin.config.models import (
    HTTPAdminSettings,
    HTTPDeviceSettings,
    HTTPSettings,
    SupportAgentSettings,
)
from purin.events.ingress.gateway import EventGateway
from purin.events.storage.notifications import FileSnapshot
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http import HTTPInterface


def test_dispatch_navigation_and_read_only_views(tmp_path: Path) -> None:
    async def check() -> None:
        now = datetime(2026, 12, 16, 15, 55, tzinfo=UTC)
        password = "test-local-dispatch"
        with SQLiteStore(clock=lambda: now) as store:
            interface = HTTPInterface(
                HTTPSettings(
                    enabled=True,
                    admin=HTTPAdminSettings(enabled=True),
                    devices=[
                        HTTPDeviceSettings(
                            device_id="pc",
                            user_id="u",
                            conversation_id="chat",
                            device_type="desktop",
                            token=SecretStr("test-token"),
                        )
                    ],
                ),
                EventGateway(store),
                environ={"PURIN_ADMIN_PASSWORD": password},
                base_dir=tmp_path,
            )
            store.register_conversation("work", "u")
            store.register_conversation("other", "v")
            store.support.configure(SupportAgentSettings(), {"u"})
            for room, user in (("work", "u"), ("other", "v")):
                store.schedules.create_schedule(
                    user_id=user,
                    conversation_id=room,
                    title="其他会话的安排",
                    trigger_at=now + timedelta(hours=2),
                )
            store.schedules.create_schedule(
                user_id="u",
                conversation_id="chat",
                title="整理会议纪要",
                content="列出决定和下一步",
                trigger_at=now + timedelta(minutes=10),
            )
            store.notifications.send_user_notification(
                user_id="u",
                conversation_id="chat",
                targets=("pc",),
                title="请核对行程",
                body="明早出发",
                expires_at=None,
                files=[],
                request_key="immediate",
                fingerprint="immediate",
            )
            plan = store.schedules.schedule_notification(
                user_id="u",
                conversation_id="chat",
                notify_at=now + timedelta(minutes=5),
                targets=("pc",),
                title="会议提醒",
                body="带上资料",
                expires_at=None,
                files=[FileSnapshot("议程.txt", "text/plain", b"agenda")],
                request_key="later",
                fingerprint="later",
            )
            with store._transaction():
                for room, title in (("chat", "复查开发板进展"), ("work", "其他会话的触发器")):
                    store.schedules.create_schedule(
                        user_id="u",
                        conversation_id=room,
                        title=title,
                        recipient="support",
                        created_by="support",
                        daily_time="00:00",
                        weekdays=[4, 6],
                    )
                inbox = store.for_you
                material = inbox.deliver_material(
                    "u",
                    "chat",
                    name="调试清单.md",
                    summary="先排查供电",
                    content="**检查电压**\n\n<script>unsafe()</script>\n\n![a](https://example.org/a)",
                )
                archive = inbox.deliver_material(
                    "u",
                    "chat",
                    name="已归档.txt",
                    summary="旧记录",
                    content="归档正文",
                )
                private = inbox.deliver_material(
                    "u",
                    "work",
                    name="工作记录.md",
                    summary="私有",
                    content="其他会话的资料",
                )
                inbox.publish_followup("u", "chat", title="测试串口", next_step="核对波特率")
            inbox.material("u", "chat", archive, "archive")
            path = "/admin/dispatch"
            headers = {"X-Forwarded-Proto": "https"}
            async with TestClient(TestServer(interface.create_app())) as client:
                login = await client.get(path, headers=headers, allow_redirects=False)
                assert login.headers["Location"] == "/admin/login"
                origin = str(client.make_url("/").origin().with_scheme("https"))
                auth = await client.post(
                    "/admin/login",
                    headers={**headers, "Origin": origin},
                    data={"password": password},
                    allow_redirects=False,
                )
                headers["Cookie"] = "__Host-purin-admin=" + auth.cookies["__Host-purin-admin"].value

                async def page(url: str) -> BeautifulSoup:
                    async with client.get(url, headers=headers, allow_redirects=False) as response:
                        assert response.status == 200, await response.text()
                        assert "no-store" in response.headers["Cache-Control"]
                        return BeautifulSoup(await response.text(), "html.parser")

                cal = await page(path)
                assert cal.select_one("aside a[aria-current]").text == "调度中心"
                assert [a.text for a in cal.select(".record-views a")] == [
                    "日程表",
                    "投递器",
                ]
                assert len(cal.select(".dispatch-row")) == 4
                assert "其他会话" not in cal.text
                assert "2026-12-17 00:05" in cal.text and "议程.txt" in cal.text
                assert "请核对行程" in cal.text and "列出决定和下一步" in cal.text
                today = await page(path + "?date=2026-12-16")
                assert len(today.select(".dispatch-row")) == 1 and "请核对行程" in today.text
                now += timedelta(minutes=5)
                assert (
                    store.schedules.dispatch_due_schedules(notification_targets=lambda *_: ("pc",))
                    == 3
                )
                store.notifications.card_action(
                    user_id="u",
                    conversation_id="chat",
                    device_id="pc",
                    notification_id=plan["id"],
                    action="confirm",
                )
                sent = await page(path + "?kind=notify_device&date=2026-12-17")
                assert len(sent.select(".dispatch-row")) == 1
                assert "已确认" in sent.text and "议程.txt" in sent.text
                assert not cal.select('a[href*="kind=support"],a[href="/admin/support"]')
                assert "复查开发板进展" in cal.text
                store.schedules.schedule_notification(
                    user_id="u", conversation_id="chat", daily_time="01:00",
                    targets=("pc",), title="收尾", body="保存文档", expires_at=None, files=[],
                    request_key="night", fingerprint="night",
                )
                recurring = await page(path + "?kind=notify_device")
                assert "每天 01:00" in recurring.text and "下次 2026-12-17 01:00" in recurring.text
                assert recurring.select_one(".schedule-actions button").text == "暂停"
                triggers = await page(path + "?kind=notify_agent")
                assert "触发器" not in cal.select_one(".record-views").text
                assert "复查开发板进展" in triggers.text and "每周四、六 00:00" in triggers.text
                assert "已交给执行方" in triggers.text and "其他会话" not in triggers.text
                assert "下次 2026-12-19 00:00" in triggers.text
                delivery = await page(cal.find("a", string="投递器")["href"])
                assert "调试清单.md" in delivery.text and "已归档.txt" not in delivery.text
                assert "工作记录.md" not in delivery.text
                doc = await page(delivery.select_one("a.dispatch-row")["href"])
                assert doc.select_one(".reader-body strong").text == "检查电压"
                assert not doc.select(".reader-body script, .reader-body img")
                assert not inbox.entry("u", "chat", material)["read"]
                archived = await page(path + "?view=delivery&kind=archived")
                archive_doc = await page(archived.select_one("a.dispatch-row")["href"])
                assert "归档正文" in archive_doc.text
                tasks = await page(path + "?view=delivery&kind=focuses")
                assert "核对波特率" in tasks.text
                for query, status in [
                    ("conversation=unknown", 404),
                    ("view=invalid", 400),
                    ("kind=support", 400),
                    ("date=2026-02-29", 400),
                    ("kind=invalid", 400),
                    ("p=0", 400),
                    ("view=calendar&view=delivery", 400),
                    ("view=delivery&item=" + private, 404),
                    ("view=delivery&conversation=other&item=" + material, 404),
                ]:
                    response = await client.get(path + "?" + query, headers=headers)
                    assert response.status == status
                for i in range(21):
                    store.schedules.create_schedule(
                        user_id="u",
                        conversation_id="work",
                        title=f"安排 {i}",
                        trigger_at=now + timedelta(days=1, minutes=i),
                    )
                first = await page(path + "?conversation=work&kind=notify_agent")
                second = await page(first.find("a", string="下一页")["href"])
                assert len(first.select(".dispatch-row")) == 20
                assert len(second.select(".dispatch-row")) == 3
                assert "安排 20" in second.text and "会议提醒" not in second.text
                now += timedelta(hours=1)
                store.schedules.dispatch_due_schedules(notification_targets=lambda *_: ("pc",))
                after = await page(path + "?kind=notify_device")
                assert "上次投递" in after.text and "下次 2026-12-18 01:00" in after.text
                assert len([r for r in after.select(".dispatch-row") if "收尾" in r.text]) == 2

    asyncio.run(check())
