"""Conversation-scoped calendar and For You inbox."""

import json
import sqlite3
from datetime import date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from aiohttp import web

from purin.events.storage.read_snapshot import read_snapshot
from purin.events.storage.repositories.support import instant
from purin.events.storage.schedules import CALENDAR_SOURCE, stamp
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.admin.memory_reader import render_markdown
from purin.interfaces.http_routes.common import HTTP_INTERFACE, HTTPError

_LIMIT = 20
_VIEWS = {"calendar": "日程表", "delivery": "投递器"}
_FILTERS = {
    "calendar": {
        "all": "全部",
        "notify_agent": "安排",
        "notify_device": "通知",
    },
    "delivery": {"materials": "资料", "focuses": "跟进事项", "archived": "已归档"},
}


def _calendar(
    db: sqlite3.Connection,
    user: str,
    room: str,
    kind: str,
    offset: int,
    day: str,
    zone: ZoneInfo,
    names: dict[str, str],
) -> list[dict[str, Any]]:
    where = "user_id=? AND conversation_id=?"
    params: list[str] = [user, room]
    if kind != "all":
        where += " AND action=?"
        params.append(kind)
    if day:
        try:
            start = datetime.combine(date.fromisoformat(day), time.min, zone)
            params.extend([stamp(start), stamp(start + timedelta(days=1))])
        except (ValueError, OverflowError):
            raise HTTPError(400, "invalid_query") from None
        where += " AND trigger_at>=? AND trigger_at<?"
    order = (
        "trigger_at,e.id"
        if day
        else (
            "triggered_at IS NOT NULL, CASE WHEN triggered_at IS NULL THEN trigger_at END,"
            "trigger_at DESC,e.id"
        )
    )
    # Join only this page. Targets are the original alert recipients, not every
    # device that subsequently read or confirmed the shared card.
    rows = db.execute(
        f"""
        WITH entries AS (
            SELECT * FROM {CALENDAR_SOURCE} e WHERE {where} ORDER BY {order} LIMIT ? OFFSET ?
        )
        SELECT e.*, coalesce(p.status,'sent') AS status,
            coalesce(p.expires_at,n.expires_at) AS expires_at,
            EXISTS(SELECT 1 FROM notification_actions
                   WHERE notification_seq=n.seq AND action='confirm') AS confirmed,
            coalesce(p.targets, (SELECT json_group_array(device_id)
                FROM notification_deliveries WHERE notification_seq=n.seq AND is_target=1)
            ) AS targets,
            CASE WHEN n.seq IS NULL THEN (SELECT json_group_array(name)
                FROM scheduled_notification_files WHERE schedule_id=e.id)
            ELSE (SELECT json_group_array(name)
                FROM notification_files WHERE notification_seq=n.seq) END AS files
        FROM entries e
        LEFT JOIN scheduled_notifications p ON (p.schedule_id=e.id OR p.id=e.id)
            AND p.user_id=e.user_id AND p.conversation_id=e.conversation_id
        LEFT JOIN user_notifications n ON n.id=coalesce(p.id,e.id)
            AND n.user_id=e.user_id AND n.conversation_id=e.conversation_id
        ORDER BY {order}
        """,
        (*params, _LIMIT + 1, offset),
    )
    result = []
    for row in rows:
        item = dict(row)
        item["targets"] = [names.get(t, t) for t in json.loads(row["targets"])]
        item["files"] = json.loads(row["files"])
        days = json.loads(row["weekdays"] or "null")
        label = (
            "每天"
            if not days or len(days) == 7
            else "每周" + "、".join("一二三四五六日"[i - 1] for i in days)
        )
        item["repeat"] = f"{label} {row['daily_time']}" if row["daily_time"] else "单次"
        if row["action"] == "notify_agent":
            item["runs"] = db.execute(
                "SELECT created,outcome FROM schedule_runs WHERE user_id=? AND schedule_id=? "
                "ORDER BY created DESC LIMIT 5",
                (user, row["id"]),
            ).fetchall()
        result.append(item)
    return result


def _delivery(
    store: SQLiteStore,
    user: str,
    room: str,
    kind: str,
    offset: int,
    item: str | None,
) -> dict[str, Any]:
    if item is not None:
        try:
            file = store.for_you.entry(user, room, item)
        except LookupError:
            raise HTTPError(404, "not_found") from None
        except ValueError:
            raise HTTPError(409, "invalid_material") from None
        if file["kind"] != "material":
            raise HTTPError(404, "not_found")
        if file["name"].lower().endswith(".md"):
            file["preview"] = render_markdown(file["content"])
        return {"file": file}
    data = store.for_you.overview(user, room)
    files = data["materials"]
    archived = sum(f["archived"] for f in files)
    counts = {
        "materials": len(files) - archived,
        "archived": archived,
        "focuses": len(data["focuses"]),
    }
    entries = (
        data["focuses"]
        if kind == "focuses"
        else [f for f in files if f["archived"] == (kind == "archived")]
    )
    return {"rows": entries[offset : offset + _LIMIT + 1], "counts": counts}


def context(request: web.Request) -> dict[str, Any]:
    interface = request.app[HTTP_INTERFACE]
    store = interface.gateway.store
    q = request.query
    view = q.get("view", "calendar")
    filters = _FILTERS.get(view)
    allowed = {"view", "conversation", "kind", "p"}
    if view == "calendar":
        allowed.add("date")
    if view == "delivery":
        allowed.add("item")
    if not filters or any(k not in allowed or len(q.getall(k)) != 1 for k in q):
        raise HTTPError(400, "invalid_query")
    kind = q.get("kind", next(iter(filters)))
    page = q.get("p", "1")
    if kind not in filters or not (1 <= len(page) <= 8 and page.isdecimal() and int(page)):
        raise HTTPError(400, "invalid_query")
    offset = (int(page) - 1) * _LIMIT
    scopes = store.conversation_scopes()
    room = q.get("conversation", scopes[0][1] if scopes else "")
    user = next((u for u, c in scopes if c == room), None)
    if user is None and ("conversation" in q or "item" in q):
        raise HTTPError(404, "conversation_not_found")
    zone = ZoneInfo(store.timezone)

    def local(value: float | str | datetime | None) -> str:
        if value is None:
            return "—"
        if isinstance(value, str):
            value = datetime.fromisoformat(value)
        elif not isinstance(value, datetime):
            value = instant(value)
        return value.astimezone(zone).strftime("%Y-%m-%d %H:%M")

    day = q.get("date", "")
    data: dict[str, Any] = {
        "views": _VIEWS,
        "view": view,
        "filters": filters,
        "kind": kind,
        "day": day,
        "scopes": scopes,
        "user": user,
        "conversation": room,
        "local": local,
        "zone": zone.key,
        "number": int(page),
        "now": stamp(store.now_utc()),
    }
    if user is None:
        return data
    db = store._connection
    with read_snapshot(db):
        if view == "calendar":
            data["rows"] = _calendar(
                db,
                user,
                room,
                kind,
                offset,
                day,
                zone,
                interface.devices.display_names(user),
            )
            data["support_active"] = store.support.active(user)
            if data["support_active"]:
                data["support_next_wake"] = store.support.state(user)["next_wake"]
                data["support_wake_times"] = store.support.cfg.wake_times
        else:
            data.update(_delivery(store, user, room, kind, offset, q.get("item")))
    if "rows" in data:
        data["more"] = len(data["rows"]) > _LIMIT
        data["rows"] = data["rows"][:_LIMIT]
    return data
