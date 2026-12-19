"""Conversation inbox. Delivery and control updates share the caller's transaction."""

import sqlite3
from datetime import UTC, datetime
from hashlib import sha256
from typing import TYPE_CHECKING, Any, TypedDict
from uuid import uuid4

from purin.events.storage.read_snapshot import read_snapshot

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore

_VISIBLE = "user_id=? AND conversation_id=? AND (expires_at IS NULL OR expires_at>?) AND blocked=0"


def _content(row: sqlite3.Row) -> str:
    if sha256(row["data"]).hexdigest() != row["digest"]:
        raise ValueError("Invalid material")
    return bytes(row["data"]).decode()


class Overview(TypedDict):
    materials: list[dict[str, Any]]
    focuses: list[dict[str, Any]]


def page(data: Overview, view: str, offset: int, limit: int) -> dict[str, object]:
    """Bound the wire response for e-ink readers. Only opened files carry a body."""
    files = [m for m in data["materials"] if m["archived"] == (view == "archived")]
    work = data["focuses"]
    materials = [] if view == "focuses" else files
    focuses = work if view in {"all", "focuses"} else []
    total = len(materials) + len(focuses)
    # Archiving the last file on the last page can shrink the result set.
    if offset >= total:
        offset = max(0, total - 1) // limit * limit
    start = max(0, offset - len(materials))
    rows = materials[offset : offset + limit]
    return {
        "offset": offset,
        "total": total,
        "material_count": len(files),
        "focus_count": len(work),
        "materials": rows,
        "focuses": focuses[start : start + limit - len(rows)],
    }


class ForYouStore:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store
        self._db = store._connection

    def _begin_delivery(self, user: str, room: str, expires_at: float | None) -> float:
        self._store._check_scope(room, user)
        now = self._store.now_utc().timestamp()
        if expires_at is not None and expires_at <= now:
            raise ValueError("Delivery already expired")
        for table in ("user_materials", "user_followups"):
            self._db.execute(
                f"DELETE FROM {table} WHERE user_id=? AND conversation_id=? AND expires_at<=?",
                (user, room, now),
            )
        return now

    def deliver_material(
        self,
        user: str,
        room: str,
        *,
        name: str,
        summary: str,
        content: str,
        expires_at: float | None = None,
        source_focus_id: str | None = None,
        key: str | None = None,
    ) -> str:
        now = self._begin_delivery(user, room, expires_at)
        key = key or "mat_" + uuid4().hex
        raw = content.encode()
        self._db.execute(
            "INSERT INTO user_materials(id,user_id,conversation_id,source_focus_id,"
            "name,summary,data,digest,created_at,expires_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                key,
                user,
                room,
                source_focus_id,
                name,
                summary,
                raw,
                sha256(raw).hexdigest(),
                now,
                expires_at,
            ),
        )
        return key

    def publish_followup(
        self,
        user: str,
        room: str,
        source: str | None,
        *,
        title: str,
        next_step: str,
        expires_at: float | None = None,
        key: str | None = None,
    ) -> str:
        now = self._begin_delivery(user, room, expires_at)
        key = key or "follow_" + uuid4().hex
        self._db.execute(
            "INSERT INTO user_followups(id,user_id,conversation_id,source_focus_id,"
            "title,next_step,updated_at,expires_at) VALUES(?,?,?,?,?,?,?,?)",
            (key, user, room, source, title, next_step, now, expires_at),
        )
        return key

    def overview(self, user: str, room: str) -> Overview:
        scope = user, room, self._store.now_utc().timestamp()
        with read_snapshot(self._db):
            materials = [
                {
                    "id": row["id"],
                    "name": row["name"],
                    "summary": row["summary"],
                    "created_at": datetime.fromtimestamp(row["created_at"], UTC).isoformat(),
                    "expires_at": datetime.fromtimestamp(row["expires_at"], UTC).isoformat()
                    if row["expires_at"] is not None
                    else None,
                    "version": row["version"],
                    "read": row["read_at"] is not None,
                    "archived": bool(row["archived"]),
                }
                for row in self._db.execute(
                    "SELECT id,name,summary,created_at,expires_at,read_at,archived,version "
                    f"FROM user_materials WHERE {_VISIBLE} ORDER BY created_at DESC,id",
                    scope,
                )
            ]
            focuses = [
                {k: row[k] for k in row.keys() if k != "standalone"}
                | ({"standalone": True} if row["standalone"] else {})
                for row in self._db.execute(
                    "SELECT id,title AS goal,next_step,status,version,"
                    "source_focus_id IS NULL AS standalone FROM user_followups "
                    f"WHERE {_VISIBLE} AND status!='closed' ORDER BY updated_at DESC,id",
                    scope,
                )
            ]
            return {"materials": materials, "focuses": focuses}

    def material(self, user: str, room: str, key: str, action: str) -> dict[str, str]:
        with self._store._transaction():
            now = self._store.now_utc().timestamp()
            scope = user, room, now, key
            row = self._db.execute(
                f"SELECT data,digest FROM user_materials WHERE {_VISIBLE} AND id=?", scope
            ).fetchone()
            if row is None:
                raise LookupError
            content = _content(row)
            if action == "read":
                self._db.execute(
                    "UPDATE user_materials SET read_at=? WHERE id=? AND read_at IS NULL",
                    (now, key),
                )
                return {"content": content}
            if action not in ("archive", "restore"):
                raise ValueError("Unknown action")
            self._db.execute(
                "UPDATE user_materials SET archived=? WHERE id=?", (action == "archive", key)
            )
            return {}

    def entry(self, user: str, room: str, key: str) -> dict[str, Any]:
        """Read an inbox item without acknowledging it on the user's behalf."""
        scope = user, room, self._store.now_utc().timestamp(), key
        row = self._db.execute(
            "SELECT id,name,summary,data,digest,version,archived,read_at,expires_at "
            f"FROM user_materials WHERE {_VISIBLE} AND id=?",
            scope,
        ).fetchone()
        if row is not None:
            return {
                "kind": "material",
                "id": key,
                "name": row["name"],
                "summary": row["summary"],
                "content": _content(row),
                "version": row["version"],
                "archived": bool(row["archived"]),
                "read": row["read_at"] is not None,
                "expires_at": datetime.fromtimestamp(row["expires_at"], UTC).isoformat()
                if row["expires_at"] is not None
                else None,
            }
        row = self._db.execute(
            "SELECT id,title,next_step,version,status FROM user_followups "
            f"WHERE {_VISIBLE} AND id=? AND status!='closed'",
            scope,
        ).fetchone()
        if row is None:
            raise LookupError("NOT_FOUND")
        return {"kind": "followup", **dict(row)}

    def update_entry(
        self, user: str, room: str, key: str, version: int, changes: dict[str, str]
    ) -> int:
        # The caller holds a write transaction, including when a staged write is replayed.
        entry = self.entry(user, room, key)
        if entry["version"] != version:
            raise ValueError("VERSION_CONFLICT")
        now = self._store.now_utc().timestamp()
        if entry["kind"] == "material":
            if changes.keys() - {"name", "summary", "content"}:
                raise ValueError("资料只可修改 name、summary 和 content")
            entry.update(changes)
            raw = entry["content"].encode()
            self._db.execute(
                "UPDATE user_materials SET name=?,summary=?,data=?,digest=?,version=version+1 "
                "WHERE user_id=? AND conversation_id=? AND id=?",
                (entry["name"], entry["summary"], raw, sha256(raw).hexdigest(), user, room, key),
            )
        else:
            if entry["status"] != "active":
                raise ValueError("USER_LOCKED")
            if changes.keys() - {"title", "next_step"}:
                raise ValueError("跟进只可修改 title 和 next_step")
            entry.update(changes)
            self._db.execute(
                "UPDATE user_followups SET title=?,next_step=?,updated_at=?,version=version+1 "
                "WHERE user_id=? AND conversation_id=? AND id=?",
                (entry["title"], entry["next_step"], now, user, room, key),
            )
        return version + 1

    def change_followup(
        self, user: str, room: str, key: str, version: int, status: str
    ) -> str | None:
        row = self._db.execute(
            "SELECT source_focus_id,status,version FROM user_followups "
            f"WHERE {_VISIBLE} AND id=? AND status!='closed'",
            (user, room, self._store.now_utc().timestamp(), key),
        ).fetchone()
        if row is None:
            raise LookupError
        if version != row["version"] or status == row["status"]:
            raise ValueError("Follow-up changed")
        if row["source_focus_id"] is None:
            self._db.execute(
                "UPDATE user_followups SET status=?,updated_at=?,version=version+1 WHERE id=?",
                (status, self._store.now_utc().timestamp(), key),
            )
            return None
        return str(row["source_focus_id"])

    def limit_followup_expiry(self, user: str, room: str, source: str, expires_at: float) -> None:
        # A card cannot offer controls beyond the work it controls.
        self._db.execute(
            "UPDATE user_followups SET expires_at=min(expires_at,?) "
            "WHERE user_id=? AND conversation_id=? AND source_focus_id=?",
            (expires_at, user, room, source),
        )

    def set_followup_status(self, user: str, room: str, source: str, status: str) -> None:
        self._db.execute(
            "UPDATE user_followups SET status=?,updated_at=?,version=version+1 "
            "WHERE user_id=? AND conversation_id=? AND source_focus_id=?",
            (status, self._store.now_utc().timestamp(), user, room, source),
        )

    def set_blocked(self, user: str, room: str, source: str, blocked: bool) -> None:
        for table in ("user_materials", "user_followups"):
            self._db.execute(
                f"UPDATE {table} SET blocked=? "
                "WHERE user_id=? AND conversation_id=? AND source_focus_id=?",
                (blocked, user, room, source),
            )
