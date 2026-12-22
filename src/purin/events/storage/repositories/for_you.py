"""Conversation inbox. Delivery and control updates share the caller's transaction."""

import sqlite3
from datetime import UTC, datetime
from hashlib import sha256
from typing import TYPE_CHECKING, Any, TypedDict
from uuid import uuid4

from purin.events.storage.read_snapshot import read_snapshot
from purin.events.storage.repositories.material_files import MaterialFiles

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
        self.files = MaterialFiles(store)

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
        key: str | None = None,
        deduplicate: bool = False,
    ) -> str:
        now = self._begin_delivery(user, room, expires_at)
        key = key or "mat_" + uuid4().hex
        raw = content.encode()
        digest = sha256(raw).hexdigest()
        if (
            deduplicate
            and self._db.execute(
                f"SELECT 1 FROM user_materials WHERE {_VISIBLE} "
                "AND (name=? COLLATE NOCASE OR digest=?) LIMIT 1",
                (user, room, now, name, digest),
            ).fetchone()
        ):
            raise ValueError("同名或相同内容的资料已存在。请先查看，只有新进展才补充原文。")
        self._db.execute(
            "INSERT INTO user_materials(id,user_id,conversation_id,"
            "name,summary,data,digest,created_at,expires_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (
                key,
                user,
                room,
                name,
                summary,
                raw,
                digest,
                now,
                expires_at,
            ),
        )
        return key

    def publish_followup(
        self,
        user: str,
        room: str,
        *,
        title: str,
        next_step: str,
        expires_at: float | None = None,
        key: str | None = None,
    ) -> str:
        now = self._begin_delivery(user, room, expires_at)
        key = key or "follow_" + uuid4().hex
        self._db.execute(
            "INSERT INTO user_followups(id,user_id,conversation_id,"
            "title,next_step,updated_at,expires_at) VALUES(?,?,?,?,?,?,?)",
            (key, user, room, title, next_step, now, expires_at),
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
                {**dict(row), "standalone": True}
                for row in self._db.execute(
                    "SELECT id,title AS goal,next_step,status,version FROM user_followups "
                    f"WHERE {_VISIBLE} AND status!='closed' ORDER BY updated_at DESC,id",
                    scope,
                )
            ]
            return {"materials": materials, "focuses": focuses}

    def attachment(self, user: str, room: str, key: str, file_id: str) -> dict[str, Any]:
        row = self._db.execute(
            "SELECT id,name,sha256,size FROM material_files WHERE material_id IN "
            f"(SELECT id FROM user_materials WHERE {_VISIBLE} AND id=?) AND id=?",
            (user, room, self._store.now_utc().timestamp(), key, file_id),
        ).fetchone()
        if row is None:
            raise LookupError("NOT_FOUND")
        return dict(row)

    def material(self, user: str, room: str, key: str, action: str) -> dict[str, Any]:
        with self._store._transaction():
            now = self._store.now_utc().timestamp()
            scope = user, room, now, key
            row = self._db.execute(
                f"SELECT data,digest,version FROM user_materials WHERE {_VISIBLE} AND id=?", scope
            ).fetchone()
            if row is None:
                raise LookupError
            content = _content(row)
            if action == "read":
                self._db.execute(
                    "UPDATE user_materials SET read_at=? WHERE id=? AND read_at IS NULL",
                    (now, key),
                )
                return {
                    "content": content,
                    "version": row["version"],
                    "attachments": self.files.metadata(key),
                }
            if action not in ("archive", "restore"):
                raise ValueError("Unknown action")
            self._db.execute(
                "UPDATE user_materials SET archived=? WHERE id=?", (action == "archive", key)
            )
            return {}

    def annotations(
        self,
        user: str,
        room: str,
        key: str,
        *,
        action: str = "list",
        version: int | None = None,
        annotation_id: str | None = None,
        text: str = "",
        quote: str = "",
    ) -> list[dict[str, Any]]:
        """Keep the reader's notes separate from the delivered copy and agent inbox."""
        with self._store._transaction() if action != "list" else read_snapshot(self._db):
            now = self._store.now_utc().timestamp()
            material = self._db.execute(
                f"SELECT version FROM user_materials WHERE {_VISIBLE} AND id=?",
                (user, room, now, key),
            ).fetchone()
            if material is None:
                raise LookupError
            if action == "add":
                if version != material["version"]:
                    raise ValueError("material_changed")
                self._db.execute(
                    "INSERT INTO material_annotations"
                    "(id,material_id,material_version,quote,text,updated_at) VALUES(?,?,?,?,?,?)",
                    (uuid4().hex, key, version, quote.strip(), text.strip(), now),
                )
            elif action in ("edit", "delete"):
                # Compare the individual annotation revision, never overwrite another device.
                target = (key, annotation_id, version)
                where = "WHERE material_id=? AND id=? AND version=?"
                if action == "edit":
                    cursor = self._db.execute(
                        "UPDATE material_annotations SET text=?,updated_at=?,version=version+1 "
                        + where,
                        (text.strip(), now, *target),
                    )
                else:
                    cursor = self._db.execute("DELETE FROM material_annotations " + where, target)
                if not cursor.rowcount:
                    raise ValueError("annotation_changed")
            elif action != "list":
                raise ValueError("invalid_action")
            return [
                {
                    **dict(row),
                    "updated_at": datetime.fromtimestamp(row["updated_at"], UTC).isoformat(),
                }
                for row in self._db.execute(
                    "SELECT id,material_version,quote,text,version,updated_at "
                    "FROM material_annotations WHERE material_id=? ORDER BY updated_at DESC,id",
                    (key,),
                )
            ]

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
                "attachments": self.files.metadata(key),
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

    def change_followup(self, user: str, room: str, key: str, version: int, action: str) -> None:
        status = {"pause": "paused", "resume": "active"}[action]
        with self._store._transaction():
            now = self._store.now_utc().timestamp()
            row = self._db.execute(
                f"SELECT status,version FROM user_followups WHERE {_VISIBLE} AND id=? "
                "AND status!='closed'",
                (user, room, now, key),
            ).fetchone()
            if row is None:
                raise LookupError
            if version != row["version"] or status == row["status"]:
                raise ValueError("Follow-up changed")
            self._db.execute(
                "UPDATE user_followups SET status=?,updated_at=?,version=version+1 WHERE id=?",
                (status, now, key),
            )
