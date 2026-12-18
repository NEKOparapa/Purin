"""User-facing projection of prepared files and ongoing support work."""

from hashlib import sha256
from typing import Any, TypedDict

from purin.events.storage.read_snapshot import read_snapshot
from purin.events.storage.repositories.support import SupportStore, instant

# Never include the agent's evidence, rule definitions, strategy or handoff envelopes.
_VISIBLE = """
    f.user_id=? AND f.room=? AND f.expires>? AND f.status IN ('active','paused')
    AND NOT EXISTS (
        SELECT 1 FROM support_preferences p WHERE p.user_id=f.user_id AND p.room=f.room
        AND p.blocked=1 AND p.target IN (f.id,'category:'||f.category,'target:'||f.target)
    )
"""
_FILES = (
    """
    FROM support_artifacts a
    JOIN support_focus f ON f.id=a.focus_id AND f.user_id=a.user_id AND f.room=a.room
    JOIN support_actions h ON h.id=a.id AND h.kind='prepare'
        AND h.user_id=a.user_id AND h.room=a.room AND h.focus_id=a.focus_id
    LEFT JOIN support_material_state m ON m.artifact_id=a.id
    WHERE """
    + _VISIBLE
    + " AND a.expires>? "
)


class Overview(TypedDict):
    materials: list[dict[str, Any]]
    focuses: list[dict[str, Any]]
    enabled: bool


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
        "enabled": data["enabled"],
        "offset": offset,
        "total": total,
        "material_count": len(files),
        "focus_count": len(work),
        "materials": rows,
        "focuses": focuses[start : start + limit - len(rows)],
    }


def overview(r: SupportStore, user: str, room: str) -> Overview:
    with read_snapshot(r.db):
        if user not in r.users:
            return {"materials": [], "focuses": [], "enabled": False}
        now = r.now()
        materials = [
            {
                "id": row["id"],
                "name": row["name"],
                "summary": row["summary"],
                "created_at": instant(row["created"]).isoformat(),
                "expires_at": instant(row["expires"]).isoformat(),
                "read": row["read_at"] is not None,
                "archived": bool(row["archived"]),
            }
            for row in r.rows(
                "SELECT a.id,a.name,h.summary,h.created,a.expires,m.read_at,m.archived "
                + _FILES
                + "ORDER BY h.created DESC,a.id",
                user,
                room,
                now,
                now,
            )
        ]
        focuses = [
            dict(row)
            for row in r.rows(
                "SELECT f.id,f.goal,f.next_step,f.status,f.version FROM support_focus f WHERE "
                + _VISIBLE
                + " ORDER BY f.updated DESC,f.id",
                user,
                room,
                now,
            )
        ]
        return {"materials": materials, "focuses": focuses, "enabled": r.active(user)}


def material(r: SupportStore, user: str, room: str, key: str, action: str) -> dict[str, str]:
    with r.store._transaction():
        if user not in r.users:
            raise LookupError
        now = r.now()
        row = r.fetch("SELECT a.data,a.digest " + _FILES + "AND a.id=?", user, room, now, now, key)
        if sha256(row["data"]).hexdigest() != row["digest"]:
            raise ValueError("Invalid material")
        r.db.execute(
            "INSERT INTO support_material_state(artifact_id,read_at,archived) VALUES(?,?,?) "
            "ON CONFLICT(artifact_id) DO UPDATE SET archived=excluded.archived WHERE ?!='read'",
            (key, now, action == "archive", action),
        )
        return {"content": row["data"].decode()} if action == "read" else {}


def change_focus(
    r: SupportStore, user: str, room: str, key: str, version: int, action: str
) -> None:
    with r.store._transaction():
        if not r.active(user):
            raise LookupError
        row = r.fetch(
            "SELECT f.version,f.status FROM support_focus f WHERE " + _VISIBLE + " AND f.id=?",
            user,
            room,
            r.now(),
            key,
        )
        status = "active" if action == "resume" else "paused"
        if version != row["version"] or status == row["status"]:
            raise ValueError("Focus changed")
        r.change_focus(user, key, status, "user")
