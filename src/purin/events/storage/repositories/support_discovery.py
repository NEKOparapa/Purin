"""Discover recent changes independently of timed calendar work."""

import sqlite3
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from purin.events.storage.repositories.support import SupportStore


_DISCOVERY_INTERVAL = 4 * 3600
_DISCOVERY_SIGNALS = (
    "conversation.settled",
    "desktop.window_span",
    "mobile.app_usage",
    "reader.progress",
    "mobile.location",
)


class Discovery:
    def __init__(self, repo: "SupportStore"):
        self.r = repo
        self._next_cleanup: dict[str, float] = {}

    def _discover(self, u: str, rooms: tuple[str, ...], state: sqlite3.Row, now: float) -> None:
        r = self.r
        if (
            now - state["coverage"] < _DISCOVERY_INTERVAL
            or r.cfg.mode == "observe"
            or not r.active(u)
        ):
            return

        signals = [name for name in _DISCOVERY_SIGNALS if name in r.catalog]
        placeholders = ",".join("?" for _ in signals)
        for room in rooms:
            # Each conversation has its own clock. Reviews and other agents' work
            # must neither consume new evidence nor delay discovery across rooms.
            previous = r.one(
                "SELECT c.ready,c.state,c.expires,a.started_at FROM support_candidates c "
                "LEFT JOIN agent_runs a ON a.id=c.run_id WHERE c.user_id=? AND c.room=? "
                "AND c.kind='discovery' AND c.ready>=? ORDER BY c.rowid DESC LIMIT 1",
                u,
                room,
                state["coverage"],
            )
            last = 0.0
            if previous:
                if previous["state"] == "running" or (
                    previous["state"] == "pending" and previous["expires"] > now
                ):
                    continue
                last = (
                    datetime.fromisoformat(previous["started_at"]).timestamp()
                    if previous["started_at"]
                    else previous["ready"]
                )
            if now - last < _DISCOVERY_INTERVAL:
                continue

            # Unscoped device activity can only be attributed to a single conversation.
            changed = r.one(
                "SELECT 1 FROM support_signals WHERE user_id=? AND room IN (?,?) "
                f"AND signal IN ({placeholders}) AND occurred>=? AND known>? "
                "AND (valid_until IS NULL OR valid_until>?) "
                "AND known<=CASE WHEN signal='conversation.settled' THEN ? ELSE ? END LIMIT 1",
                u,
                room,
                "" if len(rooms) == 1 else room,
                *signals,
                max(state["coverage"], now - 7 * 86400),
                last,
                now,
                now - r.cfg.dialogue_delay,
                now - r.cfg.merge_seconds,
            )
            if changed:
                r.enqueue(
                    u,
                    room,
                    "discovery",
                    "近期对话或日常感知有新线索",
                    now,
                    now + 10800,
                )

    def receipt_rooms(self, u: str) -> set[str]:
        return {
            row["room"]
            for row in self.r.rows(
                "SELECT DISTINCT json_extract(t.content,'$.conversation_id') AS room "
                "FROM agent_tool_receipts t JOIN agent_runs o ON o.id=t.origin_run_id "
                "WHERE o.user_id=? AND o.agent='support' AND t.delivered_to IS NULL",
                u,
            )
        }

    def scan(self, u: str) -> None:
        r = self.r
        state = r.state(u)
        now = r.now()
        rooms = r.store.user_conversation_ids(u)
        # A receipt wake is a notification, not a second owner of the results.
        # Reuse a running or retrying wake, even after its initial attempt.
        needed = self.receipt_rooms(u).intersection(rooms)
        for wake in r.rows(
            "SELECT id,room,state FROM support_candidates WHERE user_id=? AND kind='receipt' "
            "AND (state='running' OR (state='pending' AND expires>?)) "
            "ORDER BY state='running' DESC, attempts DESC, rowid",
            u,
            now,
        ):
            room = wake["room"]
            if room in needed:
                needed.remove(room)
            elif wake["state"] == "pending":
                r.db.execute(
                    "UPDATE support_candidates SET state='cancelled' WHERE id=?", (wake["id"],)
                )
        for target in sorted(needed):
            r.enqueue(u, target, "receipt", "工具或设备执行回执已到达", now, now + 86400)
        self._discover(u, rooms, state, now)
        # Retention is local housekeeping, independent of model wakeups.
        if now >= self._next_cleanup.get(u, 0):
            r.db.execute(
                "DELETE FROM support_signals WHERE user_id=? AND known<?",
                (u, now - 15 * 86400),
            )
            self._next_cleanup[u] = now + 86400
