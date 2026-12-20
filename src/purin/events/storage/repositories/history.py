"""面向设备与管理后台的历史记录和感知处理过程查询。"""

from typing import TYPE_CHECKING, Any

from purin.events.storage.history import (
    HistoryItem,
    browse,
)
from purin.events.storage.perception_run_details import RunActivities, perception_run_activities
from purin.events.storage.perception_stages import perception_stages
from purin.events.storage.read_snapshot import read_snapshot

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore


class HistoryStore:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store

    def latest_perception_trigger(self, user_id: str) -> int:
        row = self._store._connection.execute(
            "SELECT r.id FROM agent_runs r JOIN perception_run_triggers t ON t.run_id=r.id "
            "WHERE r.user_id=? AND r.agent='perception' ORDER BY r.id DESC LIMIT 1",
            (user_id,),
        ).fetchone()
        return int(row[0]) if row is not None else 0

    def current_summary(self, user_id: str, conversation_id: str) -> dict[str, Any] | None:
        self._store._check_scope(conversation_id, user_id)
        row = self._store._connection.execute(
            "SELECT summary AS text,summarized_messages AS covered,compactions "
            "FROM session_model_state WHERE conversation_id=? AND summarized_messages>0",
            (conversation_id,),
        ).fetchone()
        return dict(row) if row else None

    def browse_history(
        self,
        *,
        user_id: str,
        conversation_id: str,
        view: str,
        cursor: str | None = None,
        limit: int = 50,
        run_id: int | None = None,
    ) -> tuple[list[HistoryItem], str | None]:
        with read_snapshot(self._store._connection):
            self._store._check_scope(conversation_id, user_id)
            return browse(
                self._store._connection,
                user_id,
                conversation_id,
                view,
                cursor,
                limit,
                run_id,
            )

    def perception_stages(
        self, user_id: str, conversation_id: str, event_id: str
    ) -> dict[str, Any]:
        self._store._check_scope(conversation_id, user_id)
        return perception_stages(
            self._store._connection,
            user_id,
            conversation_id,
            event_id,
        )

    def perception_run_activities(
        self, user_id: str, conversation_id: str, run_id: int,
    ) -> RunActivities:
        with read_snapshot(self._store._connection):
            self._store._check_scope(conversation_id, user_id)
            return perception_run_activities(
                self._store._connection, user_id, conversation_id, run_id, self._store.timezone,
            )
