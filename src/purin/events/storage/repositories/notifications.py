"""用户通知、投递确认和通知附件。"""

from datetime import datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

from purin.events.storage import notifications, schedules

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore


class NotificationStore:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store

    def previous_user_notification(
        self, *, user_id: str, conversation_id: str, request_key: str, fingerprint: str
    ) -> str | None:
        self._store._ensure_open()
        return notifications.previous(
            self._store._connection, user_id, conversation_id, request_key, fingerprint
        )

    def send_user_notification(
        self,
        *,
        user_id: str,
        conversation_id: str,
        targets: tuple[str, ...],
        title: str,
        body: str,
        expires_at: datetime | None,
        files: list[notifications.FileSnapshot],
        request_key: str,
        fingerprint: str,
        tool_run_id: str | None = None,
    ) -> str:
        with self._store._transaction():
            self._store._check_scope(conversation_id, user_id)
            self._store.agent_runs.tool_origin(user_id, tool_run_id)
            prior = notifications.previous(
                self._store._connection, user_id, conversation_id, request_key, fingerprint
            )
            if prior is not None:
                return prior
            for target in targets:
                if self._store.get_device(target).user_id != user_id or target.startswith(
                    "purin:internal:"
                ):
                    raise ValueError("接收设备无效")
            if tool_run_id and not self._store.schedules.allow_contact(tool_run_id, reserve=True):
                raise ValueError("当前处于免打扰时段或主动联系间隔内")
            notification_id = notifications.insert(
                self._store._connection,
                user_id,
                conversation_id,
                targets,
                title,
                body,
                schedules.stamp(self._store._now()),
                schedules.stamp(expires_at) if expires_at else None,
                files,
                request_key,
                fingerprint,
            )
            return notification_id

    def list_user_notifications(
        self,
        *,
        user_id: str,
        conversation_id: str,
        device_id: str,
        cursor: str | None = None,
        limit: int = 50,
        unread_only: bool = False,
        pending_only: bool = False,
    ) -> tuple[list[notifications.NotificationItem], str | None]:
        self._store._ensure_open()
        return notifications.page(
            self._store._connection,
            (device_id, user_id, conversation_id),
            schedules.stamp(self._store._now()),
            limit,
            cursor,
            unread_only,
            pending_only,
        )

    def ack_user_notification(
        self,
        *,
        user_id: str,
        conversation_id: str,
        device_id: str,
        notification_id: str,
        read: bool = False,
    ) -> notifications.NotificationItem:
        with self._store._transaction():
            return notifications.acknowledge(
                self._store._connection,
                (device_id, user_id, conversation_id),
                notification_id,
                schedules.stamp(self._store._now()),
                read,
            )

    def card_action(
        self,
        *,
        user_id: str,
        conversation_id: str,
        device_id: str,
        notification_id: str,
        action: str,
    ) -> notifications.NotificationItem:
        store = self._store
        db = store._connection
        scope = device_id, user_id, conversation_id
        with store._transaction():
            now = store._now()
            stamp = schedules.stamp(now)
            item = notifications.delivery(db, scope, notification_id)
            if item["expires_at"] and item["expires_at"] <= stamp:
                raise ValueError("Notification expired")
            seq = item["seq"]
            notifications.record_read(db, device_id, seq, stamp)
            previous = db.execute(
                "SELECT action,schedule_id FROM notification_actions "
                "WHERE device_id=? AND notification_seq=?",
                (device_id, seq),
            ).fetchone()
            if item["confirmed"]:
                if action == "undo":
                    # Older clients could confirm separately on multiple devices.
                    db.execute(
                        "DELETE FROM notification_actions WHERE notification_seq=? "
                        "AND action='confirm'",
                        (seq,),
                    )
                elif action != "confirm":
                    raise ValueError("Notification already confirmed")
            elif action == "undo":
                if previous and previous["schedule_id"]:
                    # Only undo a pending reminder created by this device's card.
                    if not db.execute(
                        "DELETE FROM schedules WHERE id=? AND user_id=? AND conversation_id=? "
                        "AND triggered_at IS NULL",
                        (previous["schedule_id"], user_id, conversation_id),
                    ).rowcount:
                        raise ValueError("Already dispatched")
                db.execute(
                    "DELETE FROM notification_actions WHERE device_id=? AND notification_seq=?",
                    (device_id, seq),
                )
            elif previous:
                if previous["action"] != action:
                    raise ValueError("Notification already handled")
            else:
                schedule_id = None
                if action in ("snooze10", "snooze30"):
                    files = (
                        [
                            notifications.FileSnapshot(*row)
                            for row in db.execute(
                                "SELECT name,content_type,data FROM notification_files "
                                "WHERE notification_seq=? ORDER BY seq",
                                (seq,),
                            )
                        ]
                        if item["is_target"]
                        else []
                    )
                    expires = item["expires_at"]
                    key = "snooze:" + uuid4().hex
                    plan = store.schedules._schedule_notification(
                        user_id=user_id,
                        conversation_id=conversation_id,
                        notify_at=now + timedelta(minutes=10 if action == "snooze10" else 30),
                        title=item["title"],
                        body=item["body"],
                        targets=(device_id,),
                        expires_at=datetime.fromisoformat(expires) if expires else None,
                        files=files,
                        request_key=key,
                        fingerprint=key,
                    )
                    schedule_id = plan["schedule_id"]
                elif action != "confirm":
                    raise ValueError("Invalid action")
                db.execute(
                    "INSERT INTO notification_actions VALUES(?,?,?,?)",
                    (device_id, seq, action, schedule_id),
                )
            return notifications.card(
                db, notifications.delivery(db, scope, notification_id), stamp
            )

    def notification_file(
        self,
        *,
        user_id: str,
        conversation_id: str,
        device_id: str,
        notification_id: str,
        file_id: str,
    ) -> tuple[notifications.AttachmentInfo, int]:
        self._store._ensure_open()
        return notifications.file(
            self._store._connection,
            (device_id, user_id, conversation_id),
            notification_id,
            file_id,
        )

    def read_notification_chunk(self, rowid: int, offset: int, size: int) -> bytes:
        self._store._ensure_open()
        if size < 0 or size > 1024 * 1024:
            raise ValueError("Invalid file chunk size")
        with self._store._connection.blobopen(
            "notification_files", "data", rowid, readonly=True
        ) as blob:
            blob.seek(offset)
            return blob.read(size)
