"""File metadata and authenticated downloads for perception and chat events."""

import re
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

from aiohttp import web

from purin.events.core import AudioSegmentData, EventError, EventRecord
from purin.events.core.activity import AUDIO_RECORDING_STATE_KEY, CAMERA_SPAN_STATE_KEY
from purin.events.core.attachments import HistoryAttachment
from purin.events.core.presentation import timestamp_text
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.media_file import desktop_frame_directory


def _stored_file(path: Path) -> bool:
    try:
        return path.resolve(strict=True) == path and path.is_file()
    except (OSError, RuntimeError):
        return False


class HistoryFiles:
    def __init__(self, image_directory: Path, audio_directory: Path) -> None:
        self.image_directory = image_directory.resolve()
        self.audio_directory = audio_directory.resolve()

    def _attachments(self, event: EventRecord) -> Iterator[tuple[str, HistoryAttachment]]:
        if event.layer != "perception" or event.type != "state.observed":
            return
        state_key = event.payload.get("state_key")
        if state_key == AUDIO_RECORDING_STATE_KEY:
            try:
                audio = AudioSegmentData.model_validate(event.payload.get("value"))
            except ValueError:
                return
            path = self.audio_directory / (audio.sha256 + ".ogg")
            if _stored_file(path):
                stamp = event.occurred_at.strftime("%Y%m%dT%H%M%SZ")
                yield (
                    event.event_id,
                    HistoryAttachment(
                        path,
                        f"recording-{stamp}-{audio.sequence}-{audio.sha256[:8]}.ogg",
                        "audio/ogg",
                        timestamp_text(event.occurred_at),
                    ),
                )
            return

        fingerprint = event.correlation_id or ""
        frames = event.payload.get("frames")
        if (
            state_key not in ("desktop.window_span", "mobile.app_usage", CAMERA_SPAN_STATE_KEY)
            or not re.fullmatch(r"desktop-window:[0-9a-f]{64}", fingerprint)
            or not isinstance(frames, list)
        ):
            return
        directory = desktop_frame_directory(
            self.image_directory, event.user_id, event.device_id, fingerprint
        )
        for index, frame in enumerate(frames):
            if not isinstance(frame, dict):
                continue
            digest, when = frame.get("sha256"), frame.get("occurred_at")
            if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
                continue
            if not isinstance(when, str):
                continue
            try:
                timestamp = datetime.fromisoformat(when).astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
            except (ValueError, OverflowError):
                continue
            path = directory / (digest + ".jpg")
            if _stored_file(path):
                title = frame.get("window_title")
                yield (
                    f"{event.event_id}:frame:{index}",
                    HistoryAttachment(
                        path,
                        f"screenshot-{timestamp}-{index + 1}-{digest[:8]}.jpg",
                        "image/jpeg",
                        when,
                        title if isinstance(title, str) else None,
                    ),
                )

    def describe(self, event: EventRecord) -> list[dict[str, str]]:
        images = event.payload.get("image_hashes")
        if event.layer == "conversation":
            names = event.payload.get("image_names")
            files = [
                {
                    "id": f"{event.event_id}:chat:{i}",
                    "name": str(names[i])
                    if isinstance(names, list) and i < len(names)
                    else f"聊天图片-{i + 1}.jpg",
                    "content_type": "image/jpeg",
                }
                for i in range(len(images) if isinstance(images, list) else 0)
            ]
            docs = event.payload.get("documents")
            if isinstance(docs, list):
                files.extend(
                    {
                        "id": str(doc["id"]),
                        "name": str(doc["name"]),
                        "content_type": "application/octet-stream",
                    }
                    for doc in docs
                    if isinstance(doc, dict)
                )
            return files
        files = []
        for id_, attachment in self._attachments(event):
            item = {"id": id_, "name": attachment.name, "content_type": attachment.content_type}
            if attachment.occurred_at is not None:
                item["occurred_at"] = attachment.occurred_at
                if attachment.window_title:
                    item["window_title"] = attachment.window_title
            files.append(item)
        return files

    def resolve(
        self, store: SQLiteStore, user_id: str, conversation_id: str, event_id: str
    ) -> HistoryAttachment:
        owner_id = event_id.partition(":frame:")[0]
        try:
            event = store.get_event(owner_id, user_id=user_id)
        except EventError:
            raise LookupError("此会话没有该附件") from None
        if event.conversation_id not in (None, conversation_id):
            raise LookupError("此会话没有该附件")
        for id_, attachment in self._attachments(event):
            if id_ == event_id:
                return attachment
        raise LookupError("此会话没有该附件")

    def download(
        self, store: SQLiteStore, user_id: str, conversation_id: str, event_id: str
    ) -> web.FileResponse:
        try:
            attachment = self.resolve(store, user_id, conversation_id, event_id)
        except LookupError:
            raise web.HTTPNotFound from None
        return web.FileResponse(
            attachment.path,
            headers={
                "Content-Type": attachment.content_type,
                "Content-Disposition": f'attachment; filename="{attachment.name}"',
                "Cache-Control": "private, no-store",
                "X-Content-Type-Options": "nosniff",
            },
        )
