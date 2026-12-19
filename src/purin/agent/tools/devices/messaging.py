"""Shared delivery checks and file snapshots for instant and scheduled notifications."""

import asyncio
import hashlib
import json
import mimetypes
import os
import stat
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path, PureWindowsPath
from typing import TYPE_CHECKING, Any

from purin.agent import Tool, ToolContext, ToolResult
from purin.agent.tools.devices.parameters import (
    DeviceNotifyRequest,
    SupportAttachment,
)
from purin.events.storage import notifications
from purin.events.storage.sqlite import SQLiteStore

if TYPE_CHECKING:
    from purin.events.core.attachments import HistoryAttachment

# Prefer standard types to machine-specific overrides such as Excel claiming .csv on Windows.
_STANDARD_MIME = mimetypes.MimeTypes()


def _relative(value: str) -> Path:
    portable = PureWindowsPath(value)
    if (
        portable.drive
        or portable.root
        or not portable.parts
        or ".." in portable.parts
        or any(
            PureWindowsPath(p).is_reserved()
            or p.endswith((" ", "."))
            or any(ord(c) < 32 or c in '<>:"|?*' for c in p)
            for p in portable.parts
        )
    ):
        raise ValueError("请选择工作目录内的普通文件")
    if len(portable.name.encode("utf-8")) > 255:
        raise ValueError("附件文件名过长")
    return Path(*portable.parts)


def _snapshot(
    root: Path, relative: Path, name: str, mime: str, remaining: int
) -> notifications.FileSnapshot:
    path = root / relative
    # Open each POSIX component relative to an already-open directory to prevent link swaps.
    with ExitStack() as stack:
        if os.open in os.supports_dir_fd and hasattr(os, "O_NOFOLLOW"):
            directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | os.O_NOFOLLOW
            fd = os.open(root, directory_flags)
            stack.callback(os.close, fd)
            for part in relative.parts[:-1]:
                fd = os.open(part, directory_flags, dir_fd=fd)
                stack.callback(os.close, fd)
            file_flags = os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_NONBLOCK", 0)
            fd = os.open(relative.name, file_flags, dir_fd=fd)
            stream = stack.enter_context(os.fdopen(fd, "rb"))
        else:
            if path.resolve(strict=True) != path or not path.is_file():
                raise ValueError("请选择工作目录内的普通文件")
            stream = stack.enter_context(path.open("rb"))
            if path.resolve(strict=True) != path or not os.path.samestat(
                path.stat(), os.fstat(stream.fileno())
            ):
                raise ValueError("附件路径已变化，请重试")
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("附件必须是普通文件")
        limit = min(remaining, notifications.MAX_FILE_BYTES)
        if info.st_size > limit:
            raise ValueError("附件超出大小限制：单个最多 8 MiB，合计最多 16 MiB")
        data = stream.read(info.st_size + 1)
        if len(data) != info.st_size or os.fstat(stream.fileno()).st_mtime_ns != info.st_mtime_ns:
            raise ValueError("读取期间附件已修改，请重试")
    return notifications.FileSnapshot(name, mime, data)


def _snapshots(sources: list[tuple[Path, Path, str, str]]) -> list[notifications.FileSnapshot]:
    remaining = notifications.MAX_TOTAL_BYTES
    files = []
    for root, relative, name, mime in sources:
        try:
            file = _snapshot(root, relative, name, mime, remaining)
        except (OSError, RuntimeError) as exc:
            raise ValueError(f"无法打开附件「{name}」") from exc
        remaining -= len(file.data)
        files.append(file)
    return files


@dataclass(frozen=True, slots=True)
class DeviceNotifier:
    store: SQLiteStore
    user: str
    conversation: str
    targets: Callable[[], frozenset[str]]
    workspace: Path
    resolve_history: Callable[[SQLiteStore, str, str, str], "HistoryAttachment"]

    def check_targets(self, args: DeviceNotifyRequest) -> None:
        if not self.targets().issuperset(args.targets):
            raise ValueError("请从 device_statuses 中选择 can_notify 为 true 的设备 ID")

    async def snapshots(
        self, args: DeviceNotifyRequest, run: str
    ) -> tuple[list[notifications.FileSnapshot], tuple[str, ...]]:
        relay = self.store.support.handoffs
        if relay.pure(run):
            selected = {h["id"] for h in relay.selected(run)}
            if any(
                not isinstance(ref, SupportAttachment) or ref.support_id not in selected
                for ref in args.attachments
            ):
                raise ValueError("仅能发送本轮选用的支援附件")
        sources = []
        support_files = []
        support_ids = []
        for ref in args.attachments:
            if isinstance(ref, SupportAttachment):
                if run.startswith("background:"):
                    raise ValueError("支援材料仅供主会话使用")
                support_files.append(
                    relay.artifact(self.user, self.conversation, ref.support_id, ref.artifact_id)
                )
                support_ids.append(ref.support_id)
            elif isinstance(ref, str):
                relative = _relative(ref)
                mime = (
                    _STANDARD_MIME.guess_type(relative.name)[0]
                    or mimetypes.guess_type(relative.name)[0]
                    or "application/octet-stream"
                )
                sources.append((self.workspace.resolve(), relative, relative.name, mime))
            else:
                media = self.resolve_history(
                    self.store, self.user, self.conversation, ref.history_file_id
                )
                sources.append(
                    (media.path.parent, Path(media.path.name), media.name, media.content_type)
                )
        files = await asyncio.to_thread(_snapshots, sources) if sources else []
        files.extend(support_files)
        return files, tuple(support_ids)

    async def send(
        self, args: DeviceNotifyRequest, context: ToolContext, *, trigger_at: datetime | None = None
    ) -> dict[str, Any]:
        run = context.run_id
        if not run:
            raise ValueError("发送设备消息需要已登记的 Agent 运行")
        store, user, room = self.store, self.user, self.conversation
        # Preserve the scheduled request key and fingerprint across the tool rename.
        fields = args.model_dump(mode="json")
        fields["targets"] = sorted(args.targets)
        key_parts = [run, context.call_id]
        if trigger_at is not None:
            fields["notify_at"] = trigger_at.isoformat().replace("+00:00", "Z")
        else:
            key_parts.insert(0, "device_notify")
        key = json.dumps(key_parts, separators=(",", ":"))
        fingerprint = hashlib.sha256(json.dumps(fields, sort_keys=True).encode()).hexdigest()
        info = {"targets": args.targets, "attachment_count": len(args.attachments)}
        if trigger_at is not None:
            previous = store.schedules.previous_notification(user, room, key, fingerprint)
            if previous is not None:
                return {**previous, **info}
        else:
            prior_id = store.notifications.previous_user_notification(
                user_id=user, conversation_id=room, request_key=key, fingerprint=fingerprint
            )
            if prior_id:
                return {"id": prior_id, "status": "sent", **info}

        self.check_targets(args)
        files, support_ids = await self.snapshots(args, run)
        # Device bindings can change while a local file is being read.
        self.check_targets(args)
        if trigger_at is not None:
            receipt = store.schedules.schedule_notification(
                support_ids=support_ids,
                user_id=user,
                conversation_id=room,
                targets=tuple(args.targets),
                title=args.title,
                notify_at=trigger_at,
                body=args.body,
                expires_at=args.expires_at,
                files=files,
                request_key=key,
                fingerprint=fingerprint,
                tool_run_id=run,
                tool_call_id=context.call_id,
            )
            return {**receipt, **info}
        notification_id = store.notifications.send_user_notification(
            user_id=user,
            conversation_id=room,
            targets=tuple(args.targets),
            title=args.title,
            body=args.body,
            expires_at=args.expires_at,
            files=files,
            request_key=key,
            fingerprint=fingerprint,
            tool_run_id=run,
            support_ids=support_ids,
        )
        return {"id": notification_id, "status": "sent", **info}


def device_notify_tool(notifier: DeviceNotifier) -> Tool[DeviceNotifyRequest]:
    async def execute(args: DeviceNotifyRequest, context: ToolContext) -> ToolResult:
        try:
            result = await notifier.send(args, context)
        except (ValueError, LookupError) as exc:
            return context.error(str(exc))
        return ToolResult(json.dumps(result, ensure_ascii=False))

    return Tool(
        "device_notify",
        "立即把通知正文或附件投递到本会话指定设备的收件箱。用 device_statuses 查找目标。"
        "sent 表示已写入收件箱。定时提醒用 schedule_write 的 notify_device，"
        "提问用 user_message 的 ask。",
        DeviceNotifyRequest,
        execute,
    )
