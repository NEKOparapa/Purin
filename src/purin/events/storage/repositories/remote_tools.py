"""Durable, at-most-once dispatch of commands to conversation-bound devices."""

import hashlib
import hmac
import json
import secrets
import sqlite3
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Annotated, Literal, Self
from uuid import uuid4

from pydantic import AwareDatetime, Field, JsonValue, model_validator

from purin.events.core.coding_agents import CODING_AGENT_NAMES, CODING_TASK_TIMEOUT_SECONDS
from purin.events.core.types import Device, EventError, EventInput, Identifier, _Record

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore

type ClientStatus = Literal["succeeded", "failed", "timed_out"]
type CallStatus = Literal["queued", "running", "succeeded", "failed", "timed_out", "expired"]
_QUEUE_SECONDS = 15
_RECEIPT_GRACE_SECONDS = 30


class RemoteCallConflict(ValueError):
    """An invocation or its receipt conflicts with the stored operation."""


class _Request(_Record):
    id: Identifier
    tool: Identifier
    arguments: dict[str, JsonValue]
    timeout_seconds: Annotated[int, Field(strict=True, ge=1, le=CODING_TASK_TIMEOUT_SECONDS)]

    @model_validator(mode="after")
    def check_timeout(self) -> Self:
        if self.timeout_seconds > 120 and self.tool not in CODING_AGENT_NAMES:
            raise ValueError("Device tool timeout exceeds 120 seconds")
        return self


class RemoteClaim(_Request):
    claim_token: str = Field(repr=False)


class RemoteCall(_Request):
    device_id: str
    status: CallStatus
    created_at: AwareDatetime
    started_at: AwareDatetime | None
    completed_at: AwareDatetime | None
    stdout: str
    stderr: str
    exit_code: int | None
    truncated: bool


def _record(row: sqlite3.Row) -> RemoteCall:
    fields = {key: row[key] for key in RemoteCall.model_fields}
    fields["arguments"] = json.loads(row["arguments"])
    return RemoteCall.model_validate(fields)


def _origin(user_id: str) -> Device:
    return Device(
        device_id="purin:internal:remote-tool:"
        + hashlib.sha256(user_id.encode()).hexdigest(),
        user_id=user_id,
        allowed_layers=("notification",),
    )


def _notice(row: sqlite3.Row, now: datetime, text: str | None = None) -> EventInput:
    if text is None:
        text = f"远程调用 {row['id']} 已结束，可按 ID 查询回执。"
    return EventInput(
        device_id=_origin(row["user_id"]).device_id,
        conversation_id=row["conversation_id"],
        layer="notification",
        type="terminal_tool.result",
        source_id="terminal_tool",
        producer_event_id=row["id"],
        correlation_id=row["id"],
        reply_device_id=row["reply_device_id"],
        occurred_at=now,
        payload={"text": text},
    )


class RemoteCallStore:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store
        self._db = store._connection

    def create(
        self,
        *,
        user_id: str,
        conversation_id: str,
        device_id: str,
        tool: str,
        arguments: dict[str, JsonValue],
        timeout_seconds: int,
        run_id: str,
        call_id: str,
        reply_device_id: str | None = None,
        available: bool = True,
    ) -> RemoteCall:
        request = _Request(
            id="rc_" + uuid4().hex, tool=tool, arguments=arguments, timeout_seconds=timeout_seconds
        )
        args = json.dumps(
            request.arguments,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        # Escaping an 8 KiB prompt into JSON can take up to six bytes per input byte.
        max_kib = 64 if tool in CODING_AGENT_NAMES else 16
        if len(args.encode()) > max_kib * 1024:
            raise ValueError(f"Tool arguments exceed {max_kib} KiB")
        if not all(isinstance(k, str) and 0 < len(k) <= 256 for k in (call_id, run_id)):
            raise ValueError("A run and tool call identifier are required")
        with self._store._transaction():
            self._store._check_scope(conversation_id, user_id)
            for target in (device_id, reply_device_id):
                if target is not None and self._store.get_device(target).user_id != user_id:
                    raise ValueError("Device belongs to a different user")
            row = self._db.execute(
                "SELECT * FROM remote_tool_calls WHERE user_id=? AND conversation_id=? "
                "AND run_id=? AND call_id=?",
                (user_id, conversation_id, run_id, call_id),
            ).fetchone()
            if row is not None:
                if (
                    row["device_id"],
                    row["tool"],
                    row["arguments"],
                    row["timeout_seconds"],
                    row["reply_device_id"],
                ) != (device_id, tool, args, timeout_seconds, reply_device_id):
                    raise RemoteCallConflict("Tool call identifier was reused with different input")
                return _record(row)
            resource = self._store.agent_runs.action_resource(
                user_id, run_id, call_id,
                ("device.call", conversation_id, device_id, tool, args, timeout_seconds,
                 reply_device_id), request.id,
            )
            if resource != request.id:
                return self.get(
                    user_id=user_id, conversation_id=conversation_id, id=resource,
                    reader_run_id=run_id,
                )
            if not available:
                raise ValueError("此设备当前未提供该工具，请用 Mcp 的 list 查看可用工具")
            self._store._register_device(_origin(user_id))
            instant = self._store.now_utc()
            now = instant.timestamp()
            row = self._db.execute(
                "INSERT INTO remote_tool_calls(id,user_id,conversation_id,device_id,tool,"
                "arguments,timeout_seconds,run_id,call_id,reply_device_id,status,created_at,"
                "deadline) VALUES(?,?,?,?,?,?,?,?,?,?,'queued',?,?) RETURNING *",
                (
                    request.id,
                    user_id,
                    conversation_id,
                    device_id,
                    tool,
                    args,
                    timeout_seconds,
                    run_id,
                    call_id,
                    reply_device_id,
                    now,
                    now + _QUEUE_SECONDS,
                ),
            ).fetchone()
            # Do not dispatch if even the smallest possible result would be undeliverable.
            self._store._check_event_size(_notice(row, instant.replace(microsecond=999999)))
            return _record(row)

    def claim(
        self,
        *,
        user_id: str,
        conversation_id: str,
        device_id: str,
        tools: Sequence[str],
        active_ms: int | None = None,
    ) -> RemoteClaim | None:
        if not tools:
            return None
        if isinstance(tools, str) or len(tools) > 64:
            raise ValueError("Invalid device tool list")
        with self._store._transaction():
            now = self._store.now_utc().timestamp()
            slots = ",".join("?" for _ in tools)
            row = self._db.execute(
                "SELECT * FROM remote_tool_calls WHERE user_id=? AND conversation_id=? "
                "AND device_id=? AND status='queued' AND deadline>? "
                f"AND (? IS NULL OR created_at>=?) AND tool IN ({slots}) "
                "ORDER BY seq LIMIT 1",
                (
                    user_id, conversation_id, device_id, now,
                    active_ms, now - (active_ms or 0) / 1000, *tools,
                ),
            ).fetchone()
            if row is None:
                return None
            token = secrets.token_urlsafe(32)
            self._db.execute(
                "UPDATE remote_tool_calls SET status='running', started_at=?,deadline=?,"
                "claim_hash=? WHERE seq=?",
                (
                    now,
                    now + row["timeout_seconds"] + _RECEIPT_GRACE_SECONDS,
                    hashlib.sha256(token.encode()).digest(),
                    row["seq"],
                ),
            )
            return RemoteClaim(
                id=row["id"],
                tool=row["tool"],
                arguments=json.loads(row["arguments"]),
                timeout_seconds=row["timeout_seconds"],
                claim_token=token,
            )

    def running_claim(
        self, *, user_id: str, conversation_id: str, device_id: str, id: str, claim_token: str
    ) -> RemoteCall:
        """Check the lease before processing any one-shot media."""
        row = self._db.execute(
            "SELECT * FROM remote_tool_calls WHERE user_id=? AND conversation_id=? "
            "AND device_id=? AND id=? AND status='running' AND deadline>?",
            (user_id, conversation_id, device_id, id, self._store.now_utc().timestamp()),
        ).fetchone()
        if row is None or not hmac.compare_digest(
            row["claim_hash"], hashlib.sha256(claim_token.encode()).digest()
        ):
            raise LookupError("Unknown or expired device tool claim")
        return _record(row)

    def complete(
        self,
        *,
        user_id: str,
        conversation_id: str,
        device_id: str,
        id: str,
        claim_token: str,
        status: ClientStatus,
        stdout: str = "",
        stderr: str = "",
        exit_code: int | None = None,
        truncated: bool = False,
        on_main_notification: Callable[[], None] | None = None,
    ) -> RemoteCall:
        if status not in ("succeeded", "failed", "timed_out"):
            raise ValueError("Invalid execution status")
        if any(len(stream.encode()) > 8192 for stream in (stdout, stderr)):
            raise ValueError("Each output stream must fit within 8 KiB")
        if exit_code is not None and (
            type(exit_code) is not int or not -(2**63) <= exit_code < 2**63
        ):
            raise ValueError("Invalid process exit code")
        if type(truncated) is not bool:
            raise ValueError("Invalid output truncation flag")
        call = None
        notify_main = False
        with self._store._transaction():
            row = self._db.execute(
                "SELECT * FROM remote_tool_calls WHERE user_id=? AND conversation_id=? "
                "AND device_id=? AND id=?",
                (user_id, conversation_id, device_id, id),
            ).fetchone()
            digest = hashlib.sha256(claim_token.encode()).digest()
            if (
                row is None
                or row["claim_hash"] is None
                or not hmac.compare_digest(row["claim_hash"], digest)
            ):
                raise LookupError("Unknown device tool claim")
            now = self._store.now_utc()
            if row["status"] == "running" and row["deadline"] <= now.timestamp():
                _, notify_main = self._expire_row(row, now)
            elif row["status"] == "running":
                call, notify_main = self._finish(
                    row, now, status, stdout, stderr, exit_code, truncated,
                )
            elif (
                row["status"],
                row["stdout"],
                row["stderr"],
                row["exit_code"],
                bool(row["truncated"]),
            ) == (status, stdout, stderr, exit_code, truncated):
                return _record(row)
        if notify_main and on_main_notification is not None:
            on_main_notification()
        if call is None:
            raise RemoteCallConflict("Call has expired or a different result was already recorded")
        return call

    def _finish(
        self,
        row: sqlite3.Row,
        now: datetime,
        status: CallStatus,
        stdout: str,
        stderr: str,
        exit_code: int | None,
        truncated: bool,
    ) -> tuple[RemoteCall, bool]:
        row = self._db.execute(
            "UPDATE remote_tool_calls SET status=?,stdout=?,stderr=?,exit_code=?,truncated=?,"
            "completed_at=?,deadline=NULL WHERE seq=? RETURNING *",
            (status, stdout, stderr, exit_code, truncated, now.timestamp(), row["seq"]),
        ).fetchone()
        call = _record(row)
        # Keep the correlation visible even if results arrive after a restart or out of order.
        prefix = f"远程调用 {call.id}，设备 {call.device_id}，工具 {call.tool}，状态 {status}。"
        summary = f"{prefix}\n退出码：{exit_code}" if exit_code is not None else prefix
        content = summary + f"\n标准输出：\n{stdout}\n标准错误：\n{stderr}"
        if truncated:
            content += "\n设备已截断输出。"
        event = _notice(row, now, content)
        try:
            self._store._check_event_size(event)
        except EventError:
            # The full receipt remains inspectable when the deployment limits event size.
            event = _notice(row, now)
            self._store._check_event_size(event)
        notify_main = self._store.agent_runs.deliver_tool_receipt(
            row["user_id"], row["run_id"], row["call_id"], event
        )
        return call, notify_main

    def _expire_row(self, row: sqlite3.Row, now: datetime) -> tuple[RemoteCall, bool]:
        reason = (
            "设备未及时领取，命令未执行。"
            if row["status"] == "queued"
            else "设备已领取，未及时回传结果，执行结果未知。"
        )
        return self._finish(row, now, "expired", "", reason, None, False)

    def expire(self, *, on_main_notification: Callable[[], None] | None = None) -> int:
        now = self._store.now_utc()
        if not self._db.execute(
            "SELECT 1 FROM remote_tool_calls WHERE deadline<=? LIMIT 1", (now.timestamp(),)
        ).fetchone():
            return 0
        with self._store._transaction():
            rows = self._db.execute(
                "SELECT * FROM remote_tool_calls WHERE deadline<=? ORDER BY deadline LIMIT 100",
                (now.timestamp(),),
            ).fetchall()
            notify_main = False
            for row in rows:
                _, queued = self._expire_row(row, now)
                notify_main |= queued
        if notify_main and on_main_notification is not None:
            on_main_notification()
        return len(rows)

    def get(
        self, *, user_id: str, conversation_id: str, id: str, reader_run_id: str | None = None
    ) -> RemoteCall:
        row = self._db.execute(
            "SELECT * FROM remote_tool_calls WHERE user_id=? AND conversation_id=? AND id=?",
            (user_id, conversation_id, id),
        ).fetchone()
        if row is None:
            raise LookupError("Unknown remote tool call")
        owner = self._store.agent_runs.tool_origin(user_id, row["run_id"])
        reader = self._store.agent_runs.tool_origin(user_id, reader_run_id)
        if (owner["agent"] if owner else "main") != (reader["agent"] if reader else "main"):
            raise LookupError("Unknown remote tool call")
        return _record(row)
