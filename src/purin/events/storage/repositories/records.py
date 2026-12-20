"""User-scoped historical records, independent of the live event timeline."""

import asyncio
import hashlib
import json
import os
import re
import sqlite3
from collections.abc import Callable, Sequence
from contextlib import closing, nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import batched, chain
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Literal, Self, get_args
from uuid import uuid4

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    StringConstraints,
    field_validator,
    model_validator,
)

from purin.events.core.types import Device, EventError
from purin.events.storage.codec import encode_json
from purin.events.storage.record_payloads import PayloadAttempt, payload_path

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore

type RecordType = Literal["sms", "call_log", "contacts", "notion", "recording_list", "document"]
type BatchStatus = Literal["queued", "processing", "completed", "partial_failed", "failed"]
type ItemStatus = Literal["pending", "filtered", "processing", "processed", "failed"]
type RecordContent = str | dict[str, JsonValue]
type RecordIdentifier = Annotated[str, StringConstraints(min_length=1, max_length=256)]

MAX_BATCH_BYTES = 16 * 1024 * 1024
INLINE_BYTES = 8 * 1024


class RecordConflict(EventError):
    """A batch id was reused with different content or ownership."""


class RecordInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False, frozen=True)

    external_id: RecordIdentifier | None = None
    occurred_at: AwareDatetime
    title: Annotated[str, Field(max_length=1024)] | None = None
    content: RecordContent

    @field_validator("occurred_at", mode="before")
    @classmethod
    def parse_time(cls, value: object) -> object:
        if isinstance(value, str):
            return datetime.fromisoformat(value)
        return value

    @field_validator("occurred_at")
    @classmethod
    def normalize_time(cls, value: datetime) -> datetime:
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def finite_content(self) -> Self:
        encode_json(self.content)
        return self


class RecordBatchInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False, frozen=True)

    batch_id: RecordIdentifier | None = None
    record_type: RecordType
    source_name: RecordIdentifier = "default"
    items: list[RecordInput] = Field(min_length=1, max_length=10000)

    @field_validator("source_name", "batch_id")
    @classmethod
    def nonblank(cls, value: str | None) -> str | None:
        if value is not None and (not value.strip() or any(ord(c) < 32 for c in value)):
            raise ValueError("Record identifiers must be nonblank and contain no controls")
        return value


class RecordBatch(BaseModel):
    model_config = ConfigDict(frozen=True)

    batch_id: str
    user_id: str
    device_id: str
    record_type: RecordType
    source_name: str
    status: BatchStatus
    total_items: int
    accepted_items: int
    deduplicated_items: int
    filtered_items: int
    processed_items: int
    failed_items: int
    error: str | None
    created_at: AwareDatetime
    updated_at: AwareDatetime


class RecordItem(BaseModel):
    model_config = ConfigDict(frozen=True)

    item_id: str
    batch_id: str
    user_id: str
    record_type: RecordType
    source_name: str
    external_id: str | None
    content_sha256: str
    occurred_at: AwareDatetime
    received_at: AwareDatetime
    title: str | None
    status: ItemStatus
    attempts: int
    error: str | None




def _batch(row: sqlite3.Row) -> RecordBatch:
    return RecordBatch.model_validate({key: row[key] for key in RecordBatch.model_fields})


def _item(row: sqlite3.Row) -> RecordItem:
    return RecordItem.model_validate({key: row[key] for key in RecordItem.model_fields})


@dataclass(frozen=True, slots=True)
class _PreparedBatch:
    id: str
    record_type: RecordType
    source: str
    digest: str
    rows: list[tuple[str | None, ...]]
    payloads: dict[str, bytes]


def _prepare(batch: RecordBatchInput, prefix: str) -> _PreparedBatch:
    # Validate a snapshot: frozen Pydantic models may contain mutable nested JSON.
    batch = RecordBatchInput.model_validate(batch.model_dump())
    request = encode_json(batch.model_dump(mode="json", exclude={"batch_id"})).encode()
    if len(request) > MAX_BATCH_BYTES:
        raise ValueError("Record batch exceeds 16 MiB")
    batch_id = batch.batch_id or "rec_batch_" + uuid4().hex
    rows: list[tuple[str | None, ...]] = []
    payloads: dict[str, bytes] = {}
    for item in batch.items:
        content = encode_json(item.content)
        raw = content.encode()
        # The version includes time and title; identical texts can describe different events.
        version = encode_json(item.model_dump(mode="json", exclude={"external_id"})).encode()
        external = item.external_id
        relative = None
        if len(raw) > INLINE_BYTES:
            name = hashlib.sha256(raw).hexdigest() + ".json"
            relative = f"{prefix}/{name}"
            payloads[name] = raw
        rows.append((
            "rec_" + uuid4().hex, external, hashlib.sha256(version).hexdigest(),
            "external:" + external if external else "content", item.occurred_at.isoformat(),
            item.title, None if relative else content, relative,
        ))
    return _PreparedBatch(
        batch_id, batch.record_type, batch.source_name,
        hashlib.sha256(request).hexdigest(), rows, payloads,
    )


async def _file_io[T](
    operation: Callable[..., T], *args: object,
) -> T:
    # On cancellation, wait for the file handle to settle before cleaning the attempt.
    task = asyncio.create_task(asyncio.to_thread(operation, *args))
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    result = task.result()
    if cancelled:
        raise asyncio.CancelledError
    return result


class RecordStore:
    def __init__(self, store: "SQLiteStore", directory: Path) -> None:
        self._store = store
        self._db = store._connection
        self.directory = directory.absolute()
        database = store._database_path
        identity = os.path.normcase(str(database.resolve())) if database else uuid4().hex
        self._namespace = "imports_" + hashlib.sha256(identity.encode()).hexdigest()

    def _attempt(self) -> PayloadAttempt:
        return PayloadAttempt(self.directory, f"{self._namespace}/{uuid4().hex}")

    @staticmethod
    def _existing(
        db: sqlite3.Connection, device_id: str, batch: _PreparedBatch,
    ) -> tuple[str, RecordBatch | None]:
        row = db.execute("SELECT data FROM devices WHERE device_id=?", (device_id,)).fetchone()
        if row is None:
            raise EventError(f"Unknown device: {device_id}")
        device = Device.model_validate_json(row[0])
        if "record" not in device.allowed_layers:
            raise EventError("Device is not allowed to import records")
        row = db.execute("SELECT * FROM record_batches WHERE batch_id=?", (batch.id,)).fetchone()
        if row is None:
            return device.user_id, None
        if (row["user_id"], row["device_id"], row["request_sha256"]) != (
            device.user_id, device_id, batch.digest,
        ):
            raise RecordConflict("Record batch id conflicts with a previous import")
        return device.user_id, _batch(row)

    @staticmethod
    def _references(db: sqlite3.Connection, attempt: PayloadAttempt) -> set[str]:
        return {row[0] for row in db.execute(
            "SELECT DISTINCT payload_path FROM record_items WHERE payload_path GLOB ?",
            (f"{attempt.prefix}/*",),
        )}

    def _commit(
        self, db: sqlite3.Connection, device_id: str, batch: _PreparedBatch, now: str,
    ) -> tuple[RecordBatch, set[str], bool]:
        # Only SQL runs inside the write transaction. The unique index resolves
        # both duplicates inside this upload and races with another importer.
        with db:
            db.execute("BEGIN IMMEDIATE")
            user, existing = self._existing(db, device_id, batch)
            if existing is not None:
                return existing, set(), False
            db.execute(
                "INSERT INTO record_batches(batch_id,user_id,device_id,record_type,source_name,"
                "request_sha256,status,total_items,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,'queued',?,?,?)",
                (batch.id, user, device_id, batch.record_type, batch.source, batch.digest,
                 len(batch.rows), now, now),
            )
            inserted = 0
            paths: set[str] = set()
            for rows in batched(batch.rows, 100):
                # Stay below SQLite's historical 999-parameter limit. RETURNING gives
                # this attempt's exact referenced files, including partially deduplicated batches.
                values = ",".join(["(?,?,?,?,?,?,?,?)"] * len(rows))
                added = db.execute(
                    "WITH incoming(item_id,external_id,content_sha256,dedup_key,occurred_at,"
                    f"title,payload_json,payload_path) AS (VALUES {values}) "
                    "INSERT INTO record_items(batch_id,user_id,record_type,source_name,received_at,"
                    "item_id,external_id,content_sha256,dedup_key,occurred_at,title,payload_json,"
                    "payload_path,status) SELECT ?,?,?,?,?,incoming.*,'pending' "
                    "FROM incoming WHERE true ON CONFLICT(user_id,record_type,source_name,"
                    "dedup_key,content_sha256) DO NOTHING RETURNING payload_path",
                    (*chain.from_iterable(rows), batch.id, user, batch.record_type, batch.source,
                     now),
                ).fetchall()
                inserted += len(added)
                paths.update(row[0] for row in added if row[0] is not None)
            row = db.execute(
                "UPDATE record_batches SET accepted_items=?,deduplicated_items=?,status=? "
                "WHERE batch_id=? RETURNING *",
                (inserted, len(batch.rows) - inserted, "queued" if inserted else "completed",
                 batch.id),
            ).fetchone()
            return _batch(row), paths, bool(inserted)

    def _import(
        self, db: sqlite3.Connection, device_id: str, batch: RecordBatchInput, now: str,
        on_new_records: Callable[[str], None] | None,
    ) -> RecordBatch:
        attempt = self._attempt()
        prepared = _prepare(batch, attempt.prefix)
        _, result = self._existing(db, device_id, prepared)
        if result is not None:
            return result
        kept: set[str] | None = None
        try:
            if prepared.payloads:
                attempt.stage(prepared.payloads)
            result, kept, inserted = self._commit(db, device_id, prepared, now)
            if inserted and on_new_records is not None:
                on_new_records(result.user_id)
            return result
        finally:
            if attempt.lock is not None:
                try:
                    # An interrupted or ambiguous commit must consult SQLite. If that
                    # query also fails, retain the manifest for startup recovery.
                    attempt.finish(self._references(db, attempt) if kept is None else kept)
                finally:
                    attempt.release()

    def submit(
        self, device_id: str, batch: RecordBatchInput,
        *, on_new_records: Callable[[str], None] | None = None,
    ) -> RecordBatch:
        """Synchronous entry for callers outside the HTTP event loop."""
        self._store._ensure_open()
        return self._import(self._db, device_id, batch, self._store.now_utc().isoformat(),
                            on_new_records)

    async def submit_async(
        self, device_id: str, batch: RecordBatchInput,
        *, on_new_records: Callable[[str], None] | None = None,
    ) -> RecordBatch:
        self._store._ensure_open()
        database = self._store._database_path
        now = self._store.now_utc().isoformat()
        if database is not None:
            loop = asyncio.get_running_loop()

            def notify(user: str) -> None:
                if on_new_records is not None:
                    loop.call_soon_threadsafe(on_new_records, user)

            def write() -> RecordBatch:
                with closing(sqlite3.connect(
                    database.as_uri() + "?mode=rw", uri=True, isolation_level=None,
                )) as db:
                    db.row_factory = sqlite3.Row
                    db.execute("PRAGMA foreign_keys=ON")
                    return self._import(db, device_id, batch, now, notify)

            # Once the worker has started, let it settle its transaction and files
            # even if the requesting client disconnects.
            return await _file_io(write)

        # Anonymous in-memory databases cannot be reopened by worker connections.
        # Only the metadata transaction here needs the event loop's owning thread.
        attempt = self._attempt()
        prepared = await asyncio.to_thread(_prepare, batch, attempt.prefix)
        _, result = self._existing(self._db, device_id, prepared)
        if result is not None:
            return result
        kept: set[str] | None = None
        try:
            if prepared.payloads:
                await _file_io(attempt.stage, prepared.payloads)
            result, kept, inserted = self._commit(self._db, device_id, prepared, now)
            if inserted and on_new_records is not None:
                on_new_records(result.user_id)
            return result
        finally:
            if attempt.lock is not None:
                try:
                    if kept is None:
                        kept = self._references(self._db, attempt)
                    await _file_io(attempt.finish, kept)
                finally:
                    attempt.release()

    async def recover_payloads(self) -> None:
        """Reconcile files left before, during, or just after an SQL commit."""
        attempts = await asyncio.to_thread(
            lambda: list(PayloadAttempt.pending(self.directory, self._namespace))
        )
        for attempt in attempts:
            try:
                if await _file_io(attempt.recover):
                    await _file_io(attempt.finish, self._references(self._db, attempt))
            finally:
                attempt.release()

    def get(self, user_id: str, batch_id: str) -> RecordBatch:
        self._store._ensure_open()
        row = self._db.execute(
            "SELECT * FROM record_batches WHERE user_id=? AND batch_id=?", (user_id, batch_id)
        ).fetchone()
        if row is None:
            raise LookupError("Unknown record batch")
        return _batch(row)

    def get_item(self, user_id: str, item_id: str) -> RecordItem:
        self._store._ensure_open()
        row = self._db.execute(
            "SELECT * FROM record_items WHERE user_id=? AND item_id=?", (user_id, item_id)
        ).fetchone()
        if row is None:
            raise LookupError("Unknown record item")
        return _item(row)

    def list_items(
        self,
        user_id: str,
        *,
        limit: int = 40,
        cursor: str | None = None,
        record_type: str | None = None,
    ) -> tuple[list[RecordItem], str | None]:
        """Keyset pagination by original occurrence time, including completed records."""
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Page size must be between 1 and 100")
        if record_type is not None and record_type not in get_args(RecordType.__value__):
            raise ValueError("Invalid record type")
        self._store._ensure_open()
        clauses = ["user_id=?"]
        params: list[str | int] = [user_id]
        if record_type is not None:
            clauses.append("record_type=?")
            params.append(record_type)
        if cursor is not None:
            if not re.fullmatch(r"rec_[0-9a-f]{32}", cursor):
                raise ValueError("Invalid record cursor")
            try:
                anchor = self.get_item(user_id, cursor)
            except LookupError:
                raise ValueError("Invalid record cursor") from None
            if record_type is not None and anchor.record_type != record_type:
                raise ValueError("Invalid record cursor")
            clauses.append("(occurred_at,item_id)<(?,?)")
            params.extend((anchor.occurred_at.isoformat(), anchor.item_id))
        params.append(limit + 1)
        rows = self._db.execute(
            "SELECT * FROM record_items WHERE "
            + " AND ".join(clauses)
            + " ORDER BY occurred_at DESC,item_id DESC LIMIT ?",
            params,
        ).fetchall()
        return (
            [_item(row) for row in rows[:limit]],
            rows[limit - 1]["item_id"] if len(rows) > limit else None,
        )

    def pending(self, user_id: str, *, limit: int = 100) -> tuple[RecordItem, ...]:
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("Pending page size must be between 1 and 1000")
        self._store._ensure_open()
        return tuple(
            _item(row)
            for row in self._db.execute(
                "SELECT * FROM record_items WHERE user_id=? AND status='pending' "
                "ORDER BY occurred_at,item_id LIMIT ?",
                (user_id, limit),
            )
        )

    def pending_work(self, user_id: str) -> tuple[tuple[RecordItem, ...], bool]:
        """Return candidates, or an interrupted group to close without replay."""
        pinned = self._db.execute(
            "SELECT retry_group FROM record_items WHERE user_id=? AND status='pending' "
            "AND retry_group IS NOT NULL LIMIT 1", (user_id,),
        ).fetchone()
        if pinned is None:
            return self.pending(user_id), False
        rows = self._db.execute(
            "SELECT * FROM record_items WHERE user_id=? AND status='pending' "
            "AND retry_group=? ORDER BY occurred_at,item_id", (user_id, pinned[0]),
        )
        return tuple(_item(row) for row in rows), True

    def payload(self, item: RecordItem) -> RecordContent:
        self._store._ensure_open()
        row = self._db.execute(
            "SELECT payload_json,payload_path FROM record_items WHERE user_id=? AND item_id=?",
            (item.user_id, item.item_id),
        ).fetchone()
        if row is None:
            raise LookupError("Unknown record item")
        return self.read_payload(row["payload_json"], row["payload_path"])

    def read_payload(self, inline: str | None, relative: str | None) -> RecordContent:
        """Read an already scoped row, without using the SQLite connection from a worker thread."""
        if relative is None:
            if inline is None:
                raise EventError("Missing record content")
            raw = inline
        else:
            path = payload_path(self.directory, relative)
            with path.open("rb") as source:
                data = source.read(MAX_BATCH_BYTES + 1)
            if (
                len(data) > MAX_BATCH_BYTES
                or hashlib.sha256(data).hexdigest() + ".json" != path.name
            ):
                raise EventError("Record payload failed integrity check")
            raw = data.decode("utf-8")
        value: JsonValue = json.loads(raw)
        if not isinstance(value, (str, dict)):
            raise EventError("Invalid stored record payload")
        return value

    def previous_payload(self, item: RecordItem) -> RecordContent | None:
        """Latest already processed snapshot, never a newer fact than the incoming record."""
        if item.external_id is None:
            return None
        self._store._ensure_open()
        row = self._db.execute(
            "SELECT * FROM record_items WHERE user_id=? AND record_type=? AND source_name=? "
            "AND external_id=? AND status='processed' AND occurred_at<=? AND item_id!=? "
            "ORDER BY occurred_at DESC,received_at DESC,item_id DESC LIMIT 1",
            (
                item.user_id,
                item.record_type,
                item.source_name,
                item.external_id,
                item.occurred_at.isoformat(),
                item.item_id,
            ),
        ).fetchone()
        return self.payload(_item(row)) if row is not None else None

    def mark(
        self,
        user_id: str,
        item_ids: Sequence[str],
        *,
        status: Literal["processed", "filtered"],
        error: str | None = None,
        owner_id: str | None = None,
    ) -> None:
        if status not in {"processed", "filtered"}:
            raise ValueError("Invalid record completion status")
        self._finish(user_id, item_ids, status=status, error=error, owner_id=owner_id)

    def start(self, user_id: str, item_ids: Sequence[str], *, owner_id: str | None = None) -> None:
        """Persist the claimed group so a restart can close interrupted items."""
        with self._store._transaction():
            if owner_id is not None:
                self._store.sessions._require_scheduler(owner_id)
            now = self._store.now_utc().isoformat()
            for item_id in dict.fromkeys(item_ids):
                row = self._db.execute(
                    "UPDATE record_items SET retry_group=? WHERE user_id=? AND item_id=? "
                    "AND status='pending' RETURNING batch_id", (item_ids[0], user_id, item_id),
                ).fetchone()
                if row is None:
                    raise LookupError("Unknown pending record item")
                self._db.execute(
                    "UPDATE record_batches SET status='processing',updated_at=? WHERE batch_id=?",
                    (now, row["batch_id"]),
                )

    def fail(
        self,
        user_id: str,
        item_ids: Sequence[str],
        *,
        error: str,
        owner_id: str | None = None,
    ) -> None:
        self._finish(user_id, item_ids, status="failed", error=error, owner_id=owner_id)

    def _finish(
        self,
        user_id: str,
        item_ids: Sequence[str],
        *,
        status: str,
        error: str | None,
        owner_id: str | None,
    ) -> None:
        # Error bodies may contain model/record secrets; only persist a generic failure label.
        safe_error = "record_processing_failed" if status == "failed" else error
        # The last model page can commit its record status with the run transcript.
        with nullcontext() if self._db.in_transaction else self._store._transaction():
            if owner_id is not None:
                self._store.sessions._require_scheduler(owner_id)
            batches: set[str] = set()
            now = self._store.now_utc().isoformat()
            for item_id in dict.fromkeys(item_ids):
                row = self._db.execute(
                    "SELECT batch_id,attempts,status FROM record_items "
                    "WHERE user_id=? AND item_id=?",
                    (user_id, item_id),
                ).fetchone()
                if row is None:
                    raise LookupError("Unknown record item")
                if row["status"] not in {"pending", "processing"}:
                    continue
                attempts = row["attempts"] + (1 if status == "failed" else 0)
                if error == "interrupted":
                    attempts = max(1, row["attempts"])
                self._db.execute(
                    "UPDATE record_items SET status=?,attempts=?,error=?,processed_at=?,"
                    "retry_group=NULL WHERE item_id=?",
                    (status, attempts, safe_error, now, item_id),
                )
                batches.add(row["batch_id"])
            for batch_id in batches:
                counts = dict(
                    self._db.execute(
                        "SELECT status,COUNT(*) FROM record_items WHERE batch_id=? GROUP BY status",
                        (batch_id,),
                    ).fetchall()
                )
                pending = counts.get("pending", 0) + counts.get("processing", 0)
                failures = counts.get("failed", 0)
                successes = counts.get("processed", 0) + counts.get("filtered", 0)
                batch_status = (
                    "processing"
                    if pending
                    else "partial_failed"
                    if failures and successes
                    else "failed"
                    if failures
                    else "completed"
                )
                self._db.execute(
                    "UPDATE record_batches SET status=?,filtered_items=?,processed_items=?,"
                    "failed_items=?,error=?,updated_at=? WHERE batch_id=?",
                    (
                        batch_status,
                        counts.get("filtered", 0),
                        counts.get("processed", 0),
                        failures,
                        "record_processing_failed" if failures else None,
                        now,
                        batch_id,
                    ),
                )
