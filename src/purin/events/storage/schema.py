"""Create the event database in its current format."""

import json
import sqlite3
from importlib.resources import files
from itertools import groupby
from operator import itemgetter
from typing import TYPE_CHECKING

from purin.events.core.types import EventError
from purin.memory.security import redact

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore


SCHEMA_VERSION = 52


def _receipt_identity(content: str) -> tuple[object, ...] | None:
    if not content.startswith("{"):
        return None
    try:
        envelope = json.loads(content)
    except ValueError:
        return None
    if not all(key in envelope for key in ("run_id", "call_id", "type", "id")):
        return None
    return tuple(envelope.get(key) for key in ("run_id", "call_id", "type", "id", "occurred_at"))


class SchemaManager:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store

    def initialize(self) -> None:
        db = self._store._connection
        with self._store._transaction():
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version == SCHEMA_VERSION:
                return
            if 41 <= version < SCHEMA_VERSION:
                if version == 41:
                    self._migrate_41_to_42(db)
                if version <= 42:
                    self._migrate_42_to_43(db)
            elif version or db.execute(
                "SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*' LIMIT 1"
            ).fetchone():
                raise EventError(
                    f"Unsupported database version {version}, expected {SCHEMA_VERSION}"
                )
            else:
                self._apply_schema(db, "schema.sql")
            if version < 44:
                self._apply_schema(db, "agent_runs.sql")
            if version < 46:
                self._apply_schema(db, "activity_projections.sql")
            if 0 < version < 46:
                db.execute(
                    "INSERT INTO activity_projections(activity_seq,is_slice,dwell_threshold,"
                    "deduct_short,perception_tokens,perception_line) "
                    "SELECT activity_seq,is_slice,dwell_threshold,deduct_short,perception_tokens,"
                    "perception_line FROM timeline_batch_members"
                )
            if version < 47:
                self._apply_schema(db, "perception_run_reads.sql")
            if version < 48:
                self._apply_schema(db, "agent_tool_receipts.sql")
            if version < 49:
                self._apply_schema(db, "background_actions.sql")
            if version < 50:
                self._apply_schema(db, "background_recovery.sql")
            if version == 49:
                self._recover_memory_receipts(db)
            if version < 51:
                self._apply_schema(db, "session_context_failures.sql")
            if 0 < version < 52:
                db.execute("DROP INDEX IF EXISTS remote_tool_history")
                db.execute("DROP INDEX IF EXISTS connector_calls_history")
                if db.execute(
                    "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='connector_calls'"
                ).fetchone():
                    db.execute("ALTER TABLE connector_calls RENAME TO legacy_connector_calls")
            db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

    @staticmethod
    def _apply_schema(db: sqlite3.Connection, filename: str) -> None:
        # executescript would commit the enclosing migration before executing the DDL.
        schema = files(__package__).joinpath(filename).read_text(encoding="utf-8")
        statement = ""
        for line in schema.splitlines(keepends=True):
            statement += line
            if line.rstrip().endswith(";") and sqlite3.complete_statement(statement):
                db.execute(statement)
                statement = ""
        if statement.strip():
            raise EventError("Incomplete database schema")

    @staticmethod
    def _recover_memory_receipts(db: sqlite3.Connection) -> None:
        # v49 read and confirmed account-local FIFO prefixes of at most eight. Only the
        # first eight still pending can have appeared in an earlier failed attempt.
        windows = db.execute(
            "WITH heads AS (SELECT o.user_id,min(t.id) AS head FROM agent_tool_receipts t "
            "JOIN agent_runs o ON o.id=t.origin_run_id WHERE t.delivered_to IS NULL "
            "AND o.agent='memory' GROUP BY o.user_id), ranked AS ("
            "SELECT h.user_id,t.id,h.head,row_number() OVER (PARTITION BY h.user_id,t.id<h.head "
            "ORDER BY CASE WHEN t.id<h.head THEN -t.id ELSE t.id END) AS slot "
            "FROM agent_tool_receipts t JOIN agent_runs o ON o.id=t.origin_run_id "
            "JOIN heads h ON h.user_id=o.user_id WHERE o.agent='memory') "
            "SELECT w.user_id,w.head,t.id,t.origin_run_id,t.content,t.delivered_to,"
            "rtrim(json_extract(t.content,'$.occurred_at'),'Z') AS arrived,"
            "rtrim(d.finished_at,'Z') AS confirmed FROM ranked w "
            "JOIN agent_tool_receipts t ON t.id=w.id LEFT JOIN agent_runs d ON d.id=t.delivered_to "
            "WHERE w.slot<=8 ORDER BY w.user_id,w.id"
        )
        for user, rows in groupby(windows, key=itemgetter("user_id")):
            queue = list(rows)
            head = next(i for i, row in enumerate(queue) if row["id"] == row["head"])
            identities = [_receipt_identity(row["content"]) for row in queue]
            hidden = [redact(row["content"]) == "[敏感信息已隐藏]" for row in queue]
            messages = db.execute(
                "SELECT r.id,rtrim(r.started_at,'Z') AS started,rtrim(m.occurred_at,'Z') AS seen,"
                "json_extract(m.message,'$.text') AS text FROM agent_runs r "
                "JOIN agent_run_messages m ON m.run_id=r.id "
                "WHERE r.user_id=? AND r.agent='memory' AND r.id>? AND r.batch_key IS NOT NULL "
                "AND (r.finished_at IS NULL OR rtrim(r.finished_at,'Z')>=?) "
                "AND r.status!='completed' AND json_extract(m.message,'$.origin')='工具回执' "
                "ORDER BY r.id,m.seq", (user, queue[head]["origin_run_id"],
                                        queue[head]["arrived"] or ""),
            )
            bindings: dict[int, tuple[bool, int]] = {}
            for reader, records in groupby(messages, key=itemgetter("id")):
                logs = list(records)
                prefix = "【新到的记忆工具回执】\n"
                if len(logs) > 8 or any(not row["text"].startswith(prefix) for row in logs):
                    continue
                shown = [row["text"][len(prefix):] for row in logs]
                keys = [_receipt_identity(text) for text in shown]
                started, seen = logs[0]["started"], logs[0]["seen"]
                # When eight older acknowledgements may all postdate the read, the whole
                # transcript might precede this window. A hidden line alone proves nothing.
                older_window = head == 8 and (
                    queue[0]["confirmed"] is None or queue[0]["confirmed"] >= started
                )
                if older_window and not any(key in identities[head:] for key in keys if key):
                    continue
                matches: list[set[int]] = []
                for start in range(head + 1):
                    page = queue[start:start + len(logs)]
                    if len(page) == len(logs) and all(
                        row["origin_run_id"] < reader
                        and (row["arrived"] is None or row["arrived"] <= seen)
                        and (row["confirmed"] is None or row["confirmed"] >= started)
                        and ((key is not None and key == identities[start + offset])
                             or (shown[offset] == "[敏感信息已隐藏]" and hidden[start + offset]))
                        for offset, (row, key) in enumerate(zip(page, keys, strict=True))
                    ):
                        matches.append({row["id"] for row in page if row["delivered_to"] is None})
                    confirmed = queue[start]["confirmed"]
                    if confirmed is not None and confirmed > seen:
                        break  # This acknowledgement could not have advanced the head yet.
                certain = set.intersection(*matches) if matches else set()
                if not certain:
                    continue
                acted = bool(db.execute(
                    "SELECT 1 FROM background_action_calls WHERE run_id=? LIMIT 1", (reader,)
                ).fetchone())
                for receipt in certain:
                    if receipt not in bindings or (acted and not bindings[receipt][0]):
                        bindings[receipt] = (acted, reader)
            db.executemany(
                "UPDATE agent_tool_receipts SET first_reader=? WHERE id=? AND delivered_to IS NULL",
                ((reader, receipt) for receipt, (_, reader) in bindings.items()),
            )

    @staticmethod
    def _migrate_41_to_42(db: sqlite3.Connection) -> None:
        db.execute(
            "ALTER TABLE dispatch_jobs ADD COLUMN wake_policy TEXT NOT NULL DEFAULT 'checkpoint'"
        )
        db.execute("ALTER TABLE dispatch_jobs ADD COLUMN coalesce_key TEXT")
        db.execute("ALTER TABLE dispatch_jobs ADD COLUMN expires_at REAL")
        db.execute(
            "ALTER TABLE dispatch_jobs ADD COLUMN "
            "superseded_by TEXT REFERENCES dispatch_jobs(job_id)"
        )
        db.execute(
            "UPDATE dispatch_jobs SET wake_policy='immediate',priority=0 "
            "WHERE layer='conversation'"
        )
        db.execute(
            "UPDATE dispatch_jobs SET priority=10 WHERE layer='notification' AND priority=0"
        )
        db.execute("DROP INDEX IF EXISTS dispatch_ready")
        db.execute(
            "CREATE INDEX dispatch_ready ON dispatch_jobs(status,conversation_id,priority,seq)"
        )
        db.execute(
            "CREATE INDEX dispatch_coalesce ON dispatch_jobs(conversation_id,coalesce_key) "
            "WHERE status='queued' AND input_run_id IS NULL AND coalesce_key IS NOT NULL"
        )
        db.execute("DROP INDEX IF EXISTS profile_busy")
        db.execute(
            "CREATE INDEX profile_busy ON dispatch_jobs(user_id) "
            "WHERE status='running' OR (status='queued' AND wake_policy!='piggyback')"
        )

    @staticmethod
    def _migrate_42_to_43(db: sqlite3.Connection) -> None:
        db.execute(
            "CREATE TABLE IF NOT EXISTS perception_agent_state ("
            "user_id TEXT PRIMARY KEY,"
            "processed_seq INTEGER NOT NULL DEFAULT 0 CHECK(processed_seq >= 0),"
            "scored_seq INTEGER NOT NULL DEFAULT 0 CHECK(scored_seq >= 0),"
            "bucket_score INTEGER NOT NULL DEFAULT 0 CHECK(bucket_score >= 0),"
            "urgent_pending INTEGER NOT NULL DEFAULT 0 CHECK(urgent_pending IN (0,1)),"
            "pending_since REAL,"
            "last_run_at REAL"
            ")"
        )
