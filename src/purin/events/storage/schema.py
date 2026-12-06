"""Create the event database in its current format."""

import sqlite3
from importlib.resources import files
from typing import TYPE_CHECKING

from purin.events.core.types import EventError

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore


SCHEMA_VERSION = 44


class SchemaManager:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store

    def initialize(self) -> None:
        db = self._store._connection
        with self._store._transaction():
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version == SCHEMA_VERSION:
                self._ensure_perception_indexes(db)
                return
            if version in (41, 42, 43):
                if version == 41:
                    self._migrate_41_to_42(db)
                if version <= 42:
                    self._migrate_42_to_43(db)
                self._ensure_perception_indexes(db)
            elif version or db.execute(
                "SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*' LIMIT 1"
            ).fetchone():
                raise EventError(
                    f"Unsupported database version {version}, expected {SCHEMA_VERSION}"
                )
            else:
                self._apply_schema(db, "schema.sql")
            self._apply_schema(db, "agent_runs.sql")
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
    def _ensure_perception_indexes(db: sqlite3.Connection) -> None:
        db.execute("CREATE INDEX IF NOT EXISTS activity_user_seq ON activity_items(user_id,seq)")
        db.execute(
            "CREATE INDEX IF NOT EXISTS device_observations "
            "ON activity_heads(user_id,occurred_at DESC) "
            "WHERE json_extract(activity_key,'$[0]')='perception'"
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
