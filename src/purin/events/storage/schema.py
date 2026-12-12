"""Create the event database in its current format."""

import sqlite3
from importlib.resources import files
from typing import TYPE_CHECKING

from purin.events.core.types import EventError
from purin.events.storage.repositories.perception_agent import update_trigger_cutoffs

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore


SCHEMA_VERSION = 57


def _upgrade_to_56(db: sqlite3.Connection) -> None:
    db.execute(
        "ALTER TABLE perception_agent_state ADD COLUMN "
        "trigger_cutoff_utc TEXT NOT NULL DEFAULT ''"
    )
    update_trigger_cutoffs(db)


def _upgrade_to_57(db: sqlite3.Connection) -> None:
    db.execute(
        "CREATE INDEX IF NOT EXISTS outputs_pending_device "
        "ON outputs(device_id,seq) WHERE status='pending'"
    )


# Each step upgrades its source version by one, all under the same transaction.
_UPGRADES = {55: _upgrade_to_56, 56: _upgrade_to_57}


class SchemaManager:
    def __init__(self, store: "SQLiteStore") -> None:
        self._store = store

    def initialize(self) -> None:
        db = self._store._connection
        with self._store._transaction():
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version == SCHEMA_VERSION:
                return
            if version in _UPGRADES:
                for source in range(version, SCHEMA_VERSION):
                    _UPGRADES[source](db)
            elif version or db.execute(
                "SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*' LIMIT 1"
            ).fetchone():
                raise EventError(
                    f"Unsupported database version {version}, expected {SCHEMA_VERSION}"
                )
            else:
                self._apply_schema(db, "schema.sql")
            db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

    @staticmethod
    def _apply_schema(db: sqlite3.Connection, filename: str) -> None:
        # executescript would commit the enclosing transaction before executing the DDL.
        schema = files(__package__).joinpath(filename).read_text(encoding="utf-8")
        statement = ""
        for line in schema.splitlines(keepends=True):
            statement += line
            if line.rstrip().endswith(";") and sqlite3.complete_statement(statement):
                db.execute(statement)
                statement = ""
        if statement.strip():
            raise EventError("Incomplete database schema")
