"""Create the event database in its current format."""

import sqlite3
from importlib.resources import files
from typing import TYPE_CHECKING

from purin.events.core.types import EventError
from purin.events.storage.repositories.perception_agent import update_trigger_cutoffs

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore


SCHEMA_VERSION = 60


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


def _upgrade_to_58(db: sqlite3.Connection) -> None:
    # Rebuild the CHECK-constrained parent together with all referencing tables.
    # Foreign keys stay enabled. Temporary copies have no cascading constraints.
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='support_state'").fetchone():
        return
    tables = (
        "agent_runs",
        "agent_run_messages",
        "agent_tool_receipts",
        "background_action_calls",
        "perception_daily_publications",
        "perception_run_reads",
        "perception_run_triggers",
    )
    definitions = []
    indexes: list[str] = []
    for table in tables:
        sql = db.execute(
            "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?", (table,)
        ).fetchone()[0]
        if table == "agent_runs":
            sql = sql.replace("'perception','memory'", "'perception','memory','support'")
            if "'support'" not in sql:
                raise EventError("Unexpected agent_runs definition")
        definitions.append(sql)
        indexes.extend(
            row[0]
            for row in db.execute(
                "SELECT sql FROM sqlite_schema WHERE "
                "type='index' AND tbl_name=? AND sql IS NOT NULL",
                (table,),
            )
        )
        db.execute(f"CREATE TEMP TABLE old_{table} AS SELECT * FROM {table}")
    for table in reversed(tables):
        db.execute(f"DROP TABLE {table}")
    for table, sql in zip(tables, definitions, strict=True):
        db.execute(sql)
        db.execute(f"INSERT INTO {table} SELECT * FROM temp.old_{table}")
        db.execute(f"DROP TABLE temp.old_{table}")
    for sql in indexes:
        db.execute(sql)
    SchemaManager._apply_schema(db, "support.sql")
    if db.execute("PRAGMA foreign_key_check").fetchone():
        raise EventError("Foreign key violation during support migration")


def _upgrade_to_59(db: sqlite3.Connection) -> None:
    columns = {row[1] for row in db.execute("PRAGMA table_info(support_state)")}
    if "patrol" not in columns:
        db.execute("ALTER TABLE support_state ADD COLUMN patrol TEXT NOT NULL DEFAULT ''")


def _upgrade_to_60(db: sqlite3.Connection) -> None:
    SchemaManager._apply_schema(db, "client_state.sql")


# Each step upgrades its source version by one, all under the same transaction.
_UPGRADES = {
    55: _upgrade_to_56,
    56: _upgrade_to_57,
    57: _upgrade_to_58,
    58: _upgrade_to_59,
    59: _upgrade_to_60,
}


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
                self._apply_schema(db, "support.sql")
                _upgrade_to_60(db)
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
