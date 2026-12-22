"""Create the event database in its current format."""

import json
import sqlite3
from datetime import datetime
from importlib.resources import files
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from purin.events.core.types import EventError
from purin.events.storage.repositories.perception_agent import update_trigger_cutoffs

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore


SCHEMA_VERSION = 73

# Keep old event subscriptions and count-dependent timers as history only.
TIMER_SQL = (
    "json_extract(spec,'$.on.kind') IN ('at','daily') AND NOT EXISTS "
    "(SELECT 1 FROM json_each(spec,'$.guards') g "
    "WHERE json_extract(g.value,'$.kind') != 'local_window')"
)


def _upgrade_to_56(db: sqlite3.Connection) -> None:
    db.execute(
        "ALTER TABLE perception_agent_state ADD COLUMN trigger_cutoff_utc TEXT NOT NULL DEFAULT ''"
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
    SchemaManager._apply_schema(db, "legacy_support.sql")
    if db.execute("PRAGMA foreign_key_check").fetchone():
        raise EventError("Foreign key violation during support migration")


def _upgrade_to_59(db: sqlite3.Connection) -> None:
    columns = {row[1] for row in db.execute("PRAGMA table_info(support_state)")}
    if "patrol" not in columns:
        db.execute("ALTER TABLE support_state ADD COLUMN patrol TEXT NOT NULL DEFAULT ''")


def _upgrade_to_60(db: sqlite3.Connection) -> None:
    SchemaManager._apply_schema(db, "client_state.sql")


def _upgrade_to_61(db: sqlite3.Connection) -> None:
    SchemaManager._apply_schema(db, "legacy_for_you.sql")
    if not db.execute("PRAGMA table_info(support_focus)").fetchone():
        db.execute("DROP TABLE support_material_state")
        return
    # Only committed, previously visible deliveries have user-facing content.
    # Internal focus goals and next steps have no public equivalent to migrate.
    db.execute("""
        INSERT INTO user_materials(
            id,user_id,conversation_id,source_focus_id,name,summary,data,digest,
            created_at,expires_at,read_at,archived
        )
        SELECT a.id,a.user_id,a.room,a.focus_id,a.name,h.summary,a.data,a.digest,
               h.created,min(a.expires,f.expires),m.read_at,coalesce(m.archived,0)
        FROM support_artifacts a
        JOIN conversations c ON c.conversation_id=a.room AND c.user_id=a.user_id
        JOIN support_actions h ON h.id=a.id AND h.kind='prepare' AND h.user_id=a.user_id
            AND h.room=a.room AND h.focus_id=a.focus_id
        JOIN support_focus f ON f.id=a.focus_id AND f.user_id=a.user_id AND f.room=a.room
        LEFT JOIN support_material_state m ON m.artifact_id=a.id
        WHERE f.status IN ('active','paused') AND NOT EXISTS (
            SELECT 1 FROM support_preferences p WHERE p.user_id=f.user_id AND p.room=f.room
            AND p.blocked=1 AND p.target IN (f.id,'category:'||f.category,'target:'||f.target)
        )
    """)
    db.execute("DROP TABLE support_material_state")


def _upgrade_to_62(db: sqlite3.Connection) -> None:
    # Earlier versions create the current inbox directly during the v61 step.
    if any(row[1] == "version" for row in db.execute("PRAGMA table_info(user_materials)")):
        return
    for table in ("user_materials", "user_followups"):
        db.execute(f"DROP INDEX {table}_inbox")
        db.execute(f"ALTER TABLE {table} RENAME TO old_{table}")
    SchemaManager._apply_schema(db, "legacy_for_you.sql")
    db.execute("""
        INSERT INTO user_materials(
            id,user_id,conversation_id,source_focus_id,name,summary,data,digest,
            created_at,expires_at,read_at,archived,blocked
        ) SELECT * FROM old_user_materials
    """)
    db.execute("INSERT INTO user_followups SELECT * FROM old_user_followups")
    db.execute("DROP TABLE old_user_materials")
    db.execute("DROP TABLE old_user_followups")


def _upgrade_to_63(db: sqlite3.Connection) -> None:
    """Scope timers by conversation. Only existing timers retain a task association."""
    columns = {row[1] for row in db.execute("PRAGMA table_info(support_rules)")}
    if "room" in columns:
        return
    if columns:
        db.execute("DROP INDEX support_rules_due")
        db.execute("DROP INDEX support_active_spec")
        db.execute("ALTER TABLE support_rule_versions RENAME TO old_rule_versions")
        db.execute("ALTER TABLE support_rules RENAME TO old_rules")
    SchemaManager._apply_schema(db, "legacy_support_timers.sql")
    if columns:
        db.execute(
            "INSERT INTO support_rules SELECT t.*, "
            "(SELECT room FROM support_focus WHERE id=t.focus_id AND user_id=t.user_id) "
            "FROM old_rules t"
        )
        db.execute("INSERT INTO support_rule_versions SELECT * FROM old_rule_versions")
        db.execute("DROP TABLE old_rule_versions")
        db.execute("DROP TABLE old_rules")


def _upgrade_to_64(db: sqlite3.Connection) -> None:
    # Existing deliveries are actual alert targets. Other devices may later record
    # a read or an action without becoming recipients of the original alert.
    columns = {row[1] for row in db.execute("PRAGMA table_info(notification_deliveries)")}
    if "is_target" not in columns:
        db.execute(
            "ALTER TABLE notification_deliveries ADD COLUMN is_target INTEGER NOT NULL "
            "DEFAULT 1 CHECK(is_target IN (0,1))"
        )
    db.execute(
        "CREATE INDEX IF NOT EXISTS notification_confirmations "
        "ON notification_actions(notification_seq) WHERE action='confirm'"
    )
    db.execute(
        "CREATE INDEX IF NOT EXISTS notification_chat "
        "ON user_notifications(user_id,conversation_id,seq)"
    )


def _upgrade_to_65(db: sqlite3.Connection) -> None:
    """Detach messages, timers and delivered copies from the retired task registry."""
    from purin.events.core.support import Rule, fingerprint

    def has_column(table: str, name: str) -> bool:
        return any(row[1] == name for row in db.execute(f"PRAGMA table_info({table})"))

    # Some upgrade paths already have the new inbox. Rebuild to remove the
    # composite UNIQUE constraint while keeping ids, versions and read states.
    for table in ("user_materials", "user_followups"):
        if has_column(table, "source_focus_id"):
            db.execute(f"DROP INDEX {table}_inbox")
            db.execute(f"ALTER TABLE {table} RENAME TO old_{table}")
            SchemaManager._apply_schema(db, "for_you.sql")
            fields = ",".join(row[1] for row in db.execute(f"PRAGMA table_info({table})"))
            db.execute(f"INSERT INTO {table} SELECT {fields} FROM old_{table}")
            db.execute(f"DROP TABLE old_{table}")

    if not has_column("support_focus", "id"):
        return
    # Never reactivate withdrawn or restricted work when dropping the old links.
    restricted = """
        SELECT f.id FROM support_focus f
        WHERE f.status!='active' OR f.expires<=CAST(strftime('%s','now') AS INTEGER) OR EXISTS (
            SELECT 1 FROM support_preferences p WHERE p.user_id=f.user_id AND p.room=f.room
              AND p.target IN (f.id,'category:'||f.category,'target:'||f.target)
              AND (p.blocked=1 OR p.snooze>CAST(strftime('%s','now') AS INTEGER)
                   OR p.windows IS NOT NULL))
    """
    db.execute(
        "UPDATE support_candidates SET state='cancelled' WHERE state IN ('pending','running') "
        f"AND (kind='review' OR focus_id IN ({restricted}))"
    )
    db.execute(
        "UPDATE support_handoffs SET state='cancelled' WHERE state IN "
        f"('pending','queued','admitted','selected') AND focus_id IN ({restricted})"
    )
    db.execute(
        "UPDATE dispatch_jobs SET status='expired' WHERE status='queued' AND job_id IN "
        "(SELECT job_id FROM support_handoffs WHERE state='cancelled')"
    )
    db.execute(
        "UPDATE support_rules SET status='retired',next_due=NULL WHERE status IN "
        f"('active','paused','observing') AND focus_id IN ({restricted})"
    )
    db.execute(
        "UPDATE support_handoffs SET envelope=json_remove(envelope,"
        "'$.payload.focus_id','$.payload.task_id')"
    )
    for table in ("support_rules", "support_rule_versions"):
        db.execute(f"UPDATE {table} SET spec=json_remove(spec,'$.focus_id')")
    # Equivalent rules may have previously been distinguished by task ID.
    for rid, text in db.execute(
        f"SELECT id,spec FROM support_rules WHERE {TIMER_SQL} "
        "ORDER BY status='active' DESC,effective DESC,id"
    ).fetchall():
        digest = fingerprint(Rule.model_validate_json(text))
        try:
            db.execute("UPDATE support_rules SET fingerprint=? WHERE id=?", (digest, rid))
        except sqlite3.IntegrityError:
            db.execute(
                "UPDATE support_rules SET status='retired',next_due=NULL,fingerprint=? WHERE id=?",
                (digest, rid),
            )
    for table in ("rules", "candidates", "actions", "artifacts", "handoffs"):
        db.execute(f"ALTER TABLE support_{table} DROP COLUMN focus_id")
    db.execute("ALTER TABLE support_handoffs DROP COLUMN parent")
    db.execute("DROP TABLE support_preferences")
    db.execute("DROP TABLE support_focus")
    if db.execute("PRAGMA foreign_key_check").fetchone():
        raise EventError("Foreign key violation during support upgrade")


def _upgrade_to_66(db: sqlite3.Connection, now: "datetime", zone: "ZoneInfo") -> None:
    """Fold calendar work and support timers into one due index and one dispatcher."""
    from hashlib import sha256

    from purin.events.core.schedule import next_slot
    from purin.events.core.support import Daily, Rule
    from purin.events.storage.repositories.support import instant
    from purin.events.storage.schedules import stamp

    columns = {row[1] for row in db.execute("PRAGMA table_info(schedules)")}
    if "recipient" not in columns:
        for definition in (
            "created_by TEXT NOT NULL DEFAULT 'main'",
            "recipient TEXT DEFAULT 'main'",
            "daily_time TEXT",
            "weekdays TEXT",
            "until_at TEXT",
            "revision INTEGER NOT NULL DEFAULT 1",
            "paused_by TEXT",
            "last_result TEXT",
            "legacy TEXT",
        ):
            db.execute(f"ALTER TABLE schedules ADD COLUMN {definition}")
        db.execute("UPDATE schedules SET recipient=NULL WHERE action='notify_device'")
        db.execute("DROP INDEX IF EXISTS schedules_due")
        db.execute(
            "CREATE INDEX schedules_due ON schedules(trigger_at,id) "
            "WHERE triggered_at IS NULL AND paused_by IS NULL"
        )
    if db.execute("PRAGMA table_info(support_hits)").fetchone():
        db.execute("ALTER TABLE support_hits RENAME TO schedule_runs")
        db.execute("ALTER TABLE schedule_runs RENAME COLUMN rule_id TO schedule_id")
    db.execute(
        "CREATE INDEX IF NOT EXISTS schedule_runs_time ON schedule_runs(schedule_id,created)"
    )
    if not db.execute("PRAGMA table_info(support_rules)").fetchone():
        return
    for row in db.execute("SELECT * FROM support_rules").fetchall():
        # Only scoped time rules may run. Obsolete event conditions stay inert.
        if not db.execute(
            "SELECT 1 FROM conversations WHERE user_id=? AND conversation_id=?",
            (row["user_id"], row["room"]),
        ).fetchone():
            continue
        sid = "sch_" + sha256(row["id"].encode()).hexdigest()[:32]
        raw = json.loads(row["spec"])
        eligible = db.execute(
            f"SELECT 1 FROM support_rules WHERE id=? AND {TIMER_SQL}", (row["id"],)
        ).fetchone()
        daily = days = paused = None
        status = row["status"]
        due = instant(row["next_due"] or row["last_hit"] or row["effective"])
        if eligible:
            spec = Rule.model_validate_json(row["spec"])
            if isinstance(spec.on, Daily):
                daily = spec.on.local_time
                days = json.dumps(sorted(spec.on.weekdays))
                if status == "paused" or (status == "active" and not row["next_due"]):
                    due = next_slot(daily, spec.on.weekdays, now, zone)
            else:
                due = spec.on.at
        if not eligible or status not in ("active", "paused"):
            status = status if status in ("expired", "spent") else "retired"
        elif row["expires"] <= now.timestamp() or due.timestamp() >= row["expires"]:
            status = "expired"
        elif status == "paused":
            paused = row["paused_by"] or "user"
        ended = status not in ("active", "paused")
        created_by_main = row["id"].startswith("rule_sup_")
        archive = {
            "original": dict(row),
            "versions": [
                dict(v)
                for v in db.execute(
                    "SELECT * FROM support_rule_versions WHERE rule_id=?", (row["id"],)
                )
            ],
        }
        db.execute(
            "INSERT INTO schedules(id,user_id,conversation_id,title,content,action,trigger_at,"
            "triggered_at,created_by,recipient,daily_time,weekdays,until_at,revision,paused_by,"
            "last_result,legacy) "
            "VALUES(?,?,?,?,'','notify_agent',?,?,?,?,?,?,?,?,?,?,?)",
            (
                sid,
                row["user_id"],
                row["room"],
                str(raw.get("question") or "历史复查")[:256],
                stamp(due),
                stamp(instant(row["last_hit"] or row["effective"])) if ended else None,
                "main" if created_by_main else "support",
                "support",
                daily,
                days,
                stamp(instant(row["expires"])),
                row["revision"],
                paused,
                status if ended else None,
                json.dumps(archive, ensure_ascii=False),
            ),
        )
        db.execute("UPDATE schedule_runs SET schedule_id=? WHERE schedule_id=?", (sid, row["id"]))
    db.execute("DROP TABLE support_rule_versions")
    db.execute("DROP TABLE support_rules")
    db.execute("UPDATE support_candidates SET kind='schedule' WHERE kind='rule'")
    if db.execute("PRAGMA foreign_key_check").fetchone():
        raise EventError("Foreign key violation during calendar upgrade")


def _upgrade_to_67(db: sqlite3.Connection) -> None:
    """Retire immediate messages without replaying pending work or discarding audit history."""
    db.execute(
        "UPDATE support_candidates SET state='cancelled' WHERE kind IN ('capture','feedback') "
        "AND state IN ('pending','running')"
    )
    # Removing the last policy field must not invalidate calendar work.
    db.execute(
        "UPDATE support_state SET config=json_remove(config,'$[4]') "
        "WHERE json_valid(config) AND json_array_length(config)=5"
    )
    if db.execute("PRAGMA table_info(support_handoffs)").fetchone():
        db.execute(
            "UPDATE dispatch_jobs SET status='expired' WHERE status IN ('queued','running') "
            "AND job_id IN (SELECT job_id FROM support_handoffs)"
        )
        db.execute(
            "UPDATE support_handoffs SET state='cancelled' "
            "WHERE state IN ('pending','queued','admitted','selected')"
        )
        db.execute(
            "UPDATE outputs SET status='cancelled' WHERE status='pending' AND output_id IN "
            "(SELECT resource FROM support_deliveries WHERE kind='output')"
        )
        for table in (
            "handoffs",
            "handoff_files",
            "feedback",
            "deliveries",
            "actions",
            "artifacts",
        ):
            db.execute(f"ALTER TABLE support_{table} RENAME TO legacy_support_{table}")
    if any(c[1] == "origin_support_id" for c in db.execute("PRAGMA table_info(schedules)")):
        db.execute("ALTER TABLE schedules DROP COLUMN origin_support_id")


def _upgrade_to_69(db: sqlite3.Connection) -> None:
    """Retain the question records, but only messages belong in the dialogue index."""
    db.execute("ALTER TABLE dialogue_entries RENAME TO previous_dialogue")
    db.execute(
        "CREATE TABLE dialogue_entries (seq INTEGER PRIMARY KEY, user_id TEXT NOT NULL,"
        "conversation_id TEXT NOT NULL,"
        "event_id TEXT UNIQUE REFERENCES conversation_events(event_id),"
        "output_id TEXT UNIQUE REFERENCES outputs(output_id), completed_at TEXT,"
        "CHECK((event_id IS NULL) != (output_id IS NULL)))"
    )
    db.execute(
        "INSERT INTO dialogue_entries "
        "SELECT seq,user_id,conversation_id,event_id,output_id,completed_at "
        "FROM previous_dialogue WHERE question_id IS NULL"
    )
    db.execute("DROP TABLE previous_dialogue")
    db.execute("CREATE INDEX dialogue_order ON dialogue_entries(user_id,conversation_id,seq)")
    db.execute(
        "CREATE INDEX profile_input_order ON dialogue_entries(user_id,seq) "
        "WHERE event_id IS NOT NULL"
    )


def _upgrade_to_71(db: sqlite3.Connection) -> None:
    """Replace activity-driven wakes while retaining runs, schedules and pending receipts."""
    from purin.events.storage.codec import encode_json

    db.execute(
        "UPDATE support_candidates SET state='cancelled',owner=NULL "
        "WHERE kind='discovery' AND state IN ('pending','running')"
    )
    db.execute("DROP TABLE IF EXISTS support_signals")
    db.execute("ALTER TABLE support_state RENAME TO prior_support_state")
    SchemaManager._apply_schema(db, "support_state.sql")
    db.execute(
        "INSERT INTO support_state(user_id,policy_epoch,config,last_match,last_run,blocked,paused) "
        "SELECT user_id,policy_epoch,config,last_match,last_run,blocked,paused "
        "FROM prior_support_state"
    )
    # Preserve the permission snapshot so the first startup does not cancel unrelated work.
    rows = db.execute("SELECT user_id,config FROM prior_support_state WHERE json_valid(config)")
    for user, config in rows:
        saved = json.loads(config)
        if not isinstance(saved, list) or len(saved) != 4 or not isinstance(saved[2], list):
            continue
        mode, zone, sources, web = saved
        policy = [mode, zone, "desktop.window_span" in sources, "mobile.location" in sources, web]
        db.execute("UPDATE support_state SET config=? WHERE user_id=?", (encode_json(policy), user))
    db.execute("DROP TABLE prior_support_state")


# Each step upgrades its source version by one, all under the same transaction.
_UPGRADES = {
    55: _upgrade_to_56,
    56: _upgrade_to_57,
    57: _upgrade_to_58,
    58: _upgrade_to_59,
    59: _upgrade_to_60,
    60: _upgrade_to_61,
    61: _upgrade_to_62,
    62: _upgrade_to_63,
    63: _upgrade_to_64,
    64: _upgrade_to_65,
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
            if version in _UPGRADES or 65 <= version < SCHEMA_VERSION:
                for source in range(version, 65):
                    _UPGRADES[source](db)
            elif (
                version
                or db.execute(
                    "SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*' LIMIT 1"
                ).fetchone()
            ):
                raise EventError(
                    f"Unsupported database version {version}, expected {SCHEMA_VERSION}"
                )
            else:
                self._apply_schema(db, "schema.sql")
                self._apply_schema(db, "support_state.sql")
                self._apply_schema(db, "support.sql")
                self._apply_schema(db, "for_you.sql")
                _upgrade_to_60(db)
                db.execute("DROP TABLE support_material_state")
                _upgrade_to_64(db)
            if version < 66:
                _upgrade_to_66(db, self._store.now_utc(), ZoneInfo(self._store.timezone))
            if 0 < version < 67:
                _upgrade_to_67(db)
            if version == 68:
                _upgrade_to_69(db)
            if 0 < version < 71:
                _upgrade_to_71(db)
            if version < 72:
                self._apply_schema(db, "material_annotations.sql")
            self._apply_schema(db, "material_files.sql")
            if version and not any(
                row[1] == "summaries" for row in db.execute("PRAGMA table_info(session_history)")
            ):
                db.execute(
                    "ALTER TABLE session_history ADD COLUMN summaries TEXT NOT NULL DEFAULT '[]'"
                )
            db.execute(
                "DELETE FROM user_materials WHERE expires_at<=?",
                (self._store.now_utc().timestamp(),),
            )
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
