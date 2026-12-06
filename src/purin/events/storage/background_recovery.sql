ALTER TABLE agent_tool_receipts ADD COLUMN first_reader INTEGER REFERENCES agent_runs(id);

CREATE TABLE perception_daily_publications (
    user_id TEXT PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES agent_runs(id),
    document TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS activity_user_seq ON activity_items(user_id,seq);
DROP INDEX IF EXISTS device_observations;
ALTER TABLE activity_items DROP COLUMN after_receipt;
