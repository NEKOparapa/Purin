CREATE TABLE agent_tool_receipts (
    id INTEGER PRIMARY KEY,
    origin_run_id INTEGER NOT NULL REFERENCES agent_runs(id),
    delivered_to INTEGER REFERENCES agent_runs(id),
    content TEXT NOT NULL
);

CREATE INDEX agent_tool_receipts_pending ON agent_tool_receipts(origin_run_id,id)
WHERE delivered_to IS NULL;

ALTER TABLE scheduled_notifications ADD COLUMN tool_run_id TEXT;
ALTER TABLE scheduled_notifications ADD COLUMN tool_call_id TEXT;
