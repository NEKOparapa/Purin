ALTER TABLE agent_runs ADD COLUMN batch_key TEXT;
CREATE INDEX agent_run_batch ON agent_runs(user_id,agent,channel,batch_key) WHERE batch_key IS NOT NULL;

CREATE TABLE background_action_calls (
    run_id INTEGER NOT NULL REFERENCES agent_runs(id),
    call_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    occurrence INTEGER NOT NULL,
    resource_id TEXT NOT NULL,
    PRIMARY KEY(run_id,call_id),
    UNIQUE(run_id,fingerprint,occurrence)
) WITHOUT ROWID;

ALTER TABLE record_items ADD COLUMN retry_group TEXT;
CREATE INDEX record_retry_groups ON record_items(user_id,retry_group) WHERE retry_group IS NOT NULL AND status='pending';
ALTER TABLE merged_entries DROP COLUMN tokens;
DROP TABLE IF EXISTS timeline_delivery_heads;
DROP INDEX IF EXISTS profile_busy;
