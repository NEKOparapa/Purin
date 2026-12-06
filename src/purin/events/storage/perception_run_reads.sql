CREATE TABLE perception_run_reads (
    run_id INTEGER NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    activity_seq INTEGER NOT NULL REFERENCES activity_items(seq),
    via TEXT NOT NULL CHECK(via IN ('batch','tool')),
    text TEXT NOT NULL,
    position INTEGER NOT NULL,
    PRIMARY KEY(run_id,activity_seq,via)
) WITHOUT ROWID;

CREATE INDEX perception_run_timeline ON agent_runs(
    user_id, (unixepoch(substr(started_at,1,19))*1000000 + CAST(substr(started_at,21,6) AS INTEGER)), id
) WHERE agent='perception';

CREATE INDEX canonical_activity_versions ON activity_items(user_id,activity_key,seq)
WHERE canonical_change;
