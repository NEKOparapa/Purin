CREATE TABLE agent_runs (
    id INTEGER PRIMARY KEY,
    user_id TEXT NOT NULL,
    agent TEXT NOT NULL CHECK(agent IN ('perception','memory')),
    channel TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL DEFAULT 'running'
        CHECK(status IN ('running','completed','failed','cancelled','deferred')),
    error TEXT
);

CREATE INDEX agent_run_history ON agent_runs(user_id,agent,id);

CREATE TABLE agent_run_messages (
    run_id INTEGER NOT NULL REFERENCES agent_runs(id),
    seq INTEGER NOT NULL,
    occurred_at TEXT NOT NULL,
    message TEXT NOT NULL,
    PRIMARY KEY(run_id,seq)
) WITHOUT ROWID;
