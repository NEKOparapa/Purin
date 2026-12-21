CREATE TABLE support_candidates(
 id TEXT PRIMARY KEY, user_id TEXT NOT NULL, room TEXT NOT NULL, kind TEXT NOT NULL,
 ready REAL NOT NULL, expires REAL NOT NULL, state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
 owner TEXT, run_id INTEGER, reason TEXT NOT NULL
);
CREATE INDEX support_ready ON support_candidates(user_id,state,ready);
CREATE TABLE schedule_runs(
 user_id TEXT NOT NULL, schedule_id TEXT NOT NULL, revision INTEGER NOT NULL, source_key TEXT NOT NULL,
 candidate TEXT, created REAL NOT NULL, expires REAL NOT NULL, outcome TEXT NOT NULL, details TEXT NOT NULL,
 PRIMARY KEY(user_id,schedule_id,revision,source_key)
);
CREATE INDEX schedule_candidate ON schedule_runs(candidate);
CREATE TABLE support_daily_stats(
 user_id TEXT NOT NULL, day TEXT NOT NULL, rule_id TEXT NOT NULL, revision INTEGER NOT NULL, metric TEXT NOT NULL,
 n INTEGER NOT NULL, PRIMARY KEY(user_id,day,rule_id,revision,metric)
);
CREATE TABLE support_publications(
 user_id TEXT NOT NULL, path TEXT NOT NULL, generation INTEGER NOT NULL, written INTEGER NOT NULL DEFAULT 0,
 hash TEXT, content TEXT, error TEXT, PRIMARY KEY(user_id,path)
);
