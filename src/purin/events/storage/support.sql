CREATE TABLE support_state(
 user_id TEXT PRIMARY KEY, cursor_seq INTEGER NOT NULL DEFAULT 0, policy_epoch INTEGER NOT NULL DEFAULT 0,
 config TEXT NOT NULL, coverage REAL NOT NULL, last_review REAL NOT NULL DEFAULT 0,
 last_match REAL, last_run REAL, last_board REAL, board_hash TEXT, last_contact REAL, blocked TEXT, paused INTEGER NOT NULL DEFAULT 0,
 patrol TEXT NOT NULL DEFAULT ''
);
CREATE TABLE support_signals(
 seq INTEGER PRIMARY KEY AUTOINCREMENT, user_id TEXT NOT NULL, room TEXT NOT NULL, signal TEXT NOT NULL,
 source_ref TEXT NOT NULL, occurred REAL NOT NULL, known REAL NOT NULL, valid_until REAL, fields TEXT NOT NULL,
 UNIQUE(user_id,signal,source_ref)
);
CREATE INDEX support_signal_cursor ON support_signals(user_id,seq);
CREATE INDEX support_signal_window ON support_signals(user_id,signal,occurred);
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
