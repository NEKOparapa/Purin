CREATE TABLE support_state(
 user_id TEXT PRIMARY KEY, policy_epoch INTEGER NOT NULL DEFAULT 0, config TEXT NOT NULL,
 wake_times TEXT NOT NULL DEFAULT '', next_wake REAL, last_match REAL, last_run REAL,
 blocked TEXT, paused INTEGER NOT NULL DEFAULT 0
);
