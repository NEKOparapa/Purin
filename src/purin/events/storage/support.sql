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
CREATE TABLE support_focus(
 id TEXT PRIMARY KEY, user_id TEXT NOT NULL, room TEXT NOT NULL, version INTEGER NOT NULL,
 goal TEXT NOT NULL, category TEXT NOT NULL, target TEXT NOT NULL, basis TEXT NOT NULL,
 evidence TEXT NOT NULL, next_step TEXT NOT NULL, stop_when TEXT NOT NULL, status TEXT NOT NULL,
 paused_by TEXT, review_at REAL, expires REAL NOT NULL, updated REAL NOT NULL
);
CREATE INDEX support_focus_due ON support_focus(user_id,status,review_at);
CREATE TABLE support_preferences(
 user_id TEXT NOT NULL, room TEXT NOT NULL, target TEXT NOT NULL, blocked INTEGER NOT NULL DEFAULT 0,
 snooze REAL, windows TEXT, evidence TEXT, PRIMARY KEY(user_id,room,target)
);
CREATE TABLE support_rules(
 id TEXT PRIMARY KEY, user_id TEXT NOT NULL, focus_id TEXT NOT NULL REFERENCES support_focus,
 revision INTEGER NOT NULL, status TEXT NOT NULL, paused_by TEXT, signal TEXT, fingerprint TEXT NOT NULL,
 next_due REAL, last_hit REAL, cooldown_until REAL, expires REAL NOT NULL, effective_seq INTEGER NOT NULL,
 effective REAL NOT NULL, spec TEXT NOT NULL
);
CREATE INDEX support_rules_due ON support_rules(user_id,status,next_due);
CREATE UNIQUE INDEX support_active_spec ON support_rules(user_id,focus_id,fingerprint)
 WHERE status IN ('active','observing','paused');
CREATE TABLE support_rule_versions(
 user_id TEXT NOT NULL, rule_id TEXT NOT NULL REFERENCES support_rules, revision INTEGER NOT NULL,
 spec TEXT NOT NULL, changed REAL NOT NULL, author TEXT NOT NULL, reason TEXT NOT NULL,
 evidence TEXT NOT NULL, preview TEXT NOT NULL, PRIMARY KEY(rule_id,revision)
);
CREATE TABLE support_candidates(
 id TEXT PRIMARY KEY, user_id TEXT NOT NULL, room TEXT NOT NULL, focus_id TEXT NOT NULL, kind TEXT NOT NULL,
 ready REAL NOT NULL, expires REAL NOT NULL, state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
 owner TEXT, run_id INTEGER, reason TEXT NOT NULL
);
CREATE INDEX support_ready ON support_candidates(user_id,state,ready);
CREATE TABLE support_hits(
 user_id TEXT NOT NULL, rule_id TEXT NOT NULL, revision INTEGER NOT NULL, source_key TEXT NOT NULL,
 candidate TEXT, created REAL NOT NULL, expires REAL NOT NULL, outcome TEXT NOT NULL, details TEXT NOT NULL,
 PRIMARY KEY(user_id,rule_id,revision,source_key)
);
CREATE INDEX support_candidate_hits ON support_hits(candidate);
CREATE TABLE support_actions(
 id TEXT PRIMARY KEY, user_id TEXT NOT NULL, room TEXT NOT NULL, focus_id TEXT NOT NULL, batch TEXT NOT NULL,
 kind TEXT NOT NULL, created REAL NOT NULL, summary TEXT NOT NULL
);
CREATE INDEX support_action_history ON support_actions(user_id,created);
CREATE TABLE support_artifacts(
 id TEXT PRIMARY KEY, user_id TEXT NOT NULL, room TEXT NOT NULL, focus_id TEXT NOT NULL, name TEXT NOT NULL,
 content_type TEXT NOT NULL, digest TEXT NOT NULL, data BLOB NOT NULL, expires REAL NOT NULL
);
CREATE TABLE support_handoffs(
 id TEXT PRIMARY KEY, user_id TEXT NOT NULL, room TEXT NOT NULL, focus_id TEXT NOT NULL, parent TEXT,
 epoch INTEGER NOT NULL, envelope TEXT NOT NULL, state TEXT NOT NULL, ready REAL NOT NULL, expires REAL NOT NULL,
 event_id TEXT UNIQUE, job_id TEXT UNIQUE, input_run TEXT, selected_run TEXT, contacted REAL, created REAL NOT NULL
);
CREATE INDEX support_handoff_ready ON support_handoffs(user_id,state,ready);
CREATE INDEX support_handoff_input ON support_handoffs(input_run);
CREATE INDEX support_handoff_selection ON support_handoffs(selected_run);
CREATE TABLE support_handoff_files(
 support_id TEXT NOT NULL REFERENCES support_handoffs, artifact_id TEXT NOT NULL REFERENCES support_artifacts ON DELETE CASCADE,
 PRIMARY KEY(support_id,artifact_id)
);
CREATE TABLE support_feedback(
 seq INTEGER PRIMARY KEY AUTOINCREMENT, user_id TEXT NOT NULL, support_id TEXT NOT NULL REFERENCES support_handoffs,
 source TEXT NOT NULL, ref TEXT NOT NULL, kind TEXT NOT NULL, summary TEXT NOT NULL, follow_up TEXT NOT NULL,
 until_at REAL, occurred REAL NOT NULL, consumed REAL, UNIQUE(support_id,source,ref,kind)
);
CREATE INDEX support_feedback_pending ON support_feedback(user_id,consumed,seq);
CREATE TABLE support_deliveries(
 resource TEXT NOT NULL, support_id TEXT NOT NULL REFERENCES support_handoffs, kind TEXT NOT NULL, device_result TEXT,
 PRIMARY KEY(resource,support_id)
);
CREATE INDEX support_deliveries_by_handoff ON support_deliveries(support_id,kind);
CREATE TABLE support_daily_stats(
 user_id TEXT NOT NULL, day TEXT NOT NULL, rule_id TEXT NOT NULL, revision INTEGER NOT NULL, metric TEXT NOT NULL,
 n INTEGER NOT NULL, PRIMARY KEY(user_id,day,rule_id,revision,metric)
);
CREATE TABLE support_publications(
 user_id TEXT NOT NULL, path TEXT NOT NULL, generation INTEGER NOT NULL, written INTEGER NOT NULL DEFAULT 0,
 hash TEXT, content TEXT, error TEXT, PRIMARY KEY(user_id,path)
);
