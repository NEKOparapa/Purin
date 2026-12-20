CREATE TABLE support_rules(
 id TEXT PRIMARY KEY, user_id TEXT NOT NULL, focus_id TEXT REFERENCES support_focus,
 revision INTEGER NOT NULL, status TEXT NOT NULL, paused_by TEXT, signal TEXT, fingerprint TEXT NOT NULL,
 next_due REAL, last_hit REAL, cooldown_until REAL, expires REAL NOT NULL, effective_seq INTEGER NOT NULL,
 effective REAL NOT NULL, spec TEXT NOT NULL, room TEXT NOT NULL
);
CREATE INDEX support_rules_due ON support_rules(user_id,status,next_due);
CREATE UNIQUE INDEX support_active_spec ON support_rules(user_id,room,fingerprint)
 WHERE status IN ('active','observing','paused');
CREATE TABLE support_rule_versions(
 user_id TEXT NOT NULL, rule_id TEXT NOT NULL REFERENCES support_rules, revision INTEGER NOT NULL,
 spec TEXT NOT NULL, changed REAL NOT NULL, author TEXT NOT NULL, reason TEXT NOT NULL,
 evidence TEXT NOT NULL, preview TEXT NOT NULL, PRIMARY KEY(rule_id,revision)
);
