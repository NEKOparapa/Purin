-- Delivered copies belong to the recipient. Source ids are for user controls only.
CREATE TABLE IF NOT EXISTS user_materials (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL REFERENCES conversations,
    source_focus_id TEXT,
    name TEXT NOT NULL,
    summary TEXT NOT NULL,
    data BLOB NOT NULL,
    digest TEXT NOT NULL,
    created_at REAL NOT NULL,
    expires_at REAL,
    version INTEGER NOT NULL DEFAULT 1,
    read_at REAL,
    archived INTEGER NOT NULL DEFAULT 0,
    blocked INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS user_materials_inbox
    ON user_materials(user_id,conversation_id,created_at DESC,id);

CREATE TABLE IF NOT EXISTS user_followups (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL REFERENCES conversations,
    source_focus_id TEXT,
    title TEXT NOT NULL,
    next_step TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','paused','closed')),
    version INTEGER NOT NULL DEFAULT 1,
    updated_at REAL NOT NULL,
    expires_at REAL,
    blocked INTEGER NOT NULL DEFAULT 0,
    UNIQUE(user_id,conversation_id,source_focus_id)
);
CREATE INDEX IF NOT EXISTS user_followups_inbox
    ON user_followups(user_id,conversation_id,updated_at DESC,id);
