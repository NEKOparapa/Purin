CREATE TABLE activity_projections (
    activity_seq INTEGER PRIMARY KEY REFERENCES activity_items(seq),
    is_slice INTEGER NOT NULL,
    dwell_threshold INTEGER DEFAULT 3,
    deduct_short INTEGER NOT NULL DEFAULT 0,
    perception_tokens INTEGER,
    perception_line TEXT
);
