CREATE TABLE IF NOT EXISTS support_material_state (
    artifact_id TEXT PRIMARY KEY REFERENCES support_artifacts ON DELETE CASCADE,
    read_at REAL NOT NULL,
    archived INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS notification_actions (
    device_id TEXT NOT NULL,
    notification_seq INTEGER NOT NULL,
    action TEXT NOT NULL CHECK(action IN ('confirm','snooze10','snooze30')),
    schedule_id TEXT REFERENCES schedules ON DELETE CASCADE,
    PRIMARY KEY(device_id,notification_seq),
    FOREIGN KEY(device_id,notification_seq)
        REFERENCES notification_deliveries(device_id,notification_seq) ON DELETE CASCADE
);
