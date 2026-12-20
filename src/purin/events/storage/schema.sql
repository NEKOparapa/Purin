CREATE TABLE activity_deliveries (
    conversation_id TEXT NOT NULL REFERENCES conversations(conversation_id),
    activity_seq INTEGER NOT NULL REFERENCES activity_items(seq),
    activity_key TEXT NOT NULL,
    applied INTEGER NOT NULL DEFAULT 0,
    input_run_id TEXT REFERENCES dispatch_jobs(job_id),
    input_index INTEGER CHECK(input_index>=0),
    PRIMARY KEY(conversation_id,activity_seq)
);

CREATE INDEX activity_baseline ON activity_deliveries(conversation_id,activity_key,activity_seq);

CREATE INDEX activity_input_slot ON activity_deliveries(input_run_id,input_index);

CREATE INDEX activity_pending ON activity_deliveries(conversation_id,activity_seq) WHERE applied=0;

CREATE TABLE activity_heads (
    user_id TEXT NOT NULL,
    activity_key TEXT NOT NULL,
    source_seq INTEGER,
    occurred_at REAL NOT NULL,
    content TEXT NOT NULL,
    PRIMARY KEY(user_id,activity_key)
);

CREATE TABLE activity_items (
    seq INTEGER PRIMARY KEY,
    activity_id TEXT UNIQUE NOT NULL,
    user_id TEXT NOT NULL,
    activity_key TEXT NOT NULL,
    occurred_at REAL NOT NULL,
    content TEXT NOT NULL,
    data TEXT NOT NULL,
    canonical_change INTEGER NOT NULL
);

CREATE INDEX activity_timeline ON activity_items(user_id,occurred_at,seq);

CREATE INDEX activity_user_seq ON activity_items(user_id,seq);

CREATE INDEX canonical_activity_versions ON activity_items(user_id,activity_key,seq)
    WHERE canonical_change;

CREATE TABLE activity_projections (
    activity_seq INTEGER PRIMARY KEY REFERENCES activity_items(seq),
    dwell_threshold INTEGER DEFAULT 3,
    deduct_short INTEGER NOT NULL DEFAULT 0,
    perception_tokens INTEGER,
    perception_line TEXT,
    raw_points INTEGER NOT NULL DEFAULT 0,
    is_urgent INTEGER NOT NULL DEFAULT 0,
    credited_points INTEGER,
    applied_batch_cap INTEGER
);

CREATE TABLE agent_runs (
    id INTEGER PRIMARY KEY,
    user_id TEXT NOT NULL,
    agent TEXT NOT NULL CHECK(agent IN ('perception','memory','support')),
    channel TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL DEFAULT 'running'
        CHECK(status IN ('running','completed','failed','cancelled','deferred')),
    error TEXT,
    batch_key TEXT
);

CREATE INDEX agent_run_history ON agent_runs(user_id,agent,id);

CREATE INDEX agent_run_batch ON agent_runs(user_id,agent,channel,batch_key)
    WHERE batch_key IS NOT NULL;

CREATE INDEX perception_run_timeline ON agent_runs(
    user_id, CAST(ROUND((julianday(started_at)-2440587.5)*86400000) AS INTEGER), id
) WHERE agent='perception';

CREATE TABLE agent_run_messages (
    run_id INTEGER NOT NULL REFERENCES agent_runs(id),
    seq INTEGER NOT NULL,
    occurred_at TEXT NOT NULL,
    message TEXT NOT NULL,
    PRIMARY KEY(run_id,seq)
) WITHOUT ROWID;

CREATE TABLE agent_tool_receipts (
    id INTEGER PRIMARY KEY,
    origin_run_id INTEGER NOT NULL REFERENCES agent_runs(id),
    delivered_to INTEGER REFERENCES agent_runs(id),
    content TEXT NOT NULL,
    first_reader INTEGER REFERENCES agent_runs(id)
);

CREATE INDEX agent_tool_receipts_pending ON agent_tool_receipts(origin_run_id,id)
    WHERE delivered_to IS NULL;

CREATE TABLE background_action_calls (
    run_id INTEGER NOT NULL REFERENCES agent_runs(id),
    call_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    occurrence INTEGER NOT NULL,
    resource_id TEXT NOT NULL,
    PRIMARY KEY(run_id,call_id),
    UNIQUE(run_id,fingerprint,occurrence)
) WITHOUT ROWID;

CREATE TABLE chat_documents (
    user_id TEXT,
    conversation_id TEXT,
    id TEXT,
    raw BLOB,
    markdown TEXT,
    owner TEXT,
    expires REAL,
    PRIMARY KEY(user_id,conversation_id,id)
);

CREATE TABLE chat_images (
    id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL REFERENCES conversation_events(event_id) ON DELETE CASCADE,
    data BLOB NOT NULL
);

CREATE TABLE client_devices (
    device_id TEXT PRIMARY KEY REFERENCES devices,
    installation TEXT,
    name TEXT,
    platform TEXT
);

CREATE TABLE connector_credentials (
    user_id TEXT NOT NULL,
    connector_id TEXT NOT NULL,
    connection_id TEXT NOT NULL DEFAULT 'default',
    label TEXT NOT NULL DEFAULT '默认账号',
    values_json TEXT NOT NULL,
    verified INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY(user_id, connector_id, connection_id),
    FOREIGN KEY(user_id, connector_id) REFERENCES connectors(user_id, id) ON DELETE CASCADE
);

CREATE TABLE connectors (
    user_id TEXT NOT NULL,
    id TEXT NOT NULL,
    name TEXT NOT NULL,
    tool_type TEXT NOT NULL CHECK(tool_type IN ('mcp','device','cli')),
    endpoint TEXT,
    source_kind TEXT,
    source_found_at TEXT,
    source_publisher TEXT,
    header_names TEXT NOT NULL DEFAULT '[]',
    credential_label TEXT,
    credential_query_param TEXT,
    auth_mode TEXT NOT NULL DEFAULT 'none' CHECK(auth_mode IN ('none','credential','oauth','device')),
    scopes TEXT NOT NULL DEFAULT '[]',
    grants TEXT NOT NULL DEFAULT '{}',
    device_id TEXT,
    config_json TEXT NOT NULL DEFAULT '{}',
    verified INTEGER NOT NULL DEFAULT 0,
    enabled INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY(user_id, id)
);

CREATE TABLE conversation_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT UNIQUE NOT NULL REFERENCES receipts(event_id),
    user_id TEXT NOT NULL,
    conversation_id TEXT,
    data TEXT NOT NULL
);

CREATE INDEX conversation_events_scope ON conversation_events(user_id,conversation_id,seq);

CREATE INDEX conversation_history_time ON conversation_events(user_id,conversation_id,CAST(ROUND((julianday(json_extract(data,'$.occurred_at'))-2440587.5)*86400000) AS INTEGER),seq);

CREATE TABLE conversations (
    conversation_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL
);

CREATE TABLE desktop_frame_uploads (
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    producer_event_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    PRIMARY KEY(device_id,producer_event_id)
);

CREATE TABLE desktop_vision_queue (
    event_id TEXT NOT NULL REFERENCES perception_events(event_id),
    frame_index INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    retry_at REAL NOT NULL DEFAULT 0,
    PRIMARY KEY(event_id,frame_index)
);

CREATE INDEX desktop_vision_due ON desktop_vision_queue(retry_at);

CREATE TABLE device_connectors (
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    id TEXT NOT NULL,
    name TEXT NOT NULL,
    config_json TEXT NOT NULL,
    enabled INTEGER NOT NULL,
    verified INTEGER NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY(user_id, device_id, id),
    FOREIGN KEY(user_id, id) REFERENCES connectors(user_id, id) ON DELETE CASCADE
);

CREATE TABLE devices (
    device_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    data TEXT NOT NULL
);

CREATE TABLE dialogue_entries (
    seq INTEGER PRIMARY KEY,
    user_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    event_id TEXT UNIQUE REFERENCES conversation_events(event_id),
    output_id TEXT UNIQUE REFERENCES outputs(output_id),
    completed_at TEXT,
    CHECK((event_id IS NULL) != (output_id IS NULL))
);

CREATE INDEX dialogue_order ON dialogue_entries(user_id,conversation_id,seq);

CREATE INDEX profile_input_order ON dialogue_entries(user_id,seq) WHERE event_id IS NOT NULL;

CREATE TABLE dispatch_jobs (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT UNIQUE NOT NULL,
    event_id TEXT UNIQUE NOT NULL REFERENCES receipts(event_id),
    user_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    layer TEXT NOT NULL,
    status TEXT NOT NULL,
    priority INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    messages TEXT NOT NULL DEFAULT '[]',
    run_id TEXT REFERENCES dispatch_jobs(job_id),
    input_run_id TEXT REFERENCES dispatch_jobs(job_id),
    input_index INTEGER CHECK(input_index >= 0),
    wake_policy TEXT NOT NULL DEFAULT 'checkpoint',
    coalesce_key TEXT,
    expires_at REAL,
    superseded_by TEXT REFERENCES dispatch_jobs(job_id),
    UNIQUE(input_run_id,input_index)
);

CREATE INDEX dispatch_ready ON dispatch_jobs(status,conversation_id,priority,seq);

CREATE INDEX dispatch_coalesce ON dispatch_jobs(conversation_id,coalesce_key)
    WHERE status='queued' AND input_run_id IS NULL AND coalesce_key IS NOT NULL;

CREATE INDEX dispatch_run ON dispatch_jobs(run_id,seq);

CREATE TABLE holiday_cn_years (
    year INTEGER PRIMARY KEY,
    checked_at REAL NOT NULL,
    document BLOB NOT NULL
);

CREATE TABLE http_device_credentials (
    device_id TEXT PRIMARY KEY REFERENCES devices,
    binding TEXT NOT NULL,
    digest BLOB
);

CREATE TABLE memory_diary_finalizations (
    user_id TEXT NOT NULL,
    batch_key TEXT NOT NULL,
    manifest TEXT NOT NULL,
    PRIMARY KEY(user_id,batch_key)
) WITHOUT ROWID;

CREATE TABLE memory_schedules (
    user_id TEXT PRIMARY KEY,
    interval_days INTEGER NOT NULL,
    local_time TEXT NOT NULL,
    next_date TEXT NOT NULL,
    timezone TEXT
);

CREATE TABLE mobile_location_queue (
    seq INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE REFERENCES perception_events(event_id) ON DELETE CASCADE,
    project INTEGER NOT NULL
);

CREATE TABLE notification_deliveries (
    device_id TEXT NOT NULL REFERENCES devices,
    notification_seq INTEGER NOT NULL REFERENCES user_notifications,
    received_at TEXT,
    read_at TEXT,
    PRIMARY KEY(device_id,notification_seq)
);

CREATE INDEX notification_pending ON notification_deliveries(device_id,notification_seq) WHERE received_at IS NULL;

CREATE INDEX notification_target_devices ON notification_deliveries(notification_seq,device_id);

CREATE TABLE notification_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT UNIQUE NOT NULL REFERENCES receipts(event_id),
    user_id TEXT NOT NULL,
    conversation_id TEXT,
    data TEXT NOT NULL
);

CREATE INDEX notification_events_scope ON notification_events(user_id,conversation_id,seq);

CREATE INDEX notification_history_time ON notification_events(user_id,conversation_id,CAST(ROUND((julianday(json_extract(data,'$.occurred_at'))-2440587.5)*86400000) AS INTEGER),seq);

CREATE TABLE notification_files (
    seq INTEGER PRIMARY KEY,
    id TEXT UNIQUE NOT NULL,
    notification_seq INTEGER REFERENCES user_notifications NOT NULL,
    name TEXT NOT NULL,
    content_type TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    data BLOB NOT NULL
);

CREATE INDEX notification_files_parent ON notification_files(notification_seq);

CREATE TABLE "outputs" (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    output_id TEXT UNIQUE NOT NULL,
    event_id TEXT NOT NULL REFERENCES receipts(event_id),
    job_id TEXT NOT NULL REFERENCES dispatch_jobs(job_id),
    user_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    device_id TEXT,
    layer TEXT NOT NULL,
    text TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    error TEXT,
    is_final INTEGER NOT NULL DEFAULT 1 CHECK(is_final IN (0,1))
);

CREATE UNIQUE INDEX final_output_job ON outputs(job_id) WHERE is_final=1;

CREATE INDEX history_output_event ON outputs(event_id);

CREATE INDEX outputs_job ON outputs(job_id);

CREATE INDEX outputs_pending_device ON outputs(device_id,seq) WHERE status='pending';

CREATE TABLE perception_agent_state (
    user_id TEXT PRIMARY KEY,
    trigger_cutoff_utc TEXT NOT NULL DEFAULT '',
    bucket_start_seq INTEGER NOT NULL DEFAULT 0 CHECK(bucket_start_seq >= 0),
    active_threshold INTEGER CHECK(active_threshold > 0),
    processed_seq INTEGER NOT NULL DEFAULT 0 CHECK(processed_seq >= 0),
    scored_seq INTEGER NOT NULL DEFAULT 0 CHECK(scored_seq >= 0),
    bucket_score INTEGER NOT NULL DEFAULT 0 CHECK(bucket_score >= 0),
    urgent_pending INTEGER NOT NULL DEFAULT 0 CHECK(urgent_pending IN (0,1)),
    pending_since REAL,
    last_run_at REAL
);

CREATE TABLE perception_audio_queue (
    event_id TEXT PRIMARY KEY REFERENCES perception_events(event_id),
    attempts INTEGER NOT NULL DEFAULT 0,
    error_type TEXT,
    retry_at REAL NOT NULL DEFAULT 0
);

CREATE INDEX perception_audio_due ON perception_audio_queue(retry_at);

CREATE TABLE perception_daily_publications (
    user_id TEXT PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES agent_runs(id),
    document TEXT NOT NULL
);

CREATE TABLE perception_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT UNIQUE NOT NULL REFERENCES receipts(event_id),
    user_id TEXT NOT NULL,
    conversation_id TEXT,
    data TEXT NOT NULL,
    filter_reason TEXT
);

CREATE INDEX mapped_mobile_location ON perception_events(user_id,conversation_id,json_extract(data,'$.device_id'),seq DESC) WHERE json_extract(data,'$.payload.state_key')='mobile.location' AND json_type(data,'$.payload.map_location.address')='text' AND filter_reason IS NULL;

CREATE INDEX perception_events_scope ON perception_events(user_id,conversation_id,seq);

CREATE INDEX perception_history_time ON perception_events(user_id,conversation_id,CAST(ROUND((julianday(json_extract(data,'$.occurred_at'))-2440587.5)*86400000) AS INTEGER),seq);

CREATE TABLE perception_run_reads (
    run_id INTEGER NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    activity_seq INTEGER NOT NULL REFERENCES activity_items(seq),
    via TEXT NOT NULL CHECK(via IN ('batch','tool')),
    text TEXT NOT NULL,
    position INTEGER NOT NULL,
    PRIMARY KEY(run_id,activity_seq,via)
) WITHOUT ROWID;

CREATE TABLE perception_run_triggers (
    run_id INTEGER PRIMARY KEY REFERENCES agent_runs(id) ON DELETE CASCADE,
    bucket_score INTEGER NOT NULL,
    threshold INTEGER NOT NULL,
    is_continuation INTEGER NOT NULL DEFAULT 0,
    after_seq INTEGER NOT NULL,
    through_seq INTEGER NOT NULL CHECK(through_seq > after_seq),
    anchor_seq INTEGER REFERENCES activity_items(seq)
);

CREATE INDEX perception_trigger_anchor ON perception_run_triggers(anchor_seq,run_id)
    WHERE is_continuation=0;

CREATE TABLE perception_state (
    user_id TEXT NOT NULL,
    conversation_scope TEXT NOT NULL,
    device_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    subject TEXT NOT NULL,
    state_key TEXT NOT NULL,
    event_id TEXT NOT NULL REFERENCES receipts(event_id),
    valid_until REAL,
    PRIMARY KEY(user_id,conversation_scope,device_id,source_id,subject,state_key)
);

CREATE TABLE profile_progress (
    user_id TEXT PRIMARY KEY,
    cursor INTEGER NOT NULL CHECK(cursor>=0)
);

CREATE TABLE receipts (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT UNIQUE NOT NULL,
    device_id TEXT NOT NULL,
    producer_event_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    layer TEXT NOT NULL,
    job_id TEXT,
    UNIQUE(device_id,producer_event_id)
);

CREATE TABLE record_batches (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT UNIQUE NOT NULL,
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    record_type TEXT NOT NULL,
    source_name TEXT NOT NULL,
    request_sha256 TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('queued','processing','completed','partial_failed','failed')),
    total_items INTEGER NOT NULL,
    accepted_items INTEGER NOT NULL DEFAULT 0,
    deduplicated_items INTEGER NOT NULL DEFAULT 0,
    filtered_items INTEGER NOT NULL DEFAULT 0,
    processed_items INTEGER NOT NULL DEFAULT 0,
    failed_items INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX record_history ON record_batches(user_id,seq DESC);

CREATE TABLE record_items (
    item_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES record_batches(batch_id),
    user_id TEXT NOT NULL,
    record_type TEXT NOT NULL,
    source_name TEXT NOT NULL,
    external_id TEXT,
    content_sha256 TEXT NOT NULL,
    dedup_key TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    received_at TEXT NOT NULL,
    title TEXT,
    payload_json TEXT,
    payload_path TEXT,
    status TEXT NOT NULL CHECK(status IN ('pending','filtered','processing','processed','failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    processed_at TEXT,
    retry_group TEXT,
    CHECK((payload_json IS NULL)!=(payload_path IS NULL)),
    UNIQUE(user_id,record_type,source_name,dedup_key,content_sha256)
);

CREATE INDEX record_external ON record_items(user_id,record_type,source_name,external_id) WHERE external_id IS NOT NULL;

CREATE INDEX record_pending ON record_items(user_id,status,occurred_at,item_id);

CREATE INDEX record_retry_groups ON record_items(user_id,retry_group)
    WHERE retry_group IS NOT NULL AND status='pending';

CREATE INDEX record_timeline ON record_items(user_id,occurred_at DESC,item_id DESC);

CREATE INDEX record_type_timeline ON record_items(user_id,record_type,occurred_at DESC,item_id DESC);

CREATE TABLE remote_tool_calls (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    user_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL REFERENCES conversations,
    device_id TEXT NOT NULL REFERENCES devices,
    reply_device_id TEXT REFERENCES devices,
    run_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    tool TEXT NOT NULL,
    arguments TEXT NOT NULL,
    timeout_seconds INTEGER NOT NULL,
    status TEXT NOT NULL,
    created_at REAL NOT NULL,
    deadline REAL,
    started_at REAL,
    completed_at REAL,
    claim_hash BLOB,
    stdout TEXT NOT NULL DEFAULT '',
    stderr TEXT NOT NULL DEFAULT '',
    exit_code INTEGER,
    truncated INTEGER NOT NULL DEFAULT 0,
    UNIQUE(user_id,conversation_id,run_id,call_id)
);

CREATE INDEX remote_tool_deadlines ON remote_tool_calls(deadline) WHERE deadline IS NOT NULL;

CREATE INDEX remote_tool_queue ON remote_tool_calls (device_id,user_id,conversation_id,seq) WHERE status='queued';

CREATE TABLE scheduled_notification_files (
    seq INTEGER PRIMARY KEY,
    schedule_id TEXT NOT NULL REFERENCES schedules ON DELETE CASCADE,
    name TEXT NOT NULL,
    content_type TEXT NOT NULL,
    data BLOB NOT NULL
);

CREATE INDEX scheduled_files_parent ON scheduled_notification_files(schedule_id);

CREATE TABLE scheduled_notifications (
    id TEXT PRIMARY KEY NOT NULL,
    schedule_id TEXT UNIQUE REFERENCES schedules ON DELETE SET NULL,
    user_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL REFERENCES conversations,
    request_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    targets TEXT NOT NULL,
    expires_at TEXT,
    status TEXT NOT NULL DEFAULT 'scheduled',
    tool_run_id TEXT,
    tool_call_id TEXT,
    UNIQUE(user_id,conversation_id,request_key)
);

CREATE TABLE scheduler_lease (
    slot INTEGER PRIMARY KEY CHECK(slot=1),
    owner_id TEXT NOT NULL,
    expires_at REAL NOT NULL
);

CREATE TABLE schedules (
    id TEXT PRIMARY KEY NOT NULL,
    user_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL REFERENCES conversations,
    title TEXT NOT NULL,
    content TEXT NOT NULL,
    action TEXT NOT NULL,
    trigger_at TEXT NOT NULL,
    triggered_at TEXT
);

CREATE INDEX schedules_calendar ON schedules(user_id,conversation_id,trigger_at,id);

CREATE INDEX schedules_due ON schedules(trigger_at,id) WHERE triggered_at IS NULL;

CREATE TABLE session_context_failures (
    run_id TEXT PRIMARY KEY REFERENCES dispatch_jobs(job_id),
    read_prefix INTEGER NOT NULL CHECK(read_prefix >= 0)
);

CREATE TABLE session_history (
    seq INTEGER PRIMARY KEY,
    conversation_id TEXT NOT NULL REFERENCES conversations(conversation_id),
    run_id TEXT UNIQUE NOT NULL REFERENCES dispatch_jobs(job_id),
    summaries TEXT NOT NULL DEFAULT '[]'
);

CREATE INDEX history_order ON session_history(conversation_id,seq);

CREATE TABLE session_model_state (
    conversation_id TEXT PRIMARY KEY REFERENCES conversations(conversation_id),
    read_count INTEGER NOT NULL CHECK(read_count>=0),
    summary TEXT NOT NULL DEFAULT '',
    summarized_messages INTEGER NOT NULL DEFAULT 0 CHECK(summarized_messages BETWEEN 0 AND read_count),
    prefix_digest TEXT NOT NULL DEFAULT '',
    compactions INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE tool_batch_calls (
    run_id TEXT NOT NULL REFERENCES tool_batches(run_id) ON DELETE CASCADE,
    call_id TEXT NOT NULL,
    name TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('declared','started','settled')),
    result TEXT,
    PRIMARY KEY(run_id,call_id)
);

CREATE TABLE tool_batches (
    run_id TEXT PRIMARY KEY REFERENCES dispatch_jobs(job_id),
    declaration TEXT NOT NULL
);

CREATE TABLE user_notifications (
    seq INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    user_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL REFERENCES conversations,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    created_at TEXT NOT NULL,
    expires_at TEXT,
    request_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    notify_at TEXT,
    UNIQUE(user_id,conversation_id,request_key)
);

CREATE INDEX notification_calendar ON user_notifications(user_id,conversation_id,coalesce(notify_at,created_at),id);

CREATE TABLE user_questions (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    user_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL REFERENCES conversations,
    run_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    reply_device_id TEXT REFERENCES devices,
    title TEXT NOT NULL,
    question TEXT NOT NULL,
    options TEXT NOT NULL,
    multi_select INTEGER NOT NULL DEFAULT 0,
    allow_custom INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL,
    created_at REAL NOT NULL,
    answered_at REAL,
    answered_device_id TEXT REFERENCES devices,
    selected_options TEXT NOT NULL DEFAULT '[]',
    answer_text TEXT NOT NULL DEFAULT '',
    UNIQUE(user_id,conversation_id,run_id,call_id)
);

CREATE INDEX user_questions_history ON user_questions (user_id,conversation_id,seq DESC);

CREATE INDEX user_questions_pending ON user_questions (user_id,conversation_id,seq DESC) WHERE status='pending';
