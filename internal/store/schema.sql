-- Empty database matching Database.initialize in src/infinitum/database.py.
-- Keep in sync with the schema comparison in parity/initialize.py.

CREATE TABLE events (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    user_id TEXT,
    project_id TEXT,
    cwd TEXT,
    request_id TEXT,
    event_type TEXT NOT NULL,
    role TEXT,
    content TEXT NOT NULL DEFAULT '',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    content_blob BLOB
);

CREATE INDEX idx_events_session_created
    ON events(session_id, created_at);

CREATE INDEX idx_events_request
    ON events(request_id);

CREATE TABLE memories (
    id TEXT PRIMARY KEY,
    memory_type TEXT NOT NULL,
    topic TEXT NOT NULL DEFAULT 'general',
    content TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    importance REAL NOT NULL DEFAULT 0.5,
    confidence REAL NOT NULL DEFAULT 0.7,
    observation_count INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_accessed_at TEXT,
    superseded_by TEXT,
    valid_from TEXT,
    valid_until TEXT,
    observed_at TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    FOREIGN KEY(superseded_by) REFERENCES memories(id)
);

CREATE INDEX idx_memories_status_updated
    ON memories(status, updated_at);

CREATE INDEX idx_memories_topic_status
    ON memories(topic, status);

CREATE TABLE memory_sources (
    memory_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    PRIMARY KEY(memory_id, event_id),
    FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE,
    FOREIGN KEY(event_id) REFERENCES events(id) ON DELETE CASCADE
);

CREATE TABLE memory_observations (
    id TEXT PRIMARY KEY,
    memory_id TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    session_id TEXT,
    evidence_type TEXT NOT NULL,
    evidence_weight REAL NOT NULL DEFAULT 1.0,
    confidence REAL,
    fingerprint TEXT NOT NULL UNIQUE,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE
);

CREATE INDEX idx_memory_observations_memory
    ON memory_observations(memory_id);

CREATE TABLE memory_observation_sources (
    observation_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    PRIMARY KEY(observation_id, event_id),
    FOREIGN KEY(observation_id) REFERENCES memory_observations(id) ON DELETE CASCADE,
    FOREIGN KEY(event_id) REFERENCES events(id) ON DELETE CASCADE
);

CREATE TABLE memory_embeddings (
    memory_id TEXT PRIMARY KEY,
    model TEXT NOT NULL,
    dim INTEGER NOT NULL,
    vector BLOB NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE
);

CREATE TABLE topics (
    topic TEXT PRIMARY KEY,
    summary TEXT NOT NULL,
    memory_count INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE topic_updates (
    topic TEXT NOT NULL,
    memory_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY(topic, memory_id),
    FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE
);

CREATE INDEX idx_topic_updates_topic_created
    ON topic_updates(topic, created_at);

CREATE TABLE requests (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    user_id TEXT,
    project_id TEXT,
    cwd TEXT,
    query TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE TABLE request_memories (
    request_id TEXT NOT NULL,
    memory_id TEXT NOT NULL,
    rank INTEGER NOT NULL,
    score REAL NOT NULL,
    tokens INTEGER NOT NULL,
    PRIMARY KEY(request_id, memory_id),
    FOREIGN KEY(request_id) REFERENCES requests(id) ON DELETE CASCADE,
    FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE
);

CREATE TABLE jobs (
    id TEXT PRIMARY KEY,
    job_type TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    run_after TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    locked_at TEXT
);

CREATE INDEX idx_jobs_pending
    ON jobs(status, run_after, created_at);

CREATE TABLE meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE INDEX idx_events_user_created ON events(user_id, created_at);

CREATE INDEX idx_events_project_created ON events(project_id, created_at);

CREATE INDEX idx_requests_user_created ON requests(user_id, created_at);

CREATE INDEX idx_requests_project_created ON requests(project_id, created_at);

CREATE VIRTUAL TABLE memories_fts USING fts5(
    memory_id UNINDEXED,
    content,
    topic,
    tokenize='unicode61'
);
