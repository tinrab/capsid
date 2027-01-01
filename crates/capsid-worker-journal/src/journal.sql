CREATE TABLE IF NOT EXISTS attempts (
    id TEXT PRIMARY KEY,
    record TEXT NOT NULL,
    taken_at INTEGER,
    seen_at INTEGER,
    released_at INTEGER
);
CREATE TABLE IF NOT EXISTS node_identity (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    node TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS node_cluster (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    cluster TEXT,
    ca TEXT,
    CHECK((cluster IS NULL AND ca IS NULL) OR (cluster IS NOT NULL AND ca IS NOT NULL))
);
INSERT OR IGNORE INTO node_cluster (id, cluster, ca) VALUES (1, NULL, NULL);
CREATE TABLE IF NOT EXISTS node_role (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    role TEXT NOT NULL CHECK(role IN ('worker', 'proxy'))
);
INSERT OR IGNORE INTO node_role (id, role) VALUES (1, 'worker');
CREATE TABLE IF NOT EXISTS agent_state (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    generation INTEGER NOT NULL CHECK(generation >= 0),
    agent TEXT,
    controller_epoch INTEGER NOT NULL CHECK(controller_epoch >= 0),
    CHECK((generation = 0 AND agent IS NULL) OR (generation > 0 AND agent IS NOT NULL))
);
INSERT OR IGNORE INTO agent_state (id, generation, agent, controller_epoch) VALUES (1, 0, NULL, 0);
CREATE TABLE IF NOT EXISTS execution_head (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    sequence INTEGER NOT NULL CHECK(sequence >= 0),
    digest TEXT,
    CHECK((sequence = 0 AND digest IS NULL) OR (sequence > 0 AND digest IS NOT NULL))
);
INSERT OR IGNORE INTO execution_head (id, sequence, digest) VALUES (1, 0, NULL);
CREATE TABLE IF NOT EXISTS execution_intents (instance TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS execution_attempts (
    attempt TEXT PRIMARY KEY,
    instance TEXT NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS execution_attempts_instance ON execution_attempts(instance);
CREATE TABLE IF NOT EXISTS execution_outbox (
    instance TEXT PRIMARY KEY,
    position INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS execution_outbox_position ON execution_outbox(position);
CREATE TABLE IF NOT EXISTS execution_retired_attempts (
    attempt TEXT PRIMARY KEY,
    instance TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS execution_management (
    id TEXT PRIMARY KEY,
    instance TEXT NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS volume_head (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    era INTEGER NOT NULL,
    record TEXT
);
INSERT OR IGNORE INTO volume_head (id, era, record) VALUES (1, 0, NULL);
CREATE TABLE IF NOT EXISTS worker_volumes (id TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS unclaimed_volumes (id TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS gpu_holdings (
    uuid TEXT PRIMARY KEY,
    instance TEXT NOT NULL,
    record TEXT NOT NULL
);
