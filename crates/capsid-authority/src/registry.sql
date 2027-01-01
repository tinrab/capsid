CREATE TABLE IF NOT EXISTS cluster_identity (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    cluster TEXT NOT NULL,
    ca TEXT NOT NULL,
    -- The CA's key, plain until the cluster has a keyring.
    key BLOB NOT NULL,
    sealed INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS enrollment_tokens (
    sha256 TEXT PRIMARY KEY,
    role TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    node TEXT,
    csr_sha256 TEXT,
    certificate TEXT,
    -- The labels and taints of the host that joins.
    marks TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS nodes (
    id TEXT NOT NULL,
    role TEXT NOT NULL,
    -- Certificates that were signed before this are not taken in again.
    certified_after INTEGER NOT NULL DEFAULT 0,
    revoked_at INTEGER,
    forgotten INTEGER NOT NULL DEFAULT 0,
    -- It joined after the state that this cluster was restored from.
    adopted INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(id, role)
);
CREATE TABLE IF NOT EXISTS node_marks (node TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS certificates (
    sha256 TEXT PRIMARY KEY,
    node TEXT NOT NULL,
    role TEXT NOT NULL,
    -- Of the request it answered; a certificate that was taken in has none.
    receipt TEXT UNIQUE,
    csr_sha256 TEXT,
    expires_at INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS controller_epoch (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    generation INTEGER NOT NULL CHECK(generation >= 0),
    -- When the state was last restored or rebuilt. A certificate that was signed
    -- before then may be of a node that this registry never saw.
    restored_at INTEGER
);
CREATE TABLE IF NOT EXISTS worker_sessions (node TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS credential_recoveries (
    request TEXT PRIMARY KEY,
    node TEXT NOT NULL,
    csr_sha256 TEXT NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS proxy_routes (
    node TEXT PRIMARY KEY,
    workload TEXT NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS proxy_routes_workload ON proxy_routes(workload);
CREATE TABLE IF NOT EXISTS proxy_fences (
    node TEXT PRIMARY KEY,
    request TEXT NOT NULL,
    receipt TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS proxy_relays (node TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS peer_bindings (
    node TEXT PRIMARY KEY,
    peer TEXT NOT NULL UNIQUE,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS peer_binding_receipts (
    request TEXT PRIMARY KEY,
    node TEXT NOT NULL,
    request_sha256 TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS retired_peer_keys (peer TEXT PRIMARY KEY, node TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS controllers (
    member INTEGER PRIMARY KEY CHECK(member > 0),
    node TEXT UNIQUE NOT NULL,
    address TEXT,
    api TEXT,
    join_token TEXT UNIQUE
);
