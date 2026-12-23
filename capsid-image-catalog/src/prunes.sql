CREATE TABLE IF NOT EXISTS prunes (
    request TEXT PRIMARY KEY,
    record TEXT NOT NULL,
    plan TEXT,
    -- When a sweep first found it finished.
    settled_at INTEGER
);
