CREATE TABLE IF NOT EXISTS preparations (
    id TEXT PRIMARY KEY,
    cache_key TEXT NOT NULL,
    record TEXT NOT NULL,
    -- When a sweep first found it of no more use.
    settled_at INTEGER
);
CREATE INDEX IF NOT EXISTS preparations_cache_key ON preparations(cache_key);
CREATE TABLE IF NOT EXISTS imports (
    request TEXT PRIMARY KEY,
    spec TEXT NOT NULL,
    preparation TEXT NOT NULL REFERENCES preparations(id),
    -- When a sweep first found its preparation finished.
    settled_at INTEGER
);
CREATE TABLE IF NOT EXISTS image_names (
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    runtime TEXT NOT NULL,
    preparation TEXT NOT NULL REFERENCES preparations(id),
    -- The latest import under the name, which takes it once it is ready.
    next TEXT REFERENCES preparations(id),
    share TEXT NOT NULL DEFAULT 'private',
    -- Whether the cluster's store has had it.
    published INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(project, name, runtime)
);
CREATE INDEX IF NOT EXISTS image_names_preparation ON image_names(preparation);
