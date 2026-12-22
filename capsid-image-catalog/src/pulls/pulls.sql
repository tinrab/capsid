CREATE TABLE IF NOT EXISTS pulls (
    request TEXT PRIMARY KEY,
    record TEXT NOT NULL,
    -- When a sweep first found it finished.
    settled_at INTEGER
);
CREATE TABLE IF NOT EXISTS registry_names (
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    request TEXT NOT NULL REFERENCES pulls(request),
    PRIMARY KEY(project, name)
);
