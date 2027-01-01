CREATE TABLE IF NOT EXISTS controller_history (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    epoch TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS instances (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    creation_request TEXT UNIQUE NOT NULL,
    node TEXT NOT NULL,
    attempt TEXT NOT NULL,
    image TEXT NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS instances_ended ON instances(state)
    WHERE state IN ('stopped', 'failed', 'interrupted', 'unknown');
CREATE INDEX IF NOT EXISTS instances_image ON instances(node, image);
CREATE INDEX IF NOT EXISTS instances_removed ON instances(removed_at) WHERE removed_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS instances_node ON instances(node, state);
CREATE UNIQUE INDEX IF NOT EXISTS instances_private_address
    ON instances(json_extract(record, '$.private_address')) WHERE state <> 'removed';
CREATE TABLE IF NOT EXISTS operations (
    id TEXT PRIMARY KEY,
    request TEXT UNIQUE NOT NULL,
    instance TEXT NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    removed_at INTEGER
);
CREATE INDEX IF NOT EXISTS operations_removed ON operations(removed_at) WHERE removed_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS operations_instance ON operations(instance, state);
CREATE TABLE IF NOT EXISTS requests (
    kind TEXT NOT NULL,
    request TEXT NOT NULL,
    project TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY(kind, request)
);
CREATE INDEX IF NOT EXISTS requests_created_at ON requests(created_at);
CREATE INDEX IF NOT EXISTS requests_project ON requests(kind, project, created_at);
CREATE TABLE IF NOT EXISTS run_intents (
    request TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS run_intents_removed ON run_intents(removed_at) WHERE removed_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS copy_requests (
    request TEXT PRIMARY KEY,
    instance TEXT NOT NULL REFERENCES instances(id),
    action TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS copy_requests_instance ON copy_requests(instance);
CREATE TABLE IF NOT EXISTS attempt_history (
    id TEXT PRIMARY KEY,
    instance TEXT NOT NULL REFERENCES instances(id),
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS attempt_history_instance ON attempt_history(instance);
CREATE TABLE IF NOT EXISTS volumes (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    node TEXT NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    removed_at INTEGER,
    -- The key that encrypts the volume's data, once it has one.
    key TEXT,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS volumes_removed ON volumes(removed_at) WHERE removed_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS volumes_node ON volumes(node, state);
CREATE TABLE IF NOT EXISTS volume_backups (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    volume TEXT NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    key TEXT,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS volume_backups_volume ON volume_backups(volume, state);
-- `position` orders the logs in both tables, and `bytes` is what a log takes
-- from what its project may keep.
CREATE TABLE IF NOT EXISTS completion_logs (
    instance TEXT PRIMARY KEY REFERENCES instances(id),
    project TEXT NOT NULL,
    position INTEGER NOT NULL,
    bytes INTEGER NOT NULL,
    application BLOB NOT NULL,
    serial BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS workloads (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    state TEXT NOT NULL,
    revision TEXT NOT NULL,
    job TEXT,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS workloads_removed ON workloads(removed_at) WHERE removed_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS workload_replicas (
    id TEXT PRIMARY KEY,
    workload TEXT NOT NULL REFERENCES workloads(id),
    position INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS workload_replicas_workload ON workload_replicas(workload, position);
CREATE VIEW IF NOT EXISTS workload_records AS
SELECT w.rowid AS rowid, w.id, w.project, w.name, w.state, w.revision, w.job, w.removed_at,
    json_set(w.record, '$.replicas', json((
        SELECT json_group_array(json(r.record)) FROM (
            SELECT record FROM workload_replicas WHERE workload = w.id ORDER BY position
        ) r
    ))) AS record
FROM workloads w;
CREATE TABLE IF NOT EXISTS workload_revisions (
    id TEXT PRIMARY KEY,
    workload TEXT NOT NULL REFERENCES workloads(id),
    number INTEGER NOT NULL,
    record TEXT NOT NULL,
    UNIQUE(workload, number)
);
CREATE TABLE IF NOT EXISTS workload_sources (
    revision TEXT PRIMARY KEY REFERENCES workload_revisions(id),
    state TEXT NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS workload_sources_state ON workload_sources(state);
CREATE TABLE IF NOT EXISTS job_runs (
    id TEXT PRIMARY KEY,
    workload TEXT NOT NULL REFERENCES workloads(id),
    state TEXT NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS job_runs_workload ON job_runs(workload);
CREATE TABLE IF NOT EXISTS workload_launches (
    request TEXT PRIMARY KEY,
    workload TEXT NOT NULL REFERENCES workloads(id),
    revision TEXT NOT NULL REFERENCES workload_revisions(id)
);
CREATE TABLE IF NOT EXISTS private_networks (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS private_networks_removed ON private_networks(removed_at) WHERE removed_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS execution_channels (node TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS execution_assignments (
    instance TEXT PRIMARY KEY,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS departures (
    instance TEXT NOT NULL REFERENCES instances(id),
    node TEXT NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY(instance, node)
);
CREATE TABLE IF NOT EXISTS remote_attempt_logs (
    attempt TEXT PRIMARY KEY,
    instance TEXT NOT NULL REFERENCES instances(id),
    project TEXT NOT NULL,
    position INTEGER NOT NULL,
    bytes INTEGER NOT NULL,
    application TEXT NOT NULL,
    serial TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS log_sinks (
    project TEXT PRIMARY KEY,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS remote_management (
    id TEXT PRIMARY KEY,
    instance TEXT NOT NULL REFERENCES instances(id),
    request TEXT NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS remote_management_live ON remote_management(instance)
    WHERE state <> 'released';
CREATE INDEX IF NOT EXISTS remote_management_request ON remote_management(instance, request);
CREATE TABLE IF NOT EXISTS checkpoints (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    instance TEXT NOT NULL REFERENCES instances(id),
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS checkpoints_removed ON checkpoints(removed_at) WHERE removed_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS checkpoints_instance ON checkpoints(instance, state);
CREATE INDEX IF NOT EXISTS checkpoints_state ON checkpoints(state);
CREATE TABLE IF NOT EXISTS relocations (
    id TEXT PRIMARY KEY,
    instance TEXT NOT NULL REFERENCES instances(id),
    state TEXT NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS relocations_instance ON relocations(instance, state);
CREATE TABLE IF NOT EXISTS forks (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    removed_at INTEGER
);
CREATE INDEX IF NOT EXISTS forks_state ON forks(state);
CREATE INDEX IF NOT EXISTS forks_removed ON forks(removed_at) WHERE removed_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS image_builds (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    removed_at INTEGER
);
CREATE INDEX IF NOT EXISTS image_builds_state ON image_builds(state);
CREATE INDEX IF NOT EXISTS image_builds_removed ON image_builds(removed_at) WHERE removed_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS build_storage (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('volume', 'cache', 'images')),
    used_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS sandbox_pools (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS sandbox_pools_removed ON sandbox_pools(removed_at) WHERE removed_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS durable_classes (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS durable_classes_removed ON durable_classes(removed_at) WHERE removed_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS durables (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    class TEXT NOT NULL REFERENCES durable_classes(id),
    key TEXT,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(class, key)
);
CREATE INDEX IF NOT EXISTS durables_removed ON durables(removed_at) WHERE removed_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS durables_project ON durables(project);
CREATE INDEX IF NOT EXISTS durables_state ON durables(state);
CREATE TABLE IF NOT EXISTS durable_shards (
    class TEXT NOT NULL REFERENCES durable_classes(id),
    number INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY(class, number)
);
CREATE TABLE IF NOT EXISTS scripts (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS scripts_removed ON scripts(removed_at) WHERE removed_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS script_versions (
    script TEXT NOT NULL REFERENCES scripts(id),
    id TEXT NOT NULL,
    number INTEGER NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    modules TEXT NOT NULL,
    PRIMARY KEY(script, id),
    UNIQUE(script, number)
);
CREATE TABLE IF NOT EXISTS pool_members (
    request TEXT PRIMARY KEY,
    pool TEXT NOT NULL REFERENCES sandbox_pools(id),
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS pool_members_pool ON pool_members(pool);
CREATE TABLE IF NOT EXISTS pool_claims (
    request TEXT PRIMARY KEY,
    id TEXT UNIQUE NOT NULL,
    pool TEXT NOT NULL REFERENCES sandbox_pools(id),
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS pool_claims_pool ON pool_claims(pool);
CREATE TABLE IF NOT EXISTS functions (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS functions_removed ON functions(removed_at) WHERE removed_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS function_revisions (
    function TEXT NOT NULL REFERENCES functions(id),
    number INTEGER NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY(function, number)
);
CREATE TABLE IF NOT EXISTS function_runners (
    request TEXT PRIMARY KEY,
    function TEXT NOT NULL REFERENCES functions(id),
    revision INTEGER NOT NULL,
    parameters TEXT NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS function_runners_function ON function_runners(function, state);
-- A call outlives its function until its result expires.
CREATE TABLE IF NOT EXISTS function_calls (
    id TEXT PRIMARY KEY,
    function TEXT NOT NULL,
    project TEXT NOT NULL,
    revision INTEGER NOT NULL,
    -- The values its sandbox is set up with, as JSON with sorted names.
    parameters TEXT NOT NULL,
    -- The order in which calls were sent, which rows of one change don't keep.
    position INTEGER NOT NULL,
    -- Whether nobody waits for it, so that others go first.
    batch INTEGER NOT NULL,
    state TEXT NOT NULL,
    -- When a queued call may start, or a finished or expired one goes.
    due_at INTEGER NOT NULL,
    -- The attempt that runs it.
    runner TEXT,
    -- The files that hold its input and its result.
    input TEXT,
    result TEXT,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS function_calls_queue ON function_calls(function, state, revision, parameters, batch, position);
CREATE INDEX IF NOT EXISTS function_calls_position ON function_calls(position);
CREATE INDEX IF NOT EXISTS function_calls_project ON function_calls(project, state);
CREATE INDEX IF NOT EXISTS function_calls_due_at ON function_calls(state, due_at);
CREATE INDEX IF NOT EXISTS function_calls_runner ON function_calls(runner) WHERE runner IS NOT NULL;
-- What a call recorded so that a re-run skips it: steps' results, sleeps, and
-- waits for messages, by kind and name. They go with the call's record.
CREATE TABLE IF NOT EXISTS function_call_steps (
    call TEXT NOT NULL REFERENCES function_calls(id),
    kind TEXT NOT NULL,
    name TEXT NOT NULL,
    -- The files that hold its value.
    files TEXT,
    record TEXT NOT NULL,
    PRIMARY KEY(call, kind, name)
);
-- Messages sent to a call, by name, until a wait of that name receives them.
CREATE TABLE IF NOT EXISTS function_call_messages (
    call TEXT NOT NULL REFERENCES function_calls(id),
    name TEXT NOT NULL,
    files TEXT,
    record TEXT NOT NULL,
    PRIMARY KEY(call, name)
);
CREATE TABLE IF NOT EXISTS autoscale_policies (
    workload TEXT PRIMARY KEY REFERENCES workloads(id),
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS autoscale_queues (
    workload TEXT PRIMARY KEY REFERENCES workloads(id),
    record TEXT NOT NULL
);
-- The images whose blobs the leader stored and checked, by the digest of their
-- manifest.
CREATE TABLE IF NOT EXISTS images (
    id TEXT PRIMARY KEY,
    added_at INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS image_blobs (
    image TEXT NOT NULL REFERENCES images(id),
    digest TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    PRIMARY KEY(image, digest)
);
CREATE TABLE IF NOT EXISTS image_names (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    share TEXT NOT NULL,
    record TEXT NOT NULL,
    UNIQUE(project, name)
);
CREATE TABLE IF NOT EXISTS image_versions (
    line TEXT NOT NULL REFERENCES image_names(id),
    number INTEGER NOT NULL,
    image TEXT NOT NULL REFERENCES images(id),
    record TEXT NOT NULL,
    PRIMARY KEY(line, number)
);
CREATE INDEX IF NOT EXISTS image_versions_image ON image_versions(image);
-- What the steps of image builds made, by the digest of what each step does.
CREATE TABLE IF NOT EXISTS image_steps (
    project TEXT NOT NULL,
    key TEXT NOT NULL,
    image TEXT NOT NULL REFERENCES images(id),
    share TEXT NOT NULL,
    used_at INTEGER NOT NULL,
    PRIMARY KEY(project, key)
);
CREATE INDEX IF NOT EXISTS image_steps_image ON image_steps(image);
-- The images that each project has, as a version of a name or as a step.
CREATE VIEW IF NOT EXISTS project_images AS
SELECT n.project, n.share, v.image
FROM image_names n JOIN image_versions v ON v.line = n.id
UNION ALL
SELECT project, share, image FROM image_steps;
CREATE TABLE IF NOT EXISTS node_policies (node TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS gpu_withdrawals (
    uuid TEXT PRIMARY KEY,
    node TEXT NOT NULL,
    reason TEXT
);
-- What each worker said about each of its GPUs at the last look.
CREATE TABLE IF NOT EXISTS gpu_states (
    node TEXT NOT NULL,
    uuid TEXT NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY(node, uuid)
);
CREATE TABLE IF NOT EXISTS placement_holds (
    request TEXT PRIMARY KEY,
    node TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS worker_losses (node TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS leaving_workers (node TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS lost_workers (node TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS job_groups (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS job_groups_removed ON job_groups(removed_at) WHERE removed_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS job_group_members (
    workload TEXT PRIMARY KEY REFERENCES workloads(id),
    group_id TEXT NOT NULL REFERENCES job_groups(id),
    submission TEXT UNIQUE NOT NULL,
    queue_order INTEGER UNIQUE NOT NULL CHECK(queue_order > 0),
    slot_run TEXT REFERENCES job_runs(id),
    slot_order INTEGER,
    cancel_request TEXT NOT NULL,
    remove_request TEXT NOT NULL,
    CHECK((slot_run IS NULL) = (slot_order IS NULL)),
    CHECK(slot_order IS NULL OR slot_order > 0)
);
CREATE INDEX IF NOT EXISTS job_group_members_group_id ON job_group_members(group_id, queue_order);
CREATE TABLE IF NOT EXISTS workspaces (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    storage TEXT NOT NULL REFERENCES instances(id),
    volume TEXT NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS workspaces_removed ON workspaces(removed_at) WHERE removed_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS workspaces_storage ON workspaces(storage);
CREATE INDEX IF NOT EXISTS workspaces_volume ON workspaces(volume) WHERE state <> 'removed';
CREATE TABLE IF NOT EXISTS workspace_attachments (
    id TEXT PRIMARY KEY,
    workspace TEXT NOT NULL REFERENCES workspaces(id),
    instance TEXT NOT NULL REFERENCES instances(id),
    attempt TEXT,
    storage_attempt TEXT,
    mounted INTEGER NOT NULL,
    reconciling INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS workspace_attachments_workspace ON workspace_attachments(workspace);
CREATE INDEX IF NOT EXISTS workspace_attachments_instance ON workspace_attachments(instance);
CREATE INDEX IF NOT EXISTS workspace_attachments_attempt ON workspace_attachments(attempt);
CREATE INDEX IF NOT EXISTS workspace_attachments_storage_attempt
    ON workspace_attachments(storage_attempt);
CREATE TABLE IF NOT EXISTS workspace_storage_uids (
    volume TEXT PRIMARY KEY REFERENCES volumes(id),
    storage TEXT NOT NULL REFERENCES instances(id),
    next_uid INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS keyring_terms (
    number INTEGER PRIMARY KEY CHECK(number > 0),
    envelope BLOB NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS keyring_seals (
    kind TEXT PRIMARY KEY,
    threshold INTEGER,
    shares INTEGER,
    envelope BLOB,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS identity_settings (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS identity_keys (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    state TEXT NOT NULL,
    public BLOB NOT NULL,
    envelope BLOB NOT NULL,
    created_at INTEGER NOT NULL,
    changed_at INTEGER NOT NULL,
    -- When a retired key goes, since what it signed has expired.
    expires_at INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS identity_keys_active ON identity_keys(kind)
    WHERE state = 'active';
CREATE TABLE IF NOT EXISTS project_keys (
    project TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK(generation > 0),
    term INTEGER NOT NULL REFERENCES keyring_terms(number),
    envelope BLOB NOT NULL,
    PRIMARY KEY(project, generation)
);
CREATE INDEX IF NOT EXISTS project_keys_term ON project_keys(term);
CREATE TABLE IF NOT EXISTS checkpoint_keys (
    checkpoint TEXT PRIMARY KEY REFERENCES checkpoints(id),
    project TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK(generation >= 0),
    envelope BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS checkpoint_keys_project ON checkpoint_keys(project, generation);
-- The data keys of volumes, which the volumes, backups, and checkpoints that
-- hold a copy of the same ciphertext name.
CREATE TABLE IF NOT EXISTS volume_keys (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK(generation >= 0),
    envelope BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS volume_keys_project ON volume_keys(project, generation);
-- The data key of each ledger, from which each of its shards has one that its
-- replicas encrypt it with on their workers' disks.
CREATE TABLE IF NOT EXISTS ledger_keys (
    ledger TEXT PRIMARY KEY REFERENCES ledgers(id),
    project TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK(generation >= 0),
    envelope BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS ledger_keys_project ON ledger_keys(project, generation);
CREATE TABLE IF NOT EXISTS checkpoint_volume_keys (
    checkpoint TEXT NOT NULL REFERENCES checkpoints(id),
    mount INTEGER NOT NULL,
    key TEXT NOT NULL REFERENCES volume_keys(id),
    PRIMARY KEY(checkpoint, mount)
);
CREATE TABLE IF NOT EXISTS managed_secrets (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision > 0),
    shared INTEGER NOT NULL DEFAULT 0,
    UNIQUE(project, name)
);
CREATE TABLE IF NOT EXISTS managed_secret_revisions (
    secret TEXT NOT NULL REFERENCES managed_secrets(id),
    revision INTEGER NOT NULL CHECK(revision > 0),
    generation INTEGER NOT NULL CHECK(generation > 0),
    envelope BLOB NOT NULL,
    PRIMARY KEY(secret, revision)
);
CREATE TABLE IF NOT EXISTS admission_hooks (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    record TEXT NOT NULL,
    UNIQUE(project, name)
);
CREATE TABLE IF NOT EXISTS kinds (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    record TEXT NOT NULL,
    UNIQUE(project, name)
);
CREATE TABLE IF NOT EXISTS custom_objects (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    kind TEXT NOT NULL,
    name TEXT NOT NULL,
    record TEXT NOT NULL,
    UNIQUE(project, kind, name)
);
CREATE INDEX IF NOT EXISTS custom_objects_kind ON custom_objects(kind);
CREATE TABLE IF NOT EXISTS owned (
    resource TEXT NOT NULL,
    id TEXT NOT NULL,
    project TEXT NOT NULL,
    object TEXT NOT NULL,
    PRIMARY KEY(resource, id)
);
CREATE TABLE IF NOT EXISTS issuers (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    record TEXT NOT NULL,
    UNIQUE(project, name)
);
CREATE TABLE IF NOT EXISTS edge_routes (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    host TEXT NOT NULL,
    path TEXT NOT NULL,
    record TEXT NOT NULL,
    UNIQUE(project, name),
    UNIQUE(host, path)
);
CREATE TABLE IF NOT EXISTS edge_nodes (node TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS shared_addresses (
    id TEXT PRIMARY KEY,
    name TEXT UNIQUE NOT NULL,
    record TEXT NOT NULL,
    -- The password of its BGP sessions, if it has one.
    envelope BLOB
);
CREATE TABLE IF NOT EXISTS route_passes (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    ticket_sha256 TEXT UNIQUE NOT NULL,
    expires_at INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS screen_links (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    instance TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS acme_account (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    record TEXT NOT NULL,
    envelope BLOB NOT NULL
);
-- What the names and the seals of backups in a bucket derive from.
CREATE TABLE IF NOT EXISTS offsite_key (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    envelope BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS offsite (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    record TEXT NOT NULL,
    envelope BLOB NOT NULL
);
-- The bucket that the cluster was restored from.
CREATE TABLE IF NOT EXISTS offsite_source (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    record TEXT NOT NULL,
    envelope BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS kms_keys (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    record TEXT NOT NULL,
    UNIQUE(project, name)
);
CREATE TABLE IF NOT EXISTS kms_key_versions (
    key TEXT NOT NULL REFERENCES kms_keys(id),
    version INTEGER NOT NULL,
    project TEXT NOT NULL,
    generation INTEGER NOT NULL,
    envelope BLOB NOT NULL,
    PRIMARY KEY(key, version)
);
CREATE TABLE IF NOT EXISTS authorities (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    record TEXT NOT NULL,
    UNIQUE(project, name)
);
CREATE TABLE IF NOT EXISTS authority_keys (
    authority TEXT PRIMARY KEY REFERENCES authorities(id),
    root INTEGER NOT NULL,
    project TEXT NOT NULL,
    generation INTEGER NOT NULL,
    envelope BLOB NOT NULL
);
-- The SSH gateway's host key, and the key of the authority that certifies
-- people's sessions; each sealed under the keyring's root.
CREATE TABLE IF NOT EXISTS ssh_gateway_keys (
    role TEXT PRIMARY KEY CHECK(role IN ('host', 'sign_in')),
    key TEXT NOT NULL,
    public_key TEXT NOT NULL,
    envelope BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS gateway_authority (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    key TEXT NOT NULL,
    certificate TEXT NOT NULL,
    envelope BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS oidc_providers (
    id TEXT PRIMARY KEY,
    project TEXT,
    name TEXT NOT NULL,
    record TEXT NOT NULL,
    -- The client secret, if it has one.
    envelope BLOB
);
CREATE UNIQUE INDEX IF NOT EXISTS oidc_providers_name ON oidc_providers(IFNULL(project, ''), name);
CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    provider TEXT NOT NULL REFERENCES oidc_providers(id),
    project TEXT,
    person TEXT NOT NULL,
    secret_sha256 TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS sessions_person ON sessions(provider, person);
-- Sign-ins in browsers for OAuth clients, from the client's request until it
-- redeems its code: by the SHA-256 of the handle in the provider page, of the
-- state the provider sends back, and of the code.
CREATE TABLE IF NOT EXISTS oauth_requests (
    id TEXT PRIMARY KEY,
    state_sha256 TEXT UNIQUE,
    code_sha256 TEXT UNIQUE,
    peer TEXT,
    expires_at INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS oauth_requests_peer ON oauth_requests(peer);
-- The refresh tokens of sessions that OAuth clients hold; only the newest of
-- a session's is current, and an older one used again ends the session.
CREATE TABLE IF NOT EXISTS oauth_refresh_tokens (
    sha256 TEXT PRIMARY KEY,
    session TEXT NOT NULL REFERENCES sessions(id),
    current INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS oauth_refresh_tokens_session ON oauth_refresh_tokens(session);
-- Clients that registered themselves, RFC 7591.
CREATE TABLE IF NOT EXISTS oauth_clients (
    id TEXT PRIMARY KEY,
    used_at INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS edge_certificates (
    host TEXT PRIMARY KEY,
    record TEXT NOT NULL,
    envelope BLOB
);
CREATE TABLE IF NOT EXISTS api_keys (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    secret_sha256 TEXT UNIQUE NOT NULL,
    record TEXT NOT NULL,
    UNIQUE(project, name)
);
CREATE TABLE IF NOT EXISTS credentials (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    issuer TEXT NOT NULL,
    attempt TEXT NOT NULL,
    binding TEXT NOT NULL,
    state TEXT NOT NULL,
    generation INTEGER,
    envelope BLOB,
    record TEXT NOT NULL,
    UNIQUE(attempt, binding)
);
CREATE INDEX IF NOT EXISTS credentials_issuer ON credentials(issuer, state);
CREATE INDEX IF NOT EXISTS credentials_state ON credentials(state);
CREATE TABLE IF NOT EXISTS bundles (
    project TEXT NOT NULL,
    id TEXT NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY(project, id)
);
CREATE TABLE IF NOT EXISTS registry_logins (
    project TEXT NOT NULL,
    registry TEXT NOT NULL,
    username TEXT NOT NULL,
    secret TEXT NOT NULL,
    PRIMARY KEY(project, registry)
);
CREATE TABLE IF NOT EXISTS egress_catalog (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    revision INTEGER NOT NULL CHECK(revision > 0),
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS egress_catalog_removed ON egress_catalog(removed_at) WHERE removed_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS egress_revisions (
    id TEXT NOT NULL REFERENCES egress_catalog(id),
    revision INTEGER NOT NULL CHECK(revision > 0),
    record TEXT NOT NULL,
    PRIMARY KEY(id, revision)
);
CREATE TABLE IF NOT EXISTS egress_usage (
    instance TEXT PRIMARY KEY REFERENCES instances(id),
    requests INTEGER NOT NULL,
    bytes INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS datasets (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    record TEXT NOT NULL,
    UNIQUE(project, name)
);
CREATE TABLE IF NOT EXISTS dataset_versions (
    dataset TEXT NOT NULL REFERENCES datasets(id),
    number INTEGER NOT NULL,
    project TEXT NOT NULL,
    manifest TEXT NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY(dataset, number)
);
CREATE TABLE IF NOT EXISTS dataset_files (
    dataset TEXT NOT NULL,
    number INTEGER NOT NULL,
    project TEXT NOT NULL,
    digest TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    PRIMARY KEY(dataset, number, digest),
    FOREIGN KEY(dataset, number) REFERENCES dataset_versions(dataset, number)
);
CREATE INDEX IF NOT EXISTS dataset_files_project ON dataset_files(project, digest);
CREATE TABLE IF NOT EXISTS buckets (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT NOT NULL,
    record TEXT NOT NULL,
    -- What its objects are and hold, and what it pays for: equal bytes in one
    -- project are stored once.
    objects INTEGER NOT NULL DEFAULT 0,
    bytes INTEGER NOT NULL DEFAULT 0,
    stored INTEGER NOT NULL DEFAULT 0,
    UNIQUE(project, name)
);
CREATE TABLE IF NOT EXISTS bucket_objects (
    bucket TEXT NOT NULL REFERENCES buckets(id),
    object_key TEXT NOT NULL,
    project TEXT NOT NULL,
    digest TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY(bucket, object_key)
);
CREATE INDEX IF NOT EXISTS bucket_objects_project ON bucket_objects(project, digest, bucket);
-- The objects that go once a shard is trimmed past the entry that dropped them.
CREATE TABLE IF NOT EXISTS bucket_deletions (
    bucket TEXT NOT NULL,
    object_key TEXT NOT NULL,
    shard TEXT NOT NULL,
    entry INTEGER NOT NULL,
    PRIMARY KEY(bucket, object_key, shard)
);
-- The workers that hold each blob of a project's buckets, or that the leader
-- asked to copy one (`held` 0).
CREATE TABLE IF NOT EXISTS blob_holders (
    project TEXT NOT NULL,
    digest TEXT NOT NULL,
    node TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    held INTEGER NOT NULL,
    PRIMARY KEY(project, digest, node)
);
CREATE INDEX IF NOT EXISTS blob_holders_node ON blob_holders(node, held, digest);
-- The workers whose copies of blobs can be read, as the leader last saw them,
-- and which of them new blobs go to.
CREATE TABLE IF NOT EXISTS blob_workers (
    node TEXT PRIMARY KEY,
    takes INTEGER NOT NULL
);
-- The objects that a shard's snapshots name: each from the snapshot `since` to
-- the last one before `until`, or to the newest one.
CREATE TABLE IF NOT EXISTS ledger_objects (
    shard TEXT NOT NULL,
    bucket TEXT NOT NULL,
    object_key TEXT NOT NULL,
    since INTEGER NOT NULL,
    until INTEGER,
    PRIMARY KEY(shard, bucket, object_key)
);
CREATE INDEX IF NOT EXISTS ledger_objects_object ON ledger_objects(bucket, object_key);
CREATE INDEX IF NOT EXISTS ledger_objects_until ON ledger_objects(shard, until)
    WHERE until IS NOT NULL;
-- The newest snapshot of each shard whose objects are in `ledger_objects`.
CREATE TABLE IF NOT EXISTS ledger_kept (
    shard TEXT PRIMARY KEY,
    snapshot INTEGER NOT NULL,
    kept_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS ledgers (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    name TEXT,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(project, name)
);
CREATE INDEX IF NOT EXISTS ledgers_removed ON ledgers(removed_at) WHERE removed_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS ledger_shards (
    id TEXT PRIMARY KEY,
    ledger TEXT NOT NULL REFERENCES ledgers(id),
    project TEXT NOT NULL,
    number INTEGER NOT NULL,
    version INTEGER NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    removed_at INTEGER,
    UNIQUE(ledger, number)
);
CREATE INDEX IF NOT EXISTS ledger_shards_version ON ledger_shards(ledger, version);
CREATE INDEX IF NOT EXISTS ledger_shards_removed ON ledger_shards(removed_at)
    WHERE removed_at IS NOT NULL;
-- How far the log of each shard goes. It changes with every append, so a change
-- of it alone sends no worker its routes again.
CREATE TABLE IF NOT EXISTS ledger_positions (
    shard TEXT PRIMARY KEY REFERENCES ledger_shards(id),
    record TEXT NOT NULL
);
-- The last entry that each named reader of a ledger has read of a shard.
CREATE TABLE IF NOT EXISTS ledger_readers (
    shard TEXT NOT NULL REFERENCES ledger_shards(id),
    reader TEXT NOT NULL,
    position INTEGER NOT NULL,
    PRIMARY KEY(shard, reader)
);
-- Which replicas of a service hold and follow each shard, where Capsid divides
-- them: those of the service that writes, whose reader is empty, and those of
-- each named reader.
CREATE TABLE IF NOT EXISTS shard_assignments (
    shard TEXT NOT NULL REFERENCES ledger_shards(id),
    reader TEXT NOT NULL,
    ledger TEXT NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY(shard, reader)
);
CREATE INDEX IF NOT EXISTS shard_assignments_ledger ON shard_assignments(ledger);
CREATE TABLE IF NOT EXISTS faults (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS faults_project ON faults(project);
CREATE TABLE IF NOT EXISTS publication_routes (
    workload TEXT PRIMARY KEY REFERENCES workloads(id),
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS guest_children (
    workload TEXT PRIMARY KEY REFERENCES workloads(id),
    parent TEXT NOT NULL,
    name TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS guest_children_parent ON guest_children(parent);
CREATE TABLE IF NOT EXISTS activity (
    sequence INTEGER PRIMARY KEY,
    recorded_at INTEGER NOT NULL,
    project TEXT,
    principal TEXT NOT NULL,
    token TEXT,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS activity_recorded_at ON activity(recorded_at);
CREATE TABLE IF NOT EXISTS events (
    sequence INTEGER PRIMARY KEY,
    recorded_at INTEGER NOT NULL,
    project TEXT NOT NULL,
    kind TEXT NOT NULL,
    object TEXT NOT NULL,
    name TEXT,
    record TEXT NOT NULL,
    -- The top-level project whose share it counts for.
    top TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_top ON events(top, sequence);
CREATE INDEX IF NOT EXISTS events_recorded_at ON events(recorded_at);
CREATE TABLE IF NOT EXISTS event_trims (
    top TEXT PRIMARY KEY,
    sequence INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS projects (
    id TEXT PRIMARY KEY,
    parent TEXT NOT NULL,
    name TEXT NOT NULL,
    path TEXT UNIQUE NOT NULL,
    ancestry TEXT NOT NULL,
    record TEXT NOT NULL,
    UNIQUE(parent, name)
);
CREATE TABLE IF NOT EXISTS api_tokens (
    id TEXT PRIMARY KEY,
    project TEXT,
    name TEXT NOT NULL,
    secret_sha256 TEXT NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS api_tokens_project ON api_tokens(project);
CREATE TABLE IF NOT EXISTS relationships (
    object_kind TEXT NOT NULL,
    object_id TEXT NOT NULL,
    project TEXT,
    role TEXT NOT NULL,
    subject_kind TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    expires_at INTEGER,
    record TEXT NOT NULL,
    PRIMARY KEY(object_kind, object_id, role, subject_kind, subject_id)
);
CREATE INDEX IF NOT EXISTS relationships_subject ON relationships(subject_kind, subject_id);
CREATE INDEX IF NOT EXISTS relationships_project ON relationships(project);
CREATE INDEX IF NOT EXISTS relationships_role ON relationships(role);
CREATE TABLE IF NOT EXISTS roles (
    owner TEXT NOT NULL,
    name TEXT NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY(owner, name)
);
CREATE TABLE IF NOT EXISTS profiles (
    owner TEXT NOT NULL,
    name TEXT NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY(owner, name)
);
CREATE TABLE IF NOT EXISTS meter_reports (
    source TEXT PRIMARY KEY,
    sequence INTEGER NOT NULL,
    reported_at INTEGER NOT NULL
);
-- Totals that only grow, for metrics. `object` is a function or a route, or
-- empty for the project itself.
CREATE TABLE IF NOT EXISTS counters (
    project TEXT NOT NULL,
    counter TEXT NOT NULL,
    object TEXT NOT NULL,
    label TEXT NOT NULL,
    value INTEGER NOT NULL,
    PRIMARY KEY(project, counter, object, label)
);
CREATE INDEX IF NOT EXISTS counters_object ON counters(object);
CREATE TABLE IF NOT EXISTS usage_buckets (
    hour INTEGER NOT NULL,
    used INTEGER NOT NULL,
    project TEXT NOT NULL,
    ancestry TEXT NOT NULL,
    meter TEXT NOT NULL,
    gpu TEXT NOT NULL,
    owner TEXT NOT NULL,
    name TEXT NOT NULL,
    tags TEXT NOT NULL,
    milli INTEGER NOT NULL,
    PRIMARY KEY(hour, project, owner, meter, gpu, tags, used)
);
CREATE TABLE IF NOT EXISTS usage_intervals (
    attempt TEXT PRIMARY KEY,
    node TEXT NOT NULL,
    closed INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS usage_intervals_node ON usage_intervals(node);
CREATE TABLE IF NOT EXISTS prices (
    project TEXT NOT NULL,
    item TEXT NOT NULL,
    from_hour INTEGER NOT NULL,
    price TEXT,
    PRIMARY KEY(project, item, from_hour)
);
CREATE TABLE IF NOT EXISTS budget_marks (
    project TEXT NOT NULL,
    budget TEXT NOT NULL,
    period INTEGER NOT NULL,
    percent INTEGER NOT NULL,
    PRIMARY KEY(project, budget)
);
CREATE TABLE IF NOT EXISTS usage_clock (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    sampled_at INTEGER NOT NULL
);
-- Has a row from a restore or a rebuild until somebody accepts its state.
CREATE TABLE IF NOT EXISTS restore_hold (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    since INTEGER NOT NULL
);
