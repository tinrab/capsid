use std::{path::Path, time::Duration};

use capsid_host::{FileKind, file_kind};
use capsid_model::versions;
use rusqlite::{Connection, OpenFlags};

use crate::{Result, StoreError, sql::Transactions};

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

const CONTROLLER: &str = "
    CREATE TABLE IF NOT EXISTS controller_history (
        id INTEGER PRIMARY KEY CHECK(id = 1),
        epoch TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS instances (
        id TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT,
        creation_request TEXT UNIQUE NOT NULL,
        worker TEXT,
        attempt TEXT NOT NULL,
        state TEXT NOT NULL,
        record TEXT NOT NULL,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS instances_project ON instances(project);
    CREATE INDEX IF NOT EXISTS instances_attempt ON instances(attempt);
    CREATE INDEX IF NOT EXISTS instances_worker ON instances(worker, state);
    CREATE TABLE IF NOT EXISTS operations (
        id TEXT PRIMARY KEY,
        request TEXT UNIQUE NOT NULL,
        instance TEXT NOT NULL,
        state TEXT NOT NULL,
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS operations_instance ON operations(instance, state);
    CREATE TABLE IF NOT EXISTS requests (
        kind TEXT NOT NULL,
        request TEXT NOT NULL,
        project TEXT,
        record TEXT NOT NULL,
        PRIMARY KEY(kind, request)
    );
    CREATE TABLE IF NOT EXISTS run_intents (
        request TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT,
        record TEXT NOT NULL,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS run_intents_project ON run_intents(project);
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
        worker TEXT,
        state TEXT NOT NULL,
        record TEXT NOT NULL,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS volumes_project ON volumes(project);
    CREATE INDEX IF NOT EXISTS volumes_worker ON volumes(worker, state);
    CREATE TABLE IF NOT EXISTS volume_backups (
        id TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT,
        volume TEXT NOT NULL,
        state TEXT NOT NULL,
        record TEXT NOT NULL,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS volume_backups_project ON volume_backups(project);
    CREATE INDEX IF NOT EXISTS volume_backups_volume ON volume_backups(volume, state);
    CREATE TABLE IF NOT EXISTS completion_logs (
        instance TEXT PRIMARY KEY REFERENCES instances(id),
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
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS workloads_project ON workloads(project);
    CREATE TABLE IF NOT EXISTS workload_revisions (
        id TEXT PRIMARY KEY,
        workload TEXT NOT NULL REFERENCES workloads(id),
        record TEXT NOT NULL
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
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS private_networks_project ON private_networks(project);
    CREATE TABLE IF NOT EXISTS private_service_addresses (
        number INTEGER PRIMARY KEY AUTOINCREMENT,
        service TEXT NOT NULL UNIQUE
    );
    CREATE TABLE IF NOT EXISTS execution_channels (node TEXT PRIMARY KEY, record TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS execution_assignments (
        instance TEXT PRIMARY KEY,
        record TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS remote_attempt_logs (
        attempt TEXT PRIMARY KEY,
        instance TEXT NOT NULL REFERENCES instances(id),
        application TEXT NOT NULL,
        serial TEXT NOT NULL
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
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS checkpoints_project ON checkpoints(project);
    CREATE INDEX IF NOT EXISTS checkpoints_instance ON checkpoints(instance, state);
    CREATE INDEX IF NOT EXISTS checkpoints_state ON checkpoints(state);
    CREATE TABLE IF NOT EXISTS relocations (
        id TEXT PRIMARY KEY,
        request TEXT UNIQUE NOT NULL,
        instance TEXT NOT NULL REFERENCES instances(id),
        state TEXT NOT NULL,
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS relocations_instance ON relocations(instance, state);
    CREATE TABLE IF NOT EXISTS templates (
        id TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT,
        instance TEXT NOT NULL REFERENCES instances(id),
        state TEXT NOT NULL,
        record TEXT NOT NULL,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS templates_project ON templates(project);
    CREATE INDEX IF NOT EXISTS templates_source ON templates(instance, state);
    CREATE INDEX IF NOT EXISTS templates_state ON templates(state);
    CREATE TABLE IF NOT EXISTS sandbox_pools (
        id TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT,
        template TEXT NOT NULL,
        record TEXT NOT NULL,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS sandbox_pools_project ON sandbox_pools(project);
    CREATE INDEX IF NOT EXISTS sandbox_pools_template ON sandbox_pools(template);
    CREATE TABLE IF NOT EXISTS pool_members (
        request TEXT PRIMARY KEY,
        pool TEXT NOT NULL REFERENCES sandbox_pools(id),
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS pool_members_owner ON pool_members(pool);
    CREATE TABLE IF NOT EXISTS pool_claims (
        request TEXT PRIMARY KEY,
        id TEXT UNIQUE NOT NULL,
        pool TEXT NOT NULL REFERENCES sandbox_pools(id),
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS pool_claims_owner ON pool_claims(pool);
    CREATE TABLE IF NOT EXISTS autoscale_policies (
        workload TEXT PRIMARY KEY REFERENCES workloads(id),
        record TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS autoscale_queues (
        workload TEXT PRIMARY KEY REFERENCES workloads(id),
        record TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS node_policies (node TEXT PRIMARY KEY, record TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS worker_losses (node TEXT PRIMARY KEY, record TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS lost_workers (node TEXT PRIMARY KEY, record TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS job_groups (
        id TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT,
        record TEXT NOT NULL,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS job_groups_project ON job_groups(project);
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
    CREATE INDEX IF NOT EXISTS job_group_queue ON job_group_members(group_id, queue_order);
    CREATE TABLE IF NOT EXISTS workspaces (
        id TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT,
        storage TEXT NOT NULL REFERENCES instances(id),
        volume TEXT NOT NULL,
        state TEXT NOT NULL,
        record TEXT NOT NULL,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS workspaces_project ON workspaces(project);
    CREATE INDEX IF NOT EXISTS workspace_storage ON workspaces(storage);
    CREATE INDEX IF NOT EXISTS workspace_volume ON workspaces(volume) WHERE state <> 'removed';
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
    CREATE INDEX IF NOT EXISTS workspace_attachment_workspace ON workspace_attachments(workspace);
    CREATE INDEX IF NOT EXISTS workspace_attachment_instance ON workspace_attachments(instance);
    CREATE INDEX IF NOT EXISTS workspace_attachment_attempt ON workspace_attachments(attempt);
    CREATE INDEX IF NOT EXISTS workspace_attachment_storage_attempt
        ON workspace_attachments(storage_attempt);
    CREATE INDEX IF NOT EXISTS workspace_attachment_reconciling ON workspace_attachments(reconciling)
        WHERE reconciling;
    CREATE TABLE IF NOT EXISTS workspace_storage_uids (
        volume TEXT PRIMARY KEY REFERENCES volumes(id),
        storage TEXT NOT NULL REFERENCES instances(id),
        next_uid INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS managed_secret_key (
        id INTEGER PRIMARY KEY CHECK(id = 1),
        envelope BLOB NOT NULL
    );
    CREATE TABLE IF NOT EXISTS managed_secrets (
        id TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT NOT NULL,
        revision INTEGER NOT NULL CHECK(revision > 0),
        UNIQUE(project, name)
    );
    CREATE TABLE IF NOT EXISTS managed_secret_revisions (
        secret TEXT NOT NULL REFERENCES managed_secrets(id),
        revision INTEGER NOT NULL CHECK(revision > 0),
        envelope BLOB NOT NULL,
        PRIMARY KEY(secret, revision)
    );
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
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS egress_catalog_project ON egress_catalog(project);
    CREATE TABLE IF NOT EXISTS egress_revisions (
        id TEXT NOT NULL REFERENCES egress_catalog(id),
        revision INTEGER NOT NULL CHECK(revision > 0),
        record TEXT NOT NULL,
        PRIMARY KEY(id, revision)
    );
    CREATE TABLE IF NOT EXISTS egress_grants (
        id TEXT PRIMARY KEY,
        instance TEXT NOT NULL REFERENCES instances(id),
        attempt TEXT NOT NULL UNIQUE,
        record TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS egress_operations (
        id TEXT PRIMARY KEY,
        grant_id TEXT NOT NULL REFERENCES egress_grants(id),
        state TEXT NOT NULL,
        outcome TEXT,
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS egress_operations_grant_id ON egress_operations(grant_id, id);
    CREATE INDEX IF NOT EXISTS egress_operations_state ON egress_operations(grant_id, state, id);
    CREATE INDEX IF NOT EXISTS egress_operations_outcome ON egress_operations(grant_id, outcome, id);
    CREATE TABLE IF NOT EXISTS egress_terminated (
        attempt TEXT PRIMARY KEY,
        instance TEXT NOT NULL REFERENCES instances(id),
        record TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS ledgers (
        id TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT,
        record TEXT NOT NULL,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS ledgers_project ON ledgers(project);
    CREATE TABLE IF NOT EXISTS ledger_entries (
        ledger TEXT NOT NULL REFERENCES ledgers(id),
        position INTEGER NOT NULL,
        bytes INTEGER NOT NULL,
        record TEXT NOT NULL,
        PRIMARY KEY(ledger, position)
    );
    CREATE TABLE IF NOT EXISTS ledger_snapshots (
        ledger TEXT PRIMARY KEY REFERENCES ledgers(id),
        record TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS publication_routes (workload TEXT PRIMARY KEY, record TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS guest_children (
        workload TEXT PRIMARY KEY,
        parent TEXT NOT NULL,
        name TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS guest_children_parent ON guest_children(parent);
    CREATE TABLE IF NOT EXISTS prepared_images (
        project TEXT NOT NULL,
        image TEXT NOT NULL,
        PRIMARY KEY(project, image)
    );
    CREATE TABLE IF NOT EXISTS activity (
        sequence INTEGER PRIMARY KEY,
        at INTEGER NOT NULL,
        project TEXT,
        principal TEXT NOT NULL,
        token TEXT,
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS activity_at ON activity(at);
    CREATE INDEX IF NOT EXISTS activity_project ON activity(project, sequence);
    CREATE TABLE IF NOT EXISTS projects (
        id TEXT PRIMARY KEY,
        name TEXT UNIQUE NOT NULL,
        record TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS api_tokens (
        id TEXT PRIMARY KEY,
        project TEXT,
        name TEXT NOT NULL,
        secret_sha256 TEXT NOT NULL,
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS api_tokens_project ON api_tokens(project);";

const REGISTRY: &str = "
    CREATE TABLE IF NOT EXISTS identity (
        id INTEGER PRIMARY KEY CHECK(id = 1),
        cluster TEXT NOT NULL,
        ca TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS tokens (
        hash TEXT PRIMARY KEY,
        role TEXT NOT NULL,
        expires INTEGER NOT NULL,
        node TEXT,
        csr_hash TEXT,
        certificate TEXT
    );
    CREATE TABLE IF NOT EXISTS nodes (
        id TEXT PRIMARY KEY,
        role TEXT NOT NULL,
        revoked INTEGER NOT NULL DEFAULT 0,
        forgotten INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS certificates (
        hash TEXT PRIMARY KEY,
        node TEXT NOT NULL,
        receipt TEXT UNIQUE NOT NULL,
        csr_hash TEXT NOT NULL,
        expires INTEGER NOT NULL,
        record TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS controller_epoch (
        id INTEGER PRIMARY KEY CHECK(id = 1),
        generation INTEGER NOT NULL CHECK(generation >= 0)
    );
    CREATE TABLE IF NOT EXISTS worker_sessions (node TEXT PRIMARY KEY, record TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS credential_recoveries (
        request TEXT PRIMARY KEY,
        node TEXT NOT NULL,
        csr_hash TEXT NOT NULL,
        record TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS proxy_routes (
        node TEXT PRIMARY KEY,
        workload TEXT NOT NULL,
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS proxy_route_workload ON proxy_routes(workload);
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
        hash TEXT NOT NULL,
        expires INTEGER NOT NULL,
        record TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS retired_peer_keys (peer TEXT PRIMARY KEY, node TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS controllers (
        member INTEGER PRIMARY KEY CHECK(member > 0),
        node TEXT UNIQUE NOT NULL,
        address TEXT NOT NULL,
        api TEXT,
        join_token TEXT UNIQUE
    );";

const WORKER: &str = "
    CREATE TABLE IF NOT EXISTS attempts (id TEXT PRIMARY KEY, record TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS controller_authority (
        id INTEGER PRIMARY KEY CHECK(id = 1),
        epoch TEXT
    );
    INSERT OR IGNORE INTO controller_authority (id, epoch) VALUES (1, NULL);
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
    CREATE TABLE IF NOT EXISTS execution_outbox (instance TEXT PRIMARY KEY, record TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS execution_retired_attempts (
        attempt TEXT PRIMARY KEY,
        instance TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS execution_management (
        id TEXT PRIMARY KEY,
        instance TEXT NOT NULL,
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS execution_management_instance ON execution_management(instance);
    CREATE TABLE IF NOT EXISTS volume_head (id INTEGER PRIMARY KEY CHECK(id = 1), record TEXT);
    INSERT OR IGNORE INTO volume_head (id, record) VALUES (1, NULL);
    CREATE TABLE IF NOT EXISTS worker_volumes (id TEXT PRIMARY KEY, record TEXT NOT NULL);";

const PULLS: &str = "
    CREATE TABLE IF NOT EXISTS pulls (request TEXT PRIMARY KEY, record TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS registry_names (
        project TEXT NOT NULL,
        name TEXT NOT NULL,
        request TEXT NOT NULL REFERENCES pulls(request),
        PRIMARY KEY(project, name)
    );";

const PRUNES: &str = "
    CREATE TABLE IF NOT EXISTS prunes (request TEXT PRIMARY KEY, record TEXT NOT NULL, plan TEXT);";

const IMAGES: &str = "
    CREATE TABLE IF NOT EXISTS preparations (
        id TEXT PRIMARY KEY,
        cache_key TEXT NOT NULL,
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS preparation_cache ON preparations(cache_key);
    CREATE TABLE IF NOT EXISTS imports (
        request TEXT PRIMARY KEY,
        spec TEXT NOT NULL,
        preparation TEXT NOT NULL REFERENCES preparations(id)
    );
    CREATE TABLE IF NOT EXISTS image_names (
        project TEXT NOT NULL,
        name TEXT NOT NULL,
        runtime TEXT NOT NULL,
        preparation TEXT NOT NULL REFERENCES preparations(id),
        shared INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(project, name, runtime)
    );
    CREATE INDEX IF NOT EXISTS image_names_preparation ON image_names(preparation);";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Database {
    Controller,
    Registry,
    Worker,
    Pulls,
    Prunes,
    Images,
}

impl Database {
    fn schema(self) -> &'static str {
        match self {
            Self::Controller => CONTROLLER,
            Self::Registry => REGISTRY,
            Self::Worker => WORKER,
            Self::Pulls => PULLS,
            Self::Prunes => PRUNES,
            Self::Images => IMAGES,
        }
    }
}

pub fn connect(path: &Path) -> Result<Connection> {
    let connection = Connection::open(path)?;
    connection.busy_timeout(BUSY_TIMEOUT)?;
    connection.pragma_update(None, "journal_mode", "WAL")?;
    connection.pragma_update(None, "synchronous", "FULL")?;
    connection.pragma_update(None, "foreign_keys", true)?;
    let version = version(&connection)?;
    if version != 0 && version != versions::STORE_SCHEMA {
        return Err(StoreError::conflict(format!(
            "unsupported database schema {version}"
        )));
    }
    Ok(connection)
}

pub fn version(connection: &Connection) -> Result<u32> {
    Ok(connection.pragma_query_value(None, "user_version", |row| row.get(0))?)
}

pub fn create(connection: &Connection, database: Database) -> Result<()> {
    connection.execute_batch(database.schema())?;
    connection.pragma_update(None, "user_version", versions::STORE_SCHEMA)?;
    Ok(())
}

pub fn open(path: &Path, database: Database) -> Result<Connection> {
    let mut connection = connect(path)?;
    let tx = connection.write()?;
    create(&tx, database)?;
    tx.commit()?;
    Ok(connection)
}

// Opens a database read-only for inspection while its owner is stopped. A
// missing file, or one that was never initialized, holds no records.
pub fn open_read_only(path: &Path) -> Result<Option<Connection>> {
    match file_kind(path)? {
        FileKind::Missing => return Ok(None),
        FileKind::Regular => {}
        FileKind::Other => {
            return Err(StoreError::corrupt(format!(
                "database is not a regular file: {}",
                path.display()
            )));
        }
    }

    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    match version(&connection)? {
        0 => Ok(None),
        versions::STORE_SCHEMA => Ok(Some(connection)),
        version => Err(StoreError::conflict(format!(
            "unsupported database schema {version}: {}",
            path.display()
        ))),
    }
}
