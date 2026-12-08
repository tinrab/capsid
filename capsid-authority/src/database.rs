use std::path::{Path, PathBuf};

// The replicated databases a controller keeps, named in the log and in each
// proposed change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Database {
    Controller,

    Registry,
}

impl Database {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Controller => "controller",
            Self::Registry => "registry",
        }
    }

    pub(crate) fn schema(self) -> &'static str {
        match self {
            Self::Controller => CONTROLLER,
            Self::Registry => REGISTRY,
        }
    }

    pub(crate) fn path(self, controller: &Path) -> PathBuf {
        match self {
            Self::Controller => controller.to_owned(),
            Self::Registry => registry_path(controller),
        }
    }
}

pub fn registry_path(controller: &Path) -> PathBuf {
    let mut name = controller.as_os_str().to_os_string();
    name.push(".registry");
    PathBuf::from(name)
}

pub(crate) const CONTROLLER: &str = "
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
        removed_at INTEGER,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS instances_removed ON instances(removed_at) WHERE removed_at IS NOT NULL;
    CREATE INDEX IF NOT EXISTS instances_project ON instances(project);
    CREATE INDEX IF NOT EXISTS instances_attempt ON instances(attempt);
    CREATE INDEX IF NOT EXISTS instances_worker ON instances(worker, state);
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
        created INTEGER NOT NULL,
        record TEXT NOT NULL,
        PRIMARY KEY(kind, request)
    );
    CREATE INDEX IF NOT EXISTS requests_created ON requests(created);
    CREATE INDEX IF NOT EXISTS requests_project ON requests(kind, project, created);
    CREATE TABLE IF NOT EXISTS run_intents (
        request TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT,
        record TEXT NOT NULL,
        removed_at INTEGER,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS run_intents_removed ON run_intents(removed_at) WHERE removed_at IS NOT NULL;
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
        removed_at INTEGER,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS volumes_removed ON volumes(removed_at) WHERE removed_at IS NOT NULL;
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
        removed_at INTEGER,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS workloads_removed ON workloads(removed_at) WHERE removed_at IS NOT NULL;
    CREATE INDEX IF NOT EXISTS workloads_project ON workloads(project);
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
    CREATE INDEX IF NOT EXISTS private_networks_project ON private_networks(project);
    CREATE TABLE IF NOT EXISTS private_service_addresses (
        number INTEGER PRIMARY KEY,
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
        removed_at INTEGER,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS checkpoints_removed ON checkpoints(removed_at) WHERE removed_at IS NOT NULL;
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
        removed_at INTEGER,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS templates_removed ON templates(removed_at) WHERE removed_at IS NOT NULL;
    CREATE INDEX IF NOT EXISTS templates_project ON templates(project);
    CREATE INDEX IF NOT EXISTS templates_source ON templates(instance, state);
    CREATE INDEX IF NOT EXISTS templates_state ON templates(state);
    CREATE TABLE IF NOT EXISTS sandbox_pools (
        id TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT,
        template TEXT NOT NULL,
        record TEXT NOT NULL,
        removed_at INTEGER,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS sandbox_pools_removed ON sandbox_pools(removed_at) WHERE removed_at IS NOT NULL;
    CREATE INDEX IF NOT EXISTS sandbox_pools_project ON sandbox_pools(project);
    CREATE INDEX IF NOT EXISTS sandbox_pools_template ON sandbox_pools(template);
    CREATE TABLE IF NOT EXISTS durable_classes (
        id TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT,
        template TEXT NOT NULL,
        state TEXT NOT NULL,
        record TEXT NOT NULL,
        removed_at INTEGER,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS durable_classes_removed ON durable_classes(removed_at) WHERE removed_at IS NOT NULL;
    CREATE INDEX IF NOT EXISTS durable_classes_project ON durable_classes(project);
    CREATE INDEX IF NOT EXISTS durable_classes_template ON durable_classes(template);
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
    CREATE INDEX IF NOT EXISTS scripts_project ON scripts(project);
    CREATE TABLE IF NOT EXISTS script_versions (
        script TEXT NOT NULL REFERENCES scripts(id),
        id TEXT NOT NULL,
        number INTEGER NOT NULL,
        state TEXT NOT NULL,
        record TEXT NOT NULL,
        modules TEXT NOT NULL,
        PRIMARY KEY (script, id),
        UNIQUE(script, number)
    );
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
        removed_at INTEGER,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS job_groups_removed ON job_groups(removed_at) WHERE removed_at IS NOT NULL;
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
        removed_at INTEGER,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS workspaces_removed ON workspaces(removed_at) WHERE removed_at IS NOT NULL;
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
        until INTEGER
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
        generation INTEGER NOT NULL CHECK(generation > 0),
        envelope BLOB NOT NULL,
        PRIMARY KEY(secret, revision)
    );
    CREATE TABLE IF NOT EXISTS issuers (
        id TEXT PRIMARY KEY,
        project TEXT NOT NULL,
        name TEXT NOT NULL,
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
        removed_at INTEGER,
        UNIQUE(project, name)
    );
    CREATE INDEX IF NOT EXISTS ledgers_removed ON ledgers(removed_at) WHERE removed_at IS NOT NULL;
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
    CREATE TABLE IF NOT EXISTS events (
        sequence INTEGER PRIMARY KEY,
        at INTEGER NOT NULL,
        project TEXT NOT NULL,
        kind TEXT NOT NULL,
        object TEXT NOT NULL,
        name TEXT,
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS events_at ON events(at);
    CREATE INDEX IF NOT EXISTS events_project ON events(project, sequence);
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
    CREATE TABLE IF NOT EXISTS script_meter_reports (
        attempt TEXT PRIMARY KEY,
        sequence INTEGER NOT NULL,
        reported_at INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS usage_buckets (
        hour INTEGER NOT NULL,
        project TEXT NOT NULL,
        meter TEXT NOT NULL,
        resource TEXT NOT NULL,
        name TEXT NOT NULL,
        milli INTEGER NOT NULL,
        PRIMARY KEY(hour, project, meter, resource)
    );
    CREATE INDEX IF NOT EXISTS usage_buckets_project ON usage_buckets(project, meter, hour);
    CREATE TABLE IF NOT EXISTS usage_clock (
        id INTEGER PRIMARY KEY CHECK(id = 1),
        sampled_at INTEGER NOT NULL
    );";

pub(crate) const REGISTRY: &str = "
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
