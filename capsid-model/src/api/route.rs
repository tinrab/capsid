use std::fmt::Display;

use crate::EgressSelector;

// Each route is written once: the axum router mounts the pattern constant,
// clients build an item's path with the function of the same name, and `ALL`
// lists every pattern.
macro_rules! routes {
    (
        paths { $($path:ident = $path_pattern:literal;)* }
        items { $($pattern:ident, $builder:ident = $item_pattern:literal ($($arg:ident),+);)* }
    ) => {
        $(pub const $path: &str = $path_pattern;)*

        $(
            pub const $pattern: &str = $item_pattern;

            pub fn $builder($($arg: impl Display),+) -> String {
                format!($item_pattern, $($arg = $arg),+)
            }
        )*

        pub const ALL: &[&str] = &[$($path,)* $($pattern,)*];
    };
}

// Served on the socket of a worker's egress authority, not by the API.
pub const EGRESS_LOCAL: &str = "/v1/egress/local";

pub const EGRESS_CREDENTIAL: &str = "/v1/egress/credential";

// Collection prefixes that clients match paths against; no route mounts them.
pub const ARTIFACTS: &str = "/v1/artifacts";

pub const IMAGE_ARCHIVES: &str = "/v1/image-archives";

routes! {
    paths {
        HEALTH = "/v1/health";
        INSTANCES = "/v1/instances";
        RUNS = "/v1/runs";
        VOLUMES = "/v1/volumes";
        BACKUPS = "/v1/backups";
        NETWORKS = "/v1/networks";
        IMAGE_CATALOG = "/v1/image-catalog";
        IMAGE = "/v1/image-catalog/{*name}";
        IMAGE_SHARES = "/v1/image-shares";
        IMAGE_PULLS = "/v1/image-pulls";
        IMAGE_IMPORTS = "/v1/image-imports";
        IMAGE_ARCHIVE = "/v1/image-archives/{*name}";
        IMAGE_PUSHES = "/v1/image-pushes";
        BUILD_IMAGES = "/v1/build-images";
        NIX_LAYERS = "/v1/nix-layers";
        BUNDLES = "/v1/bundles";
        BUNDLE_PUSHES = "/v1/bundle-pushes";
        BUNDLE_PULLS = "/v1/bundle-pulls";
        SCRIPT_PUSHES = "/v1/script-pushes";
        SCRIPT_PULLS = "/v1/script-pulls";
        CACHE = "/v1/cache";
        CACHE_PRUNES = "/v1/cache/prunes";
        CHECKPOINTS = "/v1/checkpoints";
        RELOCATIONS = "/v1/relocations";
        PENDING = "/v1/pending";
        TOP = "/v1/top";
        POOLS = "/v1/pools";
        FUNCTIONS = "/v1/functions";
        DURABLE_CLASSES = "/v1/durable-classes";
        SCRIPTS = "/v1/scripts";
        SCRIPT_HOST = "/v1/script-host";
        WORKLOADS = "/v1/workloads";

        // What a deploy would do. Kept apart from `/v1/workloads/{name}` so a
        // workload named "plan" stays reachable.
        WORKLOAD_PLANS = "/v1/workload-plans";
        JOB_GROUPS = "/v1/job-groups";
        WORKSPACES = "/v1/workspaces";
        SECRETS = "/v1/secrets";
        ISSUERS = "/v1/issuers";
        KMS_KEYS = "/v1/kms";
        AUTHORITIES = "/v1/ca";
        ROUTES = "/v1/routes";
        ROUTE_PASSES = "/v1/route-passes";
        CERTIFICATES = "/v1/certificates";
        ACME_ACCOUNT = "/v1/certificates/acme";
        ACME_ACCOUNT_REMOVE = "/v1/certificates/acme/remove";
        API_KEYS = "/v1/api-keys";
        HOOKS = "/v1/hooks";
        KINDS = "/v1/kinds";
        LOG_SINK = "/v1/log-sink";
        REGISTRY_LOGINS = "/v1/registry-logins";
        REGISTRY_LOGOUT = "/v1/registry-logins/remove";
        LEDGERS = "/v1/ledgers";
        FAULTS = "/v1/faults";
        BUCKETS = "/v1/buckets";
        DATASETS = "/v1/datasets";
        EGRESS = "/v1/egress";
        EGRESS_REMOVE = "/v1/egress/remove";
        CLUSTER = "/v1/cluster";
        CLUSTER_CONTROLLERS = "/v1/cluster/controllers";
        CLUSTER_NETWORKING = "/v1/cluster/networking";
        CLUSTER_PEERS = "/v1/cluster/peers";
        CLUSTER_PEER_REPLACE = "/v1/cluster/peers/replace";
        CLUSTER_RELAYS = "/v1/cluster/relays";
        CLUSTER_SSH_HOST_KEY = "/v1/cluster/ssh-host-key";
        CLUSTER_NODES = "/v1/cluster/nodes";
        CLUSTER_GPUS = "/v1/cluster/gpus";
        CLUSTER_EDGES = "/v1/cluster/edges";
        CLUSTER_ADDRESSES = "/v1/cluster/addresses";
        CLUSTER_SNAPSHOTS = "/v1/cluster/snapshots";
        CLUSTER_TOKENS = "/v1/cluster/tokens";
        CLUSTER_RECOVER = "/v1/cluster/recover";
        KEYRING = "/v1/cluster/keyring";
        KEYRING_INIT = "/v1/cluster/keyring/init";
        KEYRING_UNSEAL = "/v1/cluster/keyring/unseal";
        KEYRING_ROTATE = "/v1/cluster/keyring/rotate";
        KEYRING_SEALS = "/v1/cluster/keyring/seals";
        IDENTITY = "/v1/identity";
        IDENTITY_SETTINGS = "/v1/identity/settings";
        IDENTITY_ROTATE = "/v1/identity/rotate";

        // Served without a credential, for verifiers outside Capsid.
        IDENTITY_DISCOVERY = "/.well-known/openid-configuration";
        IDENTITY_JWKS = "/.well-known/jwks.json";
        PROJECTS = "/v1/projects";
        TOKENS = "/v1/tokens";
        WHOAMI = "/v1/whoami";
        OIDC_PROVIDERS = "/v1/oidc-providers";
        SIGN_IN = "/v1/sign-in";
        SESSIONS = "/v1/sessions";
        // OAuth at the route to the API: the metadata of RFC 8414 and RFC
        // 9728, the steps of a sign-in in a browser, and the client's
        // endpoints.
        OAUTH_SERVER_METADATA = "/.well-known/oauth-authorization-server";
        OAUTH_RESOURCE_METADATA = "/.well-known/oauth-protected-resource";
        OAUTH_RESOURCE_PATH_METADATA = "/.well-known/oauth-protected-resource/{*path}";
        OAUTH_AUTHORIZE = "/oauth/authorize";
        OAUTH_PROVIDER = "/oauth/provider";
        OAUTH_CALLBACK = "/oauth/callback";
        OAUTH_CONSENT = "/oauth/consent";
        OAUTH_TOKEN = "/oauth/token";
        OAUTH_REVOKE = "/oauth/revoke";
        OAUTH_REGISTER = "/oauth/register";
        // MCP over streamable HTTP, acting in the caller's project or in
        // the one MCP_PROJECT names.
        MCP = "/v1/mcp";
        CURRENT_SESSION_SSH_CERTIFICATE = "/v1/sessions/current/ssh-certificate";
        ACCESS = "/v1/access";
        ACCESS_REVOKE = "/v1/access/revoke";
        ROLES = "/v1/roles";
        PROFILES = "/v1/profiles";

        // The selected project's restriction.
        RESTRICTION = "/v1/restriction";
        USAGE = "/v1/usage";
        PRICES = "/v1/prices";
        USAGE_EXPORT = "/v1/usage/export";
        METRICS = "/v1/metrics";
        PROJECT_METRICS = "/v1/project-metrics";
        ACTIVITY = "/v1/activity";
        EVENTS = "/v1/events";
    }

    items {
        PROJECT, project = "/v1/projects/{target}" (target);
        MCP_PROJECT, mcp_project = "/v1/mcp/{project}" (project);
        PROJECT_REMOVE, project_remove = "/v1/projects/{target}/remove" (target);
        PROJECT_SUSPEND, project_suspend = "/v1/projects/{target}/suspend" (target);
        PROJECT_RESUME, project_resume = "/v1/projects/{target}/resume" (target);
        PROJECT_ROTATE_KEY, project_rotate_key = "/v1/projects/{target}/rotate-key" (target);
        TOKEN, token = "/v1/tokens/{target}" (target);
        TOKEN_REVOKE, token_revoke = "/v1/tokens/{target}/revoke" (target);
        ROLE, role = "/v1/roles/{name}" (name);
        ROLE_REMOVE, role_remove = "/v1/roles/{name}/remove" (name);
        PROFILE, profile = "/v1/profiles/{name}" (name);
        PROFILE_REMOVE, profile_remove = "/v1/profiles/{name}/remove" (name);

        RUN, run = "/v1/runs/{id}" (id);
        RUN_CANCEL, run_cancel = "/v1/runs/{id}/cancel" (id);
        OPERATION, operation = "/v1/operations/{id}" (id);

        INSTANCE, instance = "/v1/instances/{target}" (target);
        INSTANCE_STOP, instance_stop = "/v1/instances/{target}/stop" (target);
        INSTANCE_START, instance_start = "/v1/instances/{target}/start" (target);
        INSTANCE_SLEEP, instance_sleep = "/v1/instances/{target}/sleep" (target);
        INSTANCE_WAKE, instance_wake = "/v1/instances/{target}/wake" (target);
        INSTANCE_REMOVE, instance_remove = "/v1/instances/{target}/remove" (target);
        INSTANCE_MOVE, instance_move = "/v1/instances/{target}/move" (target);
        INSTANCE_ATTEMPTS, instance_attempts = "/v1/instances/{target}/attempts" (target);
        INSTANCE_ATTEMPT, instance_attempt = "/v1/instances/{target}/attempts/{attempt}" (target, attempt);
        INSTANCE_EXEC, instance_exec = "/v1/instances/{target}/exec" (target);
        INSTANCE_EXEC_STATUS, instance_exec_status = "/v1/instances/{target}/exec/{id}" (target, id);
        INSTANCE_EXEC_SESSIONS, instance_exec_sessions = "/v1/instances/{target}/exec-sessions" (target);
        INSTANCE_EXEC_SESSION_ATTACH, instance_exec_session_attach = "/v1/instances/{target}/exec-sessions/{id}/attach" (target, id);
        INSTANCE_FILES, instance_files = "/v1/instances/{target}/files" (target);
        INSTANCE_FS, instance_fs = "/v1/instances/{target}/fs" (target);
        INSTANCE_TCP, instance_tcp = "/v1/instances/{target}/tcp/{port}" (target, port);
        INSTANCE_LOGS, instance_logs = "/v1/instances/{target}/logs" (target);
        INSTANCE_RESULT, instance_result = "/v1/instances/{target}/result" (target);
        INSTANCE_EGRESS, instance_egress = "/v1/instances/{target}/egress" (target);
        INSTANCE_CREDENTIALS, instance_credentials = "/v1/instances/{target}/credentials" (target);
        INSTANCE_COMMIT, instance_commit = "/v1/instances/{target}/commit" (target);

        VOLUME, volume = "/v1/volumes/{target}" (target);
        VOLUME_REMOVE, volume_remove = "/v1/volumes/{target}/remove" (target);
        VOLUME_MOVE, volume_move = "/v1/volumes/{target}/move" (target);
        VOLUME_BACKUPS, volume_backups = "/v1/volumes/{target}/backups" (target);
        VOLUME_RESTORE, volume_restore = "/v1/volumes/{target}/restore" (target);
        VOLUME_BACKUP_POLICY, volume_backup_policy = "/v1/volumes/{target}/backup-policy" (target);
        BACKUP, backup = "/v1/backups/{target}" (target);
        BACKUP_REMOVE, backup_remove = "/v1/backups/{target}/remove" (target);

        NETWORK, network = "/v1/networks/{target}" (target);
        NETWORK_STATUS, network_status = "/v1/networks/{target}/status" (target);
        NETWORK_REMOVE, network_remove = "/v1/networks/{target}/remove" (target);
        NETWORK_SHARE, network_share = "/v1/networks/{target}/share" (target);

        IMAGE_PULL, image_pull = "/v1/image-pulls/{id}" (id);
        IMAGE_PREPARATION, image_preparation = "/v1/image-preparations/{id}" (id);
        ARTIFACT, artifact = "/v1/artifacts/{id}" (id);
        BUNDLE, bundle = "/v1/bundles/{id}" (id);
        BUNDLE_REMOVE, bundle_remove = "/v1/bundles/{id}/remove" (id);
        CACHE_PRUNE, cache_prune = "/v1/cache/prunes/{id}" (id);
        TRANSFER_RELEASE, transfer_release = "/v1/transfers/{id}/release" (id);

        CHECKPOINT, checkpoint = "/v1/checkpoints/{target}" (target);
        CHECKPOINT_RESTORE, checkpoint_restore = "/v1/checkpoints/{target}/restore" (target);
        CHECKPOINT_FORK, checkpoint_fork = "/v1/checkpoints/{target}/fork" (target);
        CHECKPOINT_REMOVE, checkpoint_remove = "/v1/checkpoints/{target}/remove" (target);
        CHECKPOINT_EXPORT, checkpoint_export = "/v1/checkpoints/{target}/export" (target);
        CHECKPOINT_SHARE, checkpoint_share = "/v1/checkpoints/{target}/share" (target);

        RELOCATION, relocation = "/v1/relocations/{id}" (id);

        FUNCTION, function = "/v1/functions/{target}" (target);
        FUNCTION_RENEW, function_renew = "/v1/functions/{target}/renew" (target);
        FUNCTION_SCALE, function_scale = "/v1/functions/{target}/scale" (target);
        FUNCTION_ROLLBACK, function_rollback = "/v1/functions/{target}/rollback" (target);
        FUNCTION_REMOVE, function_remove = "/v1/functions/{target}/remove" (target);
        FUNCTION_CALLS, function_calls = "/v1/functions/{target}/calls" (target);
        FUNCTION_ANSWERS, function_answers = "/v1/functions/{target}/answers" (target);
        FUNCTION_STREAM, function_stream = "/v1/functions/{target}/stream" (target);
        FUNCTION_PARTS, function_parts = "/v1/functions/{target}/parts" (target);
        FUNCTION_RESULT, function_result = "/v1/functions/{target}/result" (target);
        FUNCTION_CANCEL, function_cancel = "/v1/functions/{target}/cancel" (target);
        FUNCTION_MESSAGES, function_messages = "/v1/functions/{target}/messages" (target);
        CALL, call = "/v1/calls/{target}" (target);
        POOL, pool = "/v1/pools/{target}" (target);
        POOL_MUTATE, pool_mutate = "/v1/pools/{target}/mutate" (target);
        POOL_CLAIM, pool_claim = "/v1/pools/{target}/claim" (target);
        CLAIM, claim = "/v1/pool-claims/{target}" (target);
        CLAIM_CANCEL, claim_cancel = "/v1/pool-claims/{target}/cancel" (target);
        CLAIM_RENEW, claim_renew = "/v1/pool-claims/{target}/renew" (target);
        CLAIM_RELEASE, claim_release = "/v1/pool-claims/{target}/release" (target);

        DURABLE_CLASS, durable_class = "/v1/durable-classes/{target}" (target);
        DURABLE_CLASS_UPDATE, durable_class_update = "/v1/durable-classes/{target}/update" (target);
        DURABLE_CLASS_REMOVE, durable_class_remove = "/v1/durable-classes/{target}/remove" (target);
        DURABLE_CLASS_SHARDS, durable_class_shards = "/v1/durable-classes/{target}/shards" (target);
        DURABLES, durables = "/v1/durable-classes/{target}/durables" (target);
        DURABLE, durable = "/v1/durable-classes/{target}/durables/{key}" (target, key);
        DURABLE_ACTIVATE, durable_activate = "/v1/durable-classes/{target}/durables/{key}/activate" (target, key);
        DURABLE_RESTART, durable_restart = "/v1/durable-classes/{target}/durables/{key}/restart" (target, key);
        DURABLE_REMOVE, durable_remove = "/v1/durable-classes/{target}/durables/{key}/remove" (target, key);
        DURABLE_FETCH, durable_fetch = "/v1/durable-classes/{target}/durables/{key}/fetch" (target, key);

        SCRIPT, script = "/v1/scripts/{target}" (target);
        SCRIPT_ROLLBACK, script_rollback = "/v1/scripts/{target}/rollback" (target);
        SCRIPT_REMOVE, script_remove = "/v1/scripts/{target}/remove" (target);

        WORKLOAD, workload = "/v1/workloads/{target}" (target);
        WORKLOAD_REVISIONS, workload_revisions = "/v1/workloads/{target}/revisions" (target);
        WORKLOAD_RUNS, workload_runs = "/v1/workloads/{target}/runs" (target);
        WORKLOAD_RUN, workload_run = "/v1/workloads/{target}/runs/{run}" (target, run);
        WORKLOAD_RETRY, workload_retry = "/v1/workloads/{target}/retry" (target);
        WORKLOAD_ROLLBACK, workload_rollback = "/v1/workloads/{target}/rollback" (target);
        WORKLOAD_PROMOTE, workload_promote = "/v1/workloads/{target}/promote" (target);
        WORKLOAD_TRAFFIC, workload_traffic = "/v1/workloads/{target}/traffic" (target);
        WORKLOAD_SCALE, workload_scale = "/v1/workloads/{target}/scale" (target);
        WORKLOAD_AUTOSCALE, workload_autoscale = "/v1/workloads/{target}/autoscale" (target);
        WORKLOAD_QUEUE, workload_queue = "/v1/workloads/{target}/autoscale/queue" (target);
        WORKLOAD_QUEUE_REPORT, workload_queue_report = "/v1/workloads/{target}/autoscale/queue/report" (target);
        WORKLOAD_REMOVE, workload_remove = "/v1/workloads/{target}/remove" (target);
        WORKLOAD_MOVE, workload_move = "/v1/workloads/{target}/move" (target);
        WORKLOAD_ACTION, workload_action = "/v1/workloads/{target}/actions/{action}" (target, action);
        WORKLOAD_ACTION_STATUS, workload_action_status = "/v1/workloads/{target}/actions/{action}/{id}" (target, action, id);

        JOB_GROUP, job_group = "/v1/job-groups/{target}" (target);
        JOB_GROUP_SUBMIT, job_group_submit = "/v1/job-groups/{target}/submit" (target);
        JOB_GROUP_CANCEL, job_group_cancel = "/v1/job-groups/{target}/cancel" (target);
        JOB_GROUP_REMOVE, job_group_remove = "/v1/job-groups/{target}/remove" (target);

        WORKSPACE, workspace = "/v1/workspaces/{target}" (target);
        WORKSPACE_ATTACH, workspace_attach = "/v1/workspaces/{target}/attach" (target);
        WORKSPACE_REMOVE, workspace_remove = "/v1/workspaces/{target}/remove" (target);
        WORKSPACE_ATTACHMENT, workspace_attachment = "/v1/workspace-attachments/{id}" (id);
        WORKSPACE_DETACH, workspace_detach = "/v1/workspace-attachments/{id}/detach" (id);

        SECRET, secret = "/v1/secrets/{name}" (name);
        SECRET_REMOVE, secret_remove = "/v1/secrets/{name}/remove" (name);
        SECRET_SHARE, secret_share = "/v1/secrets/{name}/share" (name);

        ISSUER, issuer = "/v1/issuers/{name}" (name);
        ISSUER_REMOVE, issuer_remove = "/v1/issuers/{name}/remove" (name);

        OIDC_PROVIDER, oidc_provider = "/v1/oidc-providers/{target}" (target);
        OIDC_PROVIDER_REMOVE, oidc_provider_remove = "/v1/oidc-providers/{target}/remove" (target);

        // `current` names the caller's own session.
        SESSION_REVOKE, session_revoke = "/v1/sessions/{target}/revoke" (target);

        KMS_KEY, kms_key = "/v1/kms/{target}" (target);
        KMS_KEY_ROTATE, kms_key_rotate = "/v1/kms/{target}/rotate" (target);
        KMS_KEY_REMOVE, kms_key_remove = "/v1/kms/{target}/remove" (target);
        KMS_KEY_USE, kms_key_use = "/v1/kms/{target}/use" (target);
        AUTHORITY, authority = "/v1/ca/{target}" (target);
        AUTHORITY_ROTATE, authority_rotate = "/v1/ca/{target}/rotate" (target);
        AUTHORITY_REMOVE, authority_remove = "/v1/ca/{target}/remove" (target);
        AUTHORITY_ISSUE, authority_issue = "/v1/ca/{target}/issue" (target);
        AUTHORITY_BUNDLE, authority_bundle = "/v1/ca/{target}/bundle" (target);
        AUTHORITY_SIGN, authority_sign = "/v1/ca/{target}/sign" (target);

        EDGE_ROUTE, edge_route = "/v1/routes/{name}" (name);
        EDGE_ROUTE_REMOVE, edge_route_remove = "/v1/routes/{name}/remove" (name);

        CERTIFICATE, certificate = "/v1/certificates/{host}" (host);

        API_KEY_REMOVE, api_key_remove = "/v1/api-keys/{name}/remove" (name);

        HOOK, hook = "/v1/hooks/{name}" (name);
        HOOK_REMOVE, hook_remove = "/v1/hooks/{name}/remove" (name);

        KIND, kind = "/v1/kinds/{name}" (name);
        KIND_REMOVE, kind_remove = "/v1/kinds/{name}/remove" (name);
        KIND_OBJECTS, kind_objects = "/v1/kinds/{kind}/objects" (kind);
        KIND_OBJECT, kind_object = "/v1/kinds/{kind}/objects/{name}" (kind, name);
        KIND_OBJECT_REMOVE, kind_object_remove = "/v1/kinds/{kind}/objects/{name}/remove" (kind, name);

        BUCKET, bucket = "/v1/buckets/{target}" (target);
        BUCKET_REMOVE, bucket_remove = "/v1/buckets/{target}/remove" (target);
        BUCKET_BLOBS, bucket_blobs = "/v1/buckets/{target}/blobs" (target);
        BUCKET_OBJECTS, bucket_objects = "/v1/buckets/{target}/objects" (target);
        BUCKET_COPY, bucket_copy = "/v1/buckets/{target}/copy" (target);
        BUCKET_LIST, bucket_list = "/v1/buckets/{target}/list" (target);
        BUCKET_HEAD, bucket_head = "/v1/buckets/{target}/head" (target);
        DATASET, dataset = "/v1/datasets/{target}" (target);
        DATASET_SHARE, dataset_share = "/v1/datasets/{target}/share" (target);
        DATASET_REMOVE, dataset_remove = "/v1/datasets/{target}/remove" (target);
        DATASET_MISSING, dataset_missing = "/v1/datasets/{target}/missing" (target);
        DATASET_FILES, dataset_files = "/v1/datasets/{target}/files" (target);
        DATASET_VERSIONS, dataset_versions = "/v1/datasets/{target}/versions" (target);

        FAULT, fault = "/v1/faults/{target}" (target);
        FAULT_REMOVE, fault_remove = "/v1/faults/{target}/remove" (target);
        LEDGER, ledger = "/v1/ledgers/{target}" (target);
        LEDGER_REMOVE, ledger_remove = "/v1/ledgers/{target}/remove" (target);
        LEDGER_ENTRIES, ledger_entries = "/v1/ledgers/{target}/entries" (target);
        LEDGER_TAIL, ledger_tail = "/v1/ledgers/{target}/tail" (target);
        LEDGER_CLAIM, ledger_claim = "/v1/ledgers/{target}/claim" (target);
        LEDGER_RELEASE, ledger_release = "/v1/ledgers/{target}/release" (target);
        LEDGER_TRIM, ledger_trim = "/v1/ledgers/{target}/trim" (target);
        LEDGER_FORK, ledger_fork = "/v1/ledgers/{target}/fork" (target);
        LEDGER_SNAPSHOTS, ledger_snapshots = "/v1/ledgers/{target}/snapshots" (target);
        LEDGER_SNAPSHOT, ledger_snapshot = "/v1/ledgers/{target}/snapshots/{index}" (target, index);

        EGRESS_GRANT, egress_grant = "/v1/egress/grants/{id}" (id);
        EGRESS_GRANT_INSPECTION, egress_grant_inspection = "/v1/egress/grants/{id}/inspection" (id);
        EGRESS_GRANT_OPERATIONS, egress_grant_operations = "/v1/egress/grants/{id}/operations" (id);
        EGRESS_GRANT_REVOKE, egress_grant_revoke = "/v1/egress/grants/{id}/revoke" (id);
        EGRESS_NAME, egress_name = "/v1/egress/names/{name}" (name);
        EGRESS_REVISION, egress_revision = "/v1/egress/revisions/{id}/{revision}" (id, revision);

        PEER_DATA, peer_data = "/v1/peer-data/{node}/{peer}" (node, peer);
        CLUSTER_CONTROLLER_REMOVE, cluster_controller_remove = "/v1/cluster/controllers/{member}/remove" (member);
        CLUSTER_ADDRESS, cluster_address = "/v1/cluster/addresses/{name}" (name);
        CLUSTER_ADDRESS_REMOVE, cluster_address_remove = "/v1/cluster/addresses/{name}/remove" (name);
        CLUSTER_NODE_DRAIN, cluster_node_drain = "/v1/cluster/nodes/{node}/drain" (node);
        CLUSTER_NODE_RESUME, cluster_node_resume = "/v1/cluster/nodes/{node}/resume" (node);
        CLUSTER_NODE_REVOKE, cluster_node_revoke = "/v1/cluster/nodes/{node}/revoke" (node);
        CLUSTER_NODE_FORGET, cluster_node_forget = "/v1/cluster/nodes/{node}/forget" (node);
        CLUSTER_NODE_PROXY_OWNERSHIP, cluster_node_proxy_ownership = "/v1/cluster/nodes/{node}/proxy-ownership" (node);
        CLUSTER_NODE_FENCE_PROXY, cluster_node_fence_proxy = "/v1/cluster/nodes/{node}/fence-proxy" (node);
        KEYRING_SEAL_REMOVE, keyring_seal_remove = "/v1/cluster/keyring/seals/{kind}/remove" (kind);
    }
}

// A project path as one route segment: `x/acme` becomes `x%2Facme`, which
// the router's path extractor decodes again.
pub fn project_target(path: &str) -> String {
    path.replace('/', "%2F")
}

// The image route captures the rest of the path, so its pattern is not a format string.
pub fn image(name: impl Display) -> String {
    format!("{IMAGE_CATALOG}/{name}")
}

pub fn image_archive(name: impl Display) -> String {
    format!("{IMAGE_ARCHIVES}/{name}")
}

pub fn within(collection: &str, path: &str) -> bool {
    path.strip_prefix(collection)
        .is_some_and(|rest| rest.starts_with('/'))
}

pub fn egress_policy(selector: &EgressSelector) -> String {
    match selector {
        EgressSelector::Name(name) => egress_name(name),
        EgressSelector::Revision(reference) => egress_revision(reference.id, reference.revision),
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use uuid::Uuid;

    use super::*;

    #[test]
    fn test_builders_fill_the_router_patterns() {
        assert_eq!(
            INSTANCE_ATTEMPT,
            "/v1/instances/{target}/attempts/{attempt}"
        );
        assert_eq!(instance_attempt("web", 3), "/v1/instances/web/attempts/3");
        assert_eq!(
            image("library/alpine:3"),
            "/v1/image-catalog/library/alpine:3"
        );
    }

    #[test]
    fn test_egress_selectors_route_to_a_name_or_a_revision() -> Result {
        assert_eq!(egress_policy(&"web".parse()?), "/v1/egress/names/web");
        let id = Uuid::new_v4();
        assert_eq!(
            egress_policy(&format!("{id}:2").parse()?),
            format!("/v1/egress/revisions/{id}/2")
        );
        assert!("-web".parse::<EgressSelector>().is_err());
        Ok(())
    }

    #[test]
    fn test_within_matches_only_items_of_a_collection() {
        assert!(within(ARTIFACTS, &artifact("abc")));
        assert!(!within(ARTIFACTS, ARTIFACTS));
        assert!(!within(ARTIFACTS, "/v1/artifactsx/abc"));
    }
}
