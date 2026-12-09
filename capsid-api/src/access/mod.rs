use std::{collections::BTreeSet, sync::Arc};

use axum::{
    extract::{FromRequestParts, MatchedPath, RawPathParams, Request},
    http::{HeaderMap, Method, header, request::Parts},
    middleware::Next,
    response::{IntoResponse, Response},
};
use capsid_authority::Leadership;
use capsid_error::{Error, Result};
use capsid_model::{
    access::{Action, Bearer, ObjectKind, Verb},
    api::{PROJECT_HEADER, route},
};

use crate::{
    ApiState,
    tokens::{Authorize, Authorized, Caller},
};

// How a request reached the daemon: the owner of the Unix socket is root,
// while the network listener admits only tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transport {
    Unix,

    Network,
}

// How a route's action is chosen from its method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    // `read` for GET, `write` otherwise.
    Plain,

    // Application output, which often carries secrets.
    Output,

    // Interactive access into a guest, whatever the method: exec, files,
    // and forwarded TCP opened with an upgraded GET.
    Exec,

    // A command the record's manifest declares, and its outcome.
    Act,
}

// The record a route's `{target}` or `{name}` parameter names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Param {
    Record(ObjectKind),

    // A pool claim, reached through its pool.
    Claim,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Check {
    pub action: Action,

    // Checked on the cluster, whatever project the request selects.
    pub cluster: bool,

    pub object: Option<Param>,
}

// What a route needs. Routes missing from the table are refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rule {
    Open,

    // Daemons on this host only; never served on the network.
    Internal,

    // Any caller with a credential; the handler decides what it shows.
    Authenticated,

    Act(Check),
}

struct Entry {
    kind: ObjectKind,

    class: Class,

    object: Option<Param>,

    cluster: bool,
}

fn on(kind: ObjectKind, object: Option<Param>) -> Entry {
    Entry {
        kind,
        class: Class::Plain,
        object,
        cluster: false,
    }
}

fn record(kind: ObjectKind) -> Entry {
    on(kind, Some(Param::Record(kind)))
}

fn collection(kind: ObjectKind) -> Entry {
    on(kind, None)
}

// A route checked on the cluster, whatever project the request selects.
fn on_cluster(kind: ObjectKind) -> Entry {
    Entry {
        cluster: true,
        ..collection(kind)
    }
}

fn class(entry: Entry, class: Class) -> Entry {
    Entry { class, ..entry }
}

fn entry(pattern: &str) -> Option<Entry> {
    use route::*;

    let instance = || record(ObjectKind::Instance);
    Some(match pattern {
        WORKLOAD_ACTION | WORKLOAD_ACTION_STATUS => class(record(ObjectKind::Workload), Class::Act),
        CLUSTER_CONTROLLERS
        | CLUSTER_CONTROLLER_REMOVE
        | CLUSTER_NETWORKING
        | CLUSTER_PEERS
        | CLUSTER_PEER_REPLACE
        | CLUSTER_RELAYS
        | CLUSTER_NODES
        | CLUSTER_SNAPSHOTS
        | CLUSTER_NODE_DRAIN
        | CLUSTER_NODE_RESUME
        | CLUSTER_NODE_REVOKE
        | CLUSTER_NODE_FORGET
        | CLUSTER_NODE_PROXY_OWNERSHIP
        | CLUSTER_NODE_FENCE_PROXY
        | CLUSTER_TOKENS
        | KEYRING
        | KEYRING_INIT
        | KEYRING_UNSEAL
        | KEYRING_ROTATE
        | KEYRING_SEALS
        | KEYRING_SEAL_REMOVE
        | IDENTITY
        | IDENTITY_SETTINGS
        | IDENTITY_ROTATE
        | CACHE
        | CACHE_PRUNES
        | CACHE_PRUNE
        | RELOCATIONS
        | RELOCATION
        | EGRESS_GRANT
        | EGRESS_GRANT_INSPECTION
        | EGRESS_GRANT_OPERATIONS
        | EGRESS_GRANT_REVOKE => on_cluster(ObjectKind::Cluster),
        RESTRICTION => collection(ObjectKind::Restriction),
        USAGE => collection(ObjectKind::Usage),
        USAGE_EXPORT => on_cluster(ObjectKind::Usage),
        METRICS => on_cluster(ObjectKind::Metrics),
        OPERATION => collection(ObjectKind::Project),
        INSTANCES | RUNS | RUN | RUN_CANCEL => collection(ObjectKind::Instance),
        INSTANCE | INSTANCE_STOP | INSTANCE_START | INSTANCE_REMOVE | INSTANCE_MOVE
        | INSTANCE_ATTEMPTS | INSTANCE_ATTEMPT | INSTANCE_EGRESS | INSTANCE_CREDENTIALS => {
            instance()
        }
        INSTANCE_EXEC_STATUS | INSTANCE_EXEC_SESSIONS | INSTANCE_LOGS | INSTANCE_RESULT => {
            class(instance(), Class::Output)
        }
        // A commit reads the sandbox's files; its handler also checks that the
        // caller may write images.
        INSTANCE_EXEC
        | INSTANCE_FILES
        | INSTANCE_TCP
        | INSTANCE_EXEC_SESSION_ATTACH
        | INSTANCE_COMMIT => class(instance(), Class::Exec),
        VOLUMES => collection(ObjectKind::Volume),
        VOLUME | VOLUME_REMOVE | VOLUME_MOVE | VOLUME_BACKUPS | VOLUME_RESTORE
        | VOLUME_BACKUP_POLICY => record(ObjectKind::Volume),
        BACKUPS => collection(ObjectKind::Backup),
        BACKUP | BACKUP_REMOVE => record(ObjectKind::Backup),
        NETWORKS => collection(ObjectKind::Network),
        NETWORK | NETWORK_STATUS | NETWORK_REMOVE => record(ObjectKind::Network),
        IMAGE_CATALOG | IMAGE | IMAGE_PULLS | IMAGE_PULL | IMAGE_IMPORTS | IMAGE_PREPARATION
        | PREPARED_IMAGE | IMAGE_SHARES | IMAGE_ARCHIVE | IMAGE_PUSHES => {
            collection(ObjectKind::Image)
        }
        ARTIFACT => collection(ObjectKind::Artifact),
        BUNDLES | BUNDLE | BUNDLE_REMOVE => collection(ObjectKind::Bundle),
        CHECKPOINTS => collection(ObjectKind::Checkpoint),
        CHECKPOINT | CHECKPOINT_RESTORE | CHECKPOINT_FORK | CHECKPOINT_REMOVE
        | CHECKPOINT_EXPORT => record(ObjectKind::Checkpoint),
        POOLS => collection(ObjectKind::Pool),
        POOL | POOL_MUTATE | POOL_CLAIM => record(ObjectKind::Pool),
        CLAIM | CLAIM_CANCEL | CLAIM_RELEASE => on(ObjectKind::Pool, Some(Param::Claim)),
        DURABLE_CLASSES => collection(ObjectKind::Durable),
        // A sandbox is reached through its class, which grants cover.
        DURABLE_CLASS | DURABLE_CLASS_UPDATE | DURABLE_CLASS_REMOVE | DURABLES | DURABLE
        | DURABLE_ACTIVATE | DURABLE_RESTART | DURABLE_REMOVE => record(ObjectKind::Durable),
        SCRIPTS => collection(ObjectKind::Script),
        SCRIPT | SCRIPT_ROLLBACK | SCRIPT_REMOVE => record(ObjectKind::Script),
        WORKLOADS | WORKLOAD_PLANS => collection(ObjectKind::Workload),
        WORKLOAD
        | WORKLOAD_REVISIONS
        | WORKLOAD_RUNS
        | WORKLOAD_RUN
        | WORKLOAD_RETRY
        | WORKLOAD_ROLLBACK
        | WORKLOAD_PROMOTE
        | WORKLOAD_TRAFFIC
        | WORKLOAD_SCALE
        | WORKLOAD_AUTOSCALE
        | WORKLOAD_QUEUE
        | WORKLOAD_QUEUE_REPORT
        | WORKLOAD_REMOVE
        | WORKLOAD_MOVE => record(ObjectKind::Workload),
        JOB_GROUPS => collection(ObjectKind::JobGroup),
        JOB_GROUP | JOB_GROUP_SUBMIT | JOB_GROUP_CANCEL | JOB_GROUP_REMOVE => {
            record(ObjectKind::JobGroup)
        }
        WORKSPACES | WORKSPACE_ATTACHMENT | WORKSPACE_DETACH => collection(ObjectKind::Workspace),
        WORKSPACE | WORKSPACE_ATTACH | WORKSPACE_REMOVE => record(ObjectKind::Workspace),
        SECRETS | REGISTRY_LOGINS | REGISTRY_LOGOUT => collection(ObjectKind::Secret),
        SECRET | SECRET_REMOVE => record(ObjectKind::Secret),
        // An issuer wraps an admin secret, so the secret grants cover it.
        ISSUERS | ISSUER | ISSUER_REMOVE => collection(ObjectKind::Secret),
        HOOKS | HOOK | HOOK_REMOVE => collection(ObjectKind::Hook),
        LEDGERS => collection(ObjectKind::Ledger),
        LEDGER | LEDGER_REMOVE | LEDGER_SNAPSHOT | LEDGER_ENTRIES => record(ObjectKind::Ledger),
        EGRESS | EGRESS_REMOVE | EGRESS_NAME | EGRESS_REVISION => collection(ObjectKind::Egress),
        _ => return None,
    })
}

pub(crate) fn rule(method: &Method, pattern: &str) -> Option<Rule> {
    use route::*;

    let read = method == Method::GET || method == Method::HEAD;
    let act = |kind, verb, cluster, object| {
        Rule::Act(Check {
            action: Action::new(kind, verb),
            cluster,
            object,
        })
    };
    Some(match pattern {
        HEALTH | IDENTITY_DISCOVERY | IDENTITY_JWKS => Rule::Open,
        GUEST | NODE | EGRESS_LOCAL | EGRESS_CREDENTIAL | PRIVATE_CONNECT | WORKSPACE_DATA
        | TRANSFER_RELEASE | CLUSTER_RECOVER | PEER_DATA => Rule::Internal,
        // Grants, tokens, and the activity log check the objects they touch
        // themselves; project and role lists show what the caller can see.
        // Projects, profiles, and roles check the project they hang from:
        // a project's parent, or the owner of a profile or role. Events
        // narrow to the kinds the caller may read.
        WHOAMI | ACTIVITY | EVENTS | ACCESS | ACCESS_REVOKE | ROLES | ROLE | ROLE_REMOVE
        | TOKENS | TOKEN | TOKEN_REVOKE | PROJECTS | PROJECT | PROJECT_REMOVE | PROJECT_SUSPEND
        | PROJECT_RESUME | PROJECT_ROTATE_KEY | PROFILES | PROFILE | PROFILE_REMOVE => {
            Rule::Authenticated
        }
        CLUSTER if read => Rule::Authenticated,
        CLUSTER => act(ObjectKind::Cluster, Verb::Write, true, None),
        pattern => {
            let entry = entry(pattern)?;
            let verb = match (entry.class, read) {
                (Class::Plain, true) => Verb::Read,
                (Class::Plain, false) => Verb::Write,
                (Class::Output, _) => Verb::Output,
                (Class::Exec, _) => Verb::Exec,
                (Class::Act, _) => Verb::Act,
            };
            act(entry.kind, verb, entry.cluster, entry.object)
        }
    })
}

fn bearer(headers: &HeaderMap) -> Result<Option<Bearer>> {
    let Some(value) = headers.get(header::AUTHORIZATION) else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .ok()
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or_else(Error::unauthenticated)?;
    Bearer::parse(value.trim())
        .map(Some)
        .map_err(|_| Error::unauthenticated())
}

fn selected_project(headers: &HeaderMap) -> Result<Option<String>> {
    headers
        .get(PROJECT_HEADER)
        .map(|value| {
            value
                .to_str()
                .map(str::to_owned)
                .map_err(|_| Error::invalid("invalid project header"))
        })
        .transpose()
}

// The record a route names: its `{target}` or `{name}` parameter.
fn target(params: &RawPathParams) -> Option<String> {
    params
        .iter()
        .find(|(name, _)| matches!(*name, "target" | "name"))
        .map(|(_, value)| value.to_owned())
}

async fn authorize(
    state: &ApiState,
    leadership: &Leadership,
    transport: Transport,
    headers: &HeaderMap,
    rule: Rule,
    target: Option<String>,
    list: bool,
) -> Result<Authorized> {
    let bearer = bearer(headers)?;
    let project = selected_project(headers)?;
    if transport == Transport::Network && bearer.is_none() {
        return Err(Error::unauthenticated());
    }

    // A follower may not have applied a revocation the leader committed yet;
    // the token is checked only once it has.
    if bearer.is_some() {
        leadership.read_index().await?;
    }

    state
        .controller
        .call(Authorize {
            bearer,
            project,
            rule,
            target,
            list,
        })
        .await
}

pub(crate) async fn authenticate(
    state: ApiState,
    leadership: Leadership,
    transport: Transport,
    request: Request,
    next: Next,
) -> Response {
    let (mut parts, body) = request.into_parts();
    let matched = parts
        .extensions
        .get::<MatchedPath>()
        .map(|path| path.as_str().to_owned());
    let rule = matched
        .as_deref()
        .ok_or_else(|| Error::not_found("no route matches this path"))
        .and_then(|path| {
            rule(&parts.method, path).ok_or_else(|| Error::denied("this route has no access rule"))
        });
    let target = RawPathParams::from_request_parts(&mut parts, &state)
        .await
        .ok()
        .and_then(|params| target(&params));
    let list = parts.method == Method::GET;
    let headers = parts.headers.clone();
    let admitted = async {
        let rule = rule?;
        // The daemon's internal routes exist only on the Unix socket; the
        // network listener answers them as it answers any unknown path.
        if transport == Transport::Network && rule == Rule::Internal {
            return Err(Error::not_found("no route matches this path"));
        }

        if rule == Rule::Open {
            return Ok(None);
        }

        let authorized =
            authorize(&state, &leadership, transport, &headers, rule, target, list).await?;
        state.rates.admit(&authorized.caller)?;
        Ok(Some(authorized))
    };
    let filter = match admitted.await {
        Ok(None) => None,
        Ok(Some(Authorized { caller, visible })) => {
            parts.extensions.insert(Arc::new(caller));
            visible
        }
        Err(error) => return error.into_response(),
    };
    let response = next.run(Request::from_parts(parts, body)).await;
    if let Some(path) = &matched {
        state.requests.count(path, response.status().as_u16());
    }

    match filter {
        None => response,
        Some(visible) => only_visible(response, &visible)
            .await
            .unwrap_or_else(IntoResponse::into_response),
    }
}

// The largest list a caller with access to some records of a kind reads.
const MAX_FILTERED_BYTES: usize = 64 * 1024 * 1024;

// Keeps the items of a listed kind that the caller holds the action on, by
// their ID or name. A reply that is not a list is refused.
async fn only_visible(response: Response, visible: &BTreeSet<String>) -> Result<Response> {
    if !response.status().is_success() {
        return Ok(response);
    }

    let (parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, MAX_FILTERED_BYTES)
        .await
        .map_err(|_| Error::busy("the list is too large to filter"))?;
    let items: Vec<serde_json::Value> = serde_json::from_slice(&bytes).map_err(|_| {
        Error::denied("this route needs its action on the whole project, not on some records")
    })?;
    let kept: Vec<serde_json::Value> = items
        .into_iter()
        .filter(|item| {
            ["id", "name"].iter().any(|field| {
                item.get(field)
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|value| visible.contains(value))
            })
        })
        .collect();
    let body = serde_json::to_vec(&kept).map_err(|_| Error::internal("a list did not encode"))?;
    let mut response = Response::from_parts(parts, axum::body::Body::from(body));
    response.headers_mut().remove(header::CONTENT_LENGTH);
    Ok(response)
}

impl FromRequestParts<ApiState> for ApiState {
    type Rejection = Error;

    // Open routes have no caller; a handler that needs one gets an error
    // from `ApiState::caller`.
    async fn from_request_parts(parts: &mut Parts, state: &ApiState) -> Result<Self> {
        Ok(Self {
            caller: parts.extensions.get::<Arc<Caller>>().cloned(),
            ..state.clone()
        })
    }
}

#[cfg(test)]
mod tests;
