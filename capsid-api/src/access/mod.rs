use std::sync::Arc;

use axum::{
    extract::{FromRequestParts, MatchedPath, Request},
    http::{HeaderMap, Method, header, request::Parts},
    middleware::Next,
    response::{IntoResponse, Response},
};
use capsid_authority::Leadership;
use capsid_error::{Error, Result};
use capsid_model::{
    access::{Bearer, Permission},
    api::{PROJECT_HEADER, route},
};

use crate::{
    ApiState,
    tokens::{Authenticate, Caller},
};

// How a request reached the daemon: the owner of the Unix socket is root,
// while the network listener admits only tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transport {
    Unix,

    Network,
}

// What a route needs. Routes missing from this table are refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    Open,

    Project,

    // Application output, which often carries secrets: members read it,
    // viewers do not.
    Output,

    // Streams into a guest opened with an upgraded GET, such as forwarded TCP
    // and exec session attachment: they change the guest, whatever the method.
    Interactive,

    // Any member reads it, and only cluster admins change it.
    Shared,

    Tokens,

    Cluster,

    Internal,
}

fn class(pattern: &str) -> Option<Class> {
    use route::*;

    Some(match pattern {
        HEALTH => Class::Open,
        GUEST | NODE | EGRESS_LOCAL | EGRESS_CREDENTIAL | PRIVATE_CONNECT | WORKSPACE_DATA
        | TRANSFER_RELEASE | CLUSTER_RECOVER | PEER_DATA => Class::Internal,
        CLUSTER_CONTROLLERS
        | CLUSTER_CONTROLLER_REMOVE
        | CLUSTER_NETWORKING
        | CLUSTER_PEERS
        | CLUSTER_PEER_REPLACE
        | CLUSTER_RELAYS
        | CLUSTER_NODES
        | CLUSTER_NODE_DRAIN
        | CLUSTER_NODE_RESUME
        | CLUSTER_NODE_REVOKE
        | CLUSTER_NODE_FORGET
        | CLUSTER_NODE_PROXY_OWNERSHIP
        | CLUSTER_NODE_FENCE_PROXY
        | CLUSTER_TOKENS
        | CACHE
        | CACHE_PRUNES
        | CACHE_PRUNE
        | RELOCATIONS
        | RELOCATION
        | IMAGE_SHARES
        | TEMPLATE_SHARE
        | EGRESS_GRANT
        | EGRESS_GRANT_INSPECTION
        | EGRESS_GRANT_OPERATIONS
        | EGRESS_GRANT_REVOKE => Class::Cluster,
        CLUSTER | PROJECTS | PROJECT | PROJECT_REMOVE => Class::Shared,
        TOKENS | TOKEN | TOKEN_REVOKE => Class::Tokens,
        INSTANCE_EXEC_STATUS | INSTANCE_EXEC_SESSIONS | INSTANCE_LOGS | INSTANCE_RESULT => {
            Class::Output
        }
        INSTANCE_TCP | INSTANCE_EXEC_SESSION_ATTACH => Class::Interactive,
        WHOAMI
        | ACTIVITY
        | RUNS
        | RUN
        | RUN_CANCEL
        | OPERATION
        | INSTANCES
        | INSTANCE
        | INSTANCE_STOP
        | INSTANCE_START
        | INSTANCE_REMOVE
        | INSTANCE_MOVE
        | INSTANCE_ATTEMPTS
        | INSTANCE_ATTEMPT
        | INSTANCE_EXEC
        | INSTANCE_FILES
        | INSTANCE_EGRESS
        | VOLUMES
        | VOLUME
        | VOLUME_REMOVE
        | VOLUME_MOVE
        | VOLUME_BACKUPS
        | VOLUME_RESTORE
        | VOLUME_BACKUP_POLICY
        | BACKUPS
        | BACKUP
        | BACKUP_REMOVE
        | NETWORKS
        | NETWORK
        | NETWORK_STATUS
        | NETWORK_REMOVE
        | IMAGE_CATALOG
        | IMAGE
        | IMAGE_PULLS
        | IMAGE_PULL
        | IMAGE_IMPORTS
        | IMAGE_PREPARATION
        | ARTIFACT
        | BUNDLES
        | BUNDLE
        | BUNDLE_REMOVE
        | PREPARED_IMAGE
        | CHECKPOINTS
        | CHECKPOINT
        | CHECKPOINT_RESTORE
        | CHECKPOINT_FORK
        | CHECKPOINT_REMOVE
        | CHECKPOINT_EXPORT
        | TEMPLATES
        | TEMPLATE
        | TEMPLATE_REMOVE
        | POOLS
        | POOL
        | POOL_MUTATE
        | POOL_CLAIM
        | CLAIM
        | CLAIM_CANCEL
        | CLAIM_RELEASE
        | WORKLOADS
        | WORKLOAD
        | WORKLOAD_REVISIONS
        | WORKLOAD_RUNS
        | WORKLOAD_RUN
        | WORKLOAD_RETRY
        | WORKLOAD_ROLLBACK
        | WORKLOAD_SCALE
        | WORKLOAD_AUTOSCALE
        | WORKLOAD_QUEUE
        | WORKLOAD_QUEUE_REPORT
        | WORKLOAD_REMOVE
        | WORKLOAD_MOVE
        | JOB_GROUPS
        | JOB_GROUP
        | JOB_GROUP_SUBMIT
        | JOB_GROUP_CANCEL
        | JOB_GROUP_REMOVE
        | WORKSPACES
        | WORKSPACE
        | WORKSPACE_ATTACH
        | WORKSPACE_REMOVE
        | WORKSPACE_ATTACHMENTS
        | WORKSPACE_ATTACHMENT
        | WORKSPACE_DETACH
        | SECRETS
        | SECRET
        | REGISTRY_LOGINS
        | REGISTRY_LOGOUT
        | LEDGERS
        | LEDGER
        | LEDGER_REMOVE
        | LEDGER_SNAPSHOT
        | LEDGER_ENTRIES
        | EGRESS
        | EGRESS_REMOVE
        | EGRESS_NAME
        | EGRESS_REVISION => Class::Project,
        _ => return None,
    })
}

// The permission a route and method need, or `None` for a route anyone may call.
pub(crate) fn required(method: &Method, pattern: &str) -> Result<Option<Permission>> {
    let read = method == Method::GET || method == Method::HEAD;
    let class = class(pattern).ok_or_else(|| Error::denied("this route has no access rule"))?;
    Ok(match (class, read) {
        (Class::Open, _) => None,
        (Class::Internal, _) => Some(Permission::Internal),
        (Class::Cluster, _) | (Class::Shared, false) => Some(Permission::ClusterAdmin),
        // The token routes check the grant they mint, list, or revoke themselves.
        (Class::Tokens, _) | (Class::Project | Class::Shared, true) => Some(Permission::Read),
        (Class::Project, false) => Some(Permission::Write),
        (Class::Output, _) => Some(Permission::Output),
        (Class::Interactive, _) => Some(Permission::Write),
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

async fn caller(
    state: &ApiState,
    leadership: &Leadership,
    transport: Transport,
    headers: &HeaderMap,
) -> Result<Caller> {
    let bearer = bearer(headers)?;
    let project = selected_project(headers)?;
    match (transport, &bearer, &project) {
        (Transport::Unix, None, None) => return Ok(Caller::root()),
        (Transport::Network, None, _) => {
            return Err(Error::unauthenticated());
        }
        _ => {}
    }

    // A follower may not have applied a revocation the leader committed yet;
    // the token is checked only once it has.
    if bearer.is_some() {
        leadership.read_index().await?;
    }

    state
        .controller
        .call(Authenticate { bearer, project })
        .await
}

pub(crate) async fn authenticate(
    state: ApiState,
    leadership: Leadership,
    transport: Transport,
    mut request: Request,
    next: Next,
) -> Response {
    // The request body is not `Sync`, so nothing borrowed from the request
    // may be held across an await.
    let permission = request
        .extensions()
        .get::<MatchedPath>()
        .ok_or_else(|| Error::not_found("no route matches this path"))
        .and_then(|path| required(request.method(), path.as_str()));
    let headers = request.headers().clone();
    let admitted = async {
        let permission = permission?;
        // The daemon's internal routes exist only on the Unix socket; the
        // network listener answers them as it answers any unknown path.
        if transport == Transport::Network && permission == Some(Permission::Internal) {
            return Err(Error::not_found("no route matches this path"));
        }

        let mut caller = caller(&state, &leadership, transport, &headers).await?;
        if let Some(permission) = permission {
            caller.require(permission)?;
        }

        // Guests and the daemon's helpers name records by ID in any project.
        if permission == Some(Permission::Internal) {
            caller.project = None;
        }
        Ok::<_, Error>(caller)
    };
    match admitted.await {
        Ok(caller) => {
            request.extensions_mut().insert(Arc::new(caller));
            next.run(request).await
        }
        Err(error) => error.into_response(),
    }
}

impl FromRequestParts<ApiState> for ApiState {
    type Rejection = Error;

    async fn from_request_parts(parts: &mut Parts, state: &ApiState) -> Result<Self> {
        let caller = parts
            .extensions
            .get::<Arc<Caller>>()
            .cloned()
            .ok_or_else(|| Error::denied("the request has no caller"))?;
        Ok(Self {
            caller: Some(caller),
            ..state.clone()
        })
    }
}

#[cfg(test)]
mod tests;
