use std::{
    collections::{HashMap, HashSet},
    fs,
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Request},
    http::{HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use capsid_host::diagnostic;
use capsid_model::{
    NodeId, RuntimeMode,
    api::{FOLLOWER_HEADER, LEADER_NODE_HEADER, VERSION, VERSION_HEADER},
};
use capsid_protocol::ErrorReport;
use capsid_store::{Commits, Leadership};
use rustix::fs::{FileTypeExt, MetadataExt};
use serde::Serialize;
use tokio::{net::UnixListener, sync::Semaphore};

use super::{
    ApiState, PeerSocket, Transport, access, activity, bundles, cache, checkpoints, cluster,
    control::cluster::{ApiEndpoints, MemberNode},
    egress, groups, images, instances, ledgers, network, networks, pools, projects,
    registry_logins, relocations, secrets, templates, volumes, workloads, workspaces,
};
use capsid_cluster::Service;
use capsid_controller::Channel;
use capsid_artifact::ArtifactCache;
use capsid_error::{Error, Result};

const MAX_EGRESS_CALLS: usize = 16;

const MAX_REQUEST_BODY_BYTES: usize = 64 * 1024;

pub(crate) struct Config {
    pub root: PathBuf,

    pub mode: RuntimeMode,

    pub cluster: Arc<Service>,

    pub controller: Channel,

    pub cache: ArtifactCache,

    pub commits: Arc<Commits>,

    pub uploads: Arc<Semaphore>,

    pub secret_key_configured: bool,

    pub leadership: Leadership,

    pub api_listen: Option<SocketAddr>,
}

pub(crate) async fn serve(
    listener: UnixListener,
    config: Config,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let state = ApiState {
        secret_key_configured: config.secret_key_configured,
        cluster: config.cluster,
        root: Arc::new(config.root),
        controller: config.controller,
        uploads: config.uploads,
        sessions: Arc::new(Semaphore::new(capsid_protocol::session::MAX_ACTIVE)),
        copies: Arc::new(Semaphore::new(capsid_protocol::copy::MAX_ACTIVE)),
        egress_calls: Arc::new(Semaphore::new(MAX_EGRESS_CALLS)),
        management_attachments: Arc::new(Mutex::new(HashSet::new())),
        mode: config.mode,
        cache: config.cache,
        commits: config.commits,
        api_listen: config.api_listen,
        open_sessions: Arc::default(),
        transfers: Arc::default(),
        delegations: Arc::default(),
        caller: None,
    };
    let network = {
        let app = router(state.clone(), config.leadership.clone(), Transport::Network);
        tokio::spawn(serve_network(config.api_listen, state.clone(), app))
    };
    let app = router(state, config.leadership, Transport::Unix);
    let result = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<PeerSocket>(),
    )
    .with_graceful_shutdown(shutdown)
    .await;
    network.abort();
    Ok(result?)
}

// Serves the network API once the cluster identity exists, on the daemon's
// `--api-listen` address or else the one stored with its membership by
// `cluster init` or `node join-controller`.
async fn serve_network(flag: Option<SocketAddr>, state: ApiState, app: Router) {
    let identity = network::identity(&state.root).await;
    let address = match flag {
        Some(address) => address,
        None => stored_api(&state, identity.node).await,
    };
    let listener = match network::Listener::bind(address, &identity).await {
        Ok(listener) => listener,
        Err(error) => {
            diagnostic::error!("network API on {address}: {}", error.report());
            return;
        }
    };
    if let Err(error) = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<PeerSocket>(),
    )
    .await
    {
        diagnostic::error!("network API on {address}: {error}");
    }
}

// Waits for this controller's membership to name its API address; a daemon
// whose membership names none never serves the network API.
async fn stored_api(state: &ApiState, node: NodeId) -> SocketAddr {
    loop {
        let stored = state.controller.call(ApiEndpoints).await.map(|endpoints| {
            endpoints
                .into_iter()
                .find(|endpoint| endpoint.node == node)
                .and_then(|endpoint| endpoint.address.parse().ok())
        });
        match stored {
            Ok(Some(address)) => return address,
            Ok(None) => {}
            Err(error) => diagnostic::warning!("network API address: {}", error.report()),
        }

        tokio::time::sleep(API_ADDRESS_POLL).await;
    }
}

// Replaces a stale socket left by a stopped daemon, never a live or foreign one.
pub(crate) async fn bind(socket: &Path) -> Result<UnixListener> {
    if let Some(parent) = socket.parent() {
        capsid_host::private_directory(parent)?;
    }

    if socket.exists() {
        let metadata = fs::symlink_metadata(socket)?;
        if !metadata.file_type().is_socket()
            || metadata.uid() != rustix::process::geteuid().as_raw()
        {
            return Err(Error::internal(
                "API path already exists and is not an owned Unix socket",
            ));
        }

        if tokio::net::UnixStream::connect(socket).await.is_ok() {
            return Err(Error::internal(
                "the requested API socket is already served",
            ));
        }

        fs::remove_file(socket)?;
    }

    let listener = UnixListener::bind(socket)?;
    fs::set_permissions(socket, fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

fn router(state: ApiState, leadership: Leadership, transport: Transport) -> Router {
    let authenticating = state.clone();
    let recording = state.clone();
    let following = state.clone();
    let authenticating_leadership = leadership.clone();
    let leaders = Arc::new(Leaders::default());
    Router::new()
        .merge(cluster::routes())
        .merge(workspaces::routes())
        .merge(networks::routes())
        .merge(ledgers::routes())
        .merge(secrets::routes())
        .merge(registry_logins::routes())
        .merge(egress::routes())
        .merge(workloads::routes())
        .merge(groups::routes())
        .merge(volumes::routes())
        .merge(images::routes())
        .merge(bundles::routes())
        .merge(instances::routes())
        .merge(cache::routes())
        .merge(checkpoints::routes())
        .merge(relocations::routes())
        .merge(templates::routes())
        .merge(pools::routes())
        .merge(projects::routes())
        .merge(activity::routes())
        // Inside authentication, so it sees the caller.
        .route_layer(middleware::from_fn(move |request, next| {
            activity::record(recording.clone(), request, next)
        }))
        // A route layer sees the matched route, which the permission table keys on.
        .route_layer(middleware::from_fn(move |request, next| {
            access::authenticate(
                authenticating.clone(),
                authenticating_leadership.clone(),
                transport,
                request,
                next,
            )
        }))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BODY_BYTES))
        .layer(middleware::from_fn(require_version))
        .layer(middleware::from_fn(move |request, next| {
            mark_follower(
                following.clone(),
                leadership.clone(),
                Arc::clone(&leaders),
                request,
                next,
            )
        }))
        .with_state(state)
}

// A controller without a stored API address checks again this often, for an
// address `cluster init` records just after the identity appears.
const API_ADDRESS_POLL: Duration = Duration::from_secs(5);

// Consensus members keep their node for as long as they are members, so the
// lookup is cached.
#[derive(Default)]
struct Leaders(Mutex<HashMap<u64, NodeId>>);

impl Leaders {
    async fn node(&self, state: &ApiState, member: u64) -> Option<NodeId> {
        if let Some(node) = capsid_host::lock(&self.0).get(&member) {
            return Some(*node);
        }

        let node = state
            .controller
            .call(MemberNode { member })
            .await
            .ok()
            .flatten()?;
        capsid_host::lock(&self.0).insert(member, node);
        Some(node)
    }
}

async fn mark_follower(
    state: ApiState,
    leadership: Leadership,
    leaders: Arc<Leaders>,
    request: Request,
    next: Next,
) -> Response {
    let mut response = next.run(request).await;
    if !leadership.follows() {
        return response;
    }

    if let Ok(value) = HeaderValue::from_str(&leadership.leader_address().unwrap_or_default()) {
        response.headers_mut().insert(FOLLOWER_HEADER, value);
    }

    if let Some(member) = leadership.leader_member()
        && let Some(node) = leaders.node(&state, member).await
        && let Ok(value) = HeaderValue::from_str(&node.to_string())
    {
        response.headers_mut().insert(LEADER_NODE_HEADER, value);
    }
    response
}

#[derive(Serialize)]
struct VersionMismatch {
    error: &'static str,
}

async fn require_version(request: Request, next: Next) -> Response {
    let version = request.headers().get(VERSION_HEADER);
    if version.is_some_and(|value| value.to_str().ok() != Some(&VERSION.to_string())) {
        return (
            StatusCode::BAD_REQUEST,
            Json(VersionMismatch {
                error: "client and daemon API versions differ; use one build for both",
            }),
        )
            .into_response();
    }
    next.run(request).await
}
