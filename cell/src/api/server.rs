use std::{
    collections::HashSet,
    fs,
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Request},
    http::{HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use cell_host::diagnostic;
use cell_model::{
    RuntimeMode,
    api::{FOLLOWER_HEADER, VERSION, VERSION_HEADER},
};
use cell_protocol::ErrorReport;
use cell_store::{Commits, Leadership};
use rustix::fs::{FileTypeExt, MetadataExt};
use serde::Serialize;
use tokio::{net::UnixListener, sync::Semaphore};

use super::{
    ApiState, PeerSocket, Transport, access, activity, bundles, cache, checkpoints, cluster,
    egress, groups, images, instances, ledgers, network, networks, pools, projects,
    registry_logins, relocations, secrets, templates, volumes, workloads, workspaces,
};
use crate::{
    cluster::Service,
    controller::Channel,
    error::{Error, Result},
    storage::ArtifactCache,
};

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
        sessions: Arc::new(Semaphore::new(cell_protocol::session::MAX_ACTIVE)),
        copies: Arc::new(Semaphore::new(cell_protocol::copy::MAX_ACTIVE)),
        egress_calls: Arc::new(Semaphore::new(MAX_EGRESS_CALLS)),
        management_attachments: Arc::new(Mutex::new(HashSet::new())),
        mode: config.mode,
        cache: config.cache,
        commits: config.commits,
        api_listen: config.api_listen,
        open_sessions: Arc::default(),
        transfers: Arc::default(),
        caller: None,
    };
    let network = config.api_listen.map(|address| {
        let app = router(state.clone(), config.leadership.clone(), Transport::Network);
        let root = Arc::clone(&state.root);
        tokio::spawn(serve_network(address, root, app))
    });
    let app = router(state, config.leadership, Transport::Unix);
    let result = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<PeerSocket>(),
    )
    .with_graceful_shutdown(shutdown)
    .await;
    if let Some(network) = network {
        network.abort();
    }
    Ok(result?)
}

async fn serve_network(address: SocketAddr, root: Arc<PathBuf>, app: Router) {
    let identity = network::identity(&root).await;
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

// Replaces a stale socket left by a stopped daemon, never a live or foreign one.
pub(crate) async fn bind(socket: &Path) -> Result<UnixListener> {
    if let Some(parent) = socket.parent() {
        cell_host::private_directory(parent)?;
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
            access::authenticate(authenticating.clone(), transport, request, next)
        }))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BODY_BYTES))
        .layer(middleware::from_fn(require_version))
        .layer(middleware::from_fn(move |request, next| {
            mark_follower(leadership.clone(), request, next)
        }))
        .with_state(state)
}

async fn mark_follower(leadership: Leadership, request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    if leadership.follows()
        && let Ok(value) = HeaderValue::from_str(&leadership.leader_address().unwrap_or_default())
    {
        response.headers_mut().insert(FOLLOWER_HEADER, value);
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
