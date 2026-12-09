use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    extract::{DefaultBodyLimit, Request},
    http::HeaderValue,
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use capsid_artifact::ArtifactCache;
use capsid_authority::{Commits, Leadership};
use capsid_cluster::{Service, egress_authority};
use capsid_controller::Channel;
use capsid_core::{ErrorReport, diagnostic, files};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, net::bind_unserved_socket, secret::Keyring};
use capsid_model::{
    NodeId, RuntimeMode,
    api::{FOLLOWER_HEADER, LEADER_NODE_HEADER, VERSION, VERSION_HEADER},
};
use tokio::{net::UnixListener, sync::Semaphore};
use tokio_util::sync::CancellationToken;

use crate::{
    ApiState, PeerSocket, Transport, access, activity, bundles, cache, checkpoints, cluster,
    commits,
    control::cluster::{ApiEndpoints, MemberNode},
    durables, egress, events, grants, groups, health, hooks, identity, images, instances, issuers,
    keyring, ledgers, metrics, networks, pools, profiles, projects, registry_logins, relocations,
    scratch, scripts, secrets, tls, usage, volumes, workloads, workspaces,
};

const MAX_REQUEST_BODY_BYTES: usize = 64 * 1024;

// A controller without a stored API address checks again this often, for an
// address `cluster init` records just after the identity appears.
const API_ADDRESS_POLL: Duration = Duration::from_secs(5);

pub struct Config {
    pub root: PathBuf,

    pub mode: RuntimeMode,

    pub cluster: Arc<Service>,

    pub controller: Channel,

    pub cache: ArtifactCache,

    pub commits: Arc<Commits>,

    pub uploads: Arc<Semaphore>,

    pub keyring: Keyring,

    pub leadership: Leadership,

    pub api_listen: Option<SocketAddr>,
}

pub async fn serve(
    listener: UnixListener,
    config: Config,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    scratch::sweep(&config.root)?;
    let state = ApiState {
        keyring: config.keyring,
        cluster: config.cluster,
        root: Arc::new(config.root),
        controller: config.controller,
        uploads: config.uploads,
        sessions: Arc::new(Semaphore::new(capsid_protocol::session::MAX_ACTIVE)),
        copies: Arc::new(Semaphore::new(capsid_protocol::copy::MAX_ACTIVE)),
        egress_calls: Arc::new(Semaphore::new(egress_authority::MAX_CALLS)),
        management_attachments: Arc::new(Mutex::new(HashSet::new())),
        mode: config.mode,
        cache: config.cache,
        commits: config.commits,
        api_listen: config.api_listen,
        open_sessions: Arc::default(),
        transfers: Arc::default(),
        delegations: Arc::default(),
        rates: Arc::default(),
        requests: Arc::default(),
        caller: None,
    };
    let network = {
        let app = router(state.clone(), config.leadership.clone(), Transport::Network);
        let (flag, state) = (config.api_listen, state.clone());
        ServiceTask::<Error>::spawn("network API", move |stop| async move {
            serve_network(flag, state, app, stop).await;
            Ok(())
        })
    };
    let app = router(state, config.leadership, Transport::Unix);
    let result = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<PeerSocket>(),
    )
    .with_graceful_shutdown(shutdown)
    .await;
    network.shutdown().await?;
    Ok(result?)
}

// Serves the network API once the cluster identity exists, on the daemon's
// `--api-listen` address or else the one stored with its membership by
// `cluster init` or `node join-controller`.
async fn serve_network(
    flag: Option<SocketAddr>,
    state: ApiState,
    app: Router,
    stop: CancellationToken,
) {
    let identity = tokio::select! {
        identity = tls::identity(&state.root) => identity,
        () = stop.cancelled() => return,
    };
    let address = match flag {
        Some(address) => address,
        None => tokio::select! {
            address = stored_api(&state, identity.node) => address,
            () = stop.cancelled() => return,
        },
    };
    let listener = match tls::Listener::bind(address, &identity).await {
        Ok(listener) => listener,
        Err(error) => {
            diagnostic::error!("network API on {address}: {}", error.report());
            return;
        }
    };
    tls::serve(listener, app, stop).await;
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
pub async fn bind(socket: &Path) -> Result<UnixListener> {
    if let Some(parent) = socket.parent() {
        files::private_directory(parent)?;
    }
    Ok(bind_unserved_socket(socket).await?)
}

fn router(state: ApiState, leadership: Leadership, transport: Transport) -> Router {
    let authenticating = state.clone();
    let recording = state.clone();
    let following = state.clone();
    let authenticating_leadership = leadership.clone();
    let leaders = Arc::new(Leaders::default());
    Router::new()
        .merge(cluster::routes())
        .merge(keyring::routes())
        .merge(identity::routes())
        .merge(workspaces::routes())
        .merge(networks::routes())
        .merge(ledgers::routes())
        .merge(secrets::routes())
        .merge(issuers::routes())
        .merge(hooks::routes())
        .merge(commits::routes())
        .merge(registry_logins::routes())
        .merge(egress::routes())
        .merge(workloads::routes())
        .merge(groups::routes())
        .merge(health::routes())
        .merge(volumes::routes())
        .merge(images::routes())
        .merge(bundles::routes())
        .merge(instances::routes())
        .merge(cache::routes())
        .merge(checkpoints::routes())
        .merge(relocations::routes())
        .merge(pools::routes())
        .merge(durables::routes())
        .merge(scripts::routes())
        .merge(projects::routes())
        .merge(profiles::routes())
        .merge(grants::routes())
        .merge(usage::routes())
        .merge(metrics::routes())
        .merge(events::routes())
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

// Consensus members keep their node for as long as they are members, so the
// lookup is cached.
#[derive(Default)]
struct Leaders(Mutex<HashMap<u64, NodeId>>);

impl Leaders {
    async fn node(&self, state: &ApiState, member: u64) -> Option<NodeId> {
        if let Some(node) = capsid_core::sync::lock(&self.0).get(&member) {
            return Some(*node);
        }

        let node = state
            .controller
            .call(MemberNode { member })
            .await
            .ok()
            .flatten()?;
        capsid_core::sync::lock(&self.0).insert(member, node);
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

async fn require_version(request: Request, next: Next) -> Response {
    let version = request.headers().get(VERSION_HEADER);
    if version.is_some_and(|value| value.to_str().ok() != Some(&VERSION.to_string())) {
        return Error::invalid("client and daemon API versions differ; use one build for both")
            .into_response();
    }
    next.run(request).await
}
