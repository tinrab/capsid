use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    path::Path,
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
use capsid_cluster::Service;
use capsid_controller::Channel;
use capsid_core::{
    ErrorReport, diagnostic, files, sync,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot, net::bind_unserved_socket, secret::Keyring};
use capsid_identity::Identity;
use capsid_model::{
    NodeId, RuntimeMode,
    api::{FOLLOWER_HEADER, LEADER_NODE_HEADER, VERSION, VERSION_HEADER},
};
use capsid_protocol::{copy, session};
use tokio::{net::UnixListener, sync::Semaphore, time};
use tokio_util::sync::CancellationToken;

use crate::{
    ApiState, Mcp, PeerSocket,
    access::{self, Gate, Routes, Transport},
    activity, authorities, buckets, bundles, cache, checkpoints, cluster, commits,
    control::cluster::{ApiEndpoints, MemberNode},
    datasets, durables, edge, egress, events, faults, file_links, forks, functions, grants, groups,
    health, hooks, identity, images, instances, issuers, keyring, kinds, kms, ledgers, log_sinks,
    mcp, metrics, networks, nix_layers, oauth, oidc, pools, profiles, project_api, projects,
    registry_logins, relocations, scratch, scripts, secrets, sign_in, ssh, tls, top, usage,
    volumes, workloads, workspaces,
};

const MAX_REQUEST_BODY_BYTES: usize = bytes_usize(64 * KIB);

// A controller without a stored API address checks again this often, for an
// address `cluster init` records just after the identity appears.
const API_ADDRESS_POLL_INTERVAL: Duration = Duration::from_secs(1);

pub struct Config {
    pub root: StateRoot,

    pub mode: RuntimeMode,

    pub cluster: Arc<Service>,

    pub controller: Channel,

    pub cache: ArtifactCache,

    pub commits: Arc<Commits>,

    pub uploads: Arc<Semaphore>,

    pub keyring: Keyring,

    pub leadership: Leadership,

    pub api_listen: Option<SocketAddr>,

    pub ssh_listen: Option<SocketAddr>,

    pub mcp: Arc<dyn Mcp>,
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
        session_permits: Arc::new(Semaphore::new(session::MAX_ACTIVE)),
        copies: Arc::new(Semaphore::new(copy::MAX_ACTIVE)),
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
        leadership: config.leadership,
        sign_ins: Arc::default(),
        mcp: config.mcp,
        loopback: Arc::default(),
        caller: None,
    };
    // The network listener, edges, and the MCP tools' loopback serve one
    // router; `streams` ends the connections that edges, workers, and the
    // loopback open when the API stops.
    let forwarded = router(state.clone(), Transport::Forwarded);
    let network_app = router(state.clone(), Transport::Network);
    let streams = CancellationToken::new();
    state.loopback.attach(network_app.clone(), streams.clone());
    state
        .cluster
        .attach_api(Arc::new(project_api::Forwarded::new(
            forwarded,
            network_app.clone(),
            streams.clone(),
        )));
    let network = {
        let (flag, state, app) = (config.api_listen, state.clone(), network_app);
        ServiceTask::<Error>::spawn("network API", move |stop| async move {
            serve_network(flag, state, app, stop).await;
            Ok(())
        })
    };
    let gateway = config.ssh_listen.map(|address| {
        let state = state.clone();
        ServiceTask::<Error>::spawn("SSH gateway", move |stop| async move {
            ssh::serve(address, state, stop).await;
            Ok(())
        })
    });
    let cluster = Arc::clone(&state.cluster);
    let loopback = Arc::clone(&state.loopback);
    let app = router(state, Transport::Unix);
    let result = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<PeerSocket>(),
    )
    .with_graceful_shutdown(shutdown)
    .await;
    // The routers the cluster and the loopback hold keep the API's state, and
    // through it the control actor's channel, which must close for the daemon
    // to stop.
    streams.cancel();
    cluster.detach_api();
    loopback.detach();
    network.shutdown().await?;
    if let Some(gateway) = gateway {
        gateway.shutdown().await?;
    }
    Ok(result?)
}

// Serves the network API on the daemon's `--api-listen` address or else the one
// stored with its membership by `cluster init` or `node join-controller`.
async fn serve_network(
    flag: Option<SocketAddr>,
    state: ApiState,
    app: Router,
    stop: CancellationToken,
) {
    let node = match Identity::load(&state.root) {
        Ok(identity) => identity.node,
        Err(error) => {
            diagnostic::error!("network API: {}", error.report());
            return;
        }
    };
    let address = if let Some(address) = flag {
        address
    } else {
        tokio::select! {
            address = stored_api(&state, node) => address,
            () = stop.cancelled() => return,
        }
    };
    let listener = match tls::Listener::bind(address, state.cluster.signatory()).await {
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

        time::sleep(API_ADDRESS_POLL_INTERVAL).await;
    }
}

// Replaces a stale socket left by a stopped daemon, never a live or foreign one.
pub async fn bind(socket: &Path) -> Result<UnixListener> {
    if let Some(parent) = socket.parent() {
        files::private_directory(parent)?;
    }
    Ok(bind_unserved_socket(socket).await?)
}

// Every API route with its access.
pub(crate) fn routes() -> Routes {
    [
        cluster::routes(),
        keyring::routes(),
        identity::routes(),
        workspaces::routes(),
        networks::routes(),
        ledgers::routes(),
        faults::routes(),
        file_links::routes(),
        secrets::routes(),
        edge::routes(),
        issuers::routes(),
        oidc::routes(),
        sign_in::routes(),
        oauth::routes(),
        mcp::routes(),
        kms::routes(),
        authorities::routes(),
        hooks::routes(),
        kinds::routes(),
        commits::routes(),
        nix_layers::routes(),
        registry_logins::routes(),
        egress::routes(),
        workloads::routes(),
        groups::routes(),
        health::routes(),
        volumes::routes(),
        images::routes(),
        bundles::routes(),
        instances::routes(),
        cache::routes(),
        checkpoints::routes(),
        forks::routes(),
        relocations::routes(),
        datasets::routes(),
        buckets::routes(),
        pools::routes(),
        functions::routes(),
        durables::routes(),
        scripts::routes(),
        projects::routes(),
        profiles::routes(),
        grants::routes(),
        usage::routes(),
        log_sinks::routes(),
        metrics::routes(),
        events::routes(),
        top::routes(),
        activity::routes(),
    ]
    .into_iter()
    .fold(Routes::new(), Routes::merge)
}

fn router(state: ApiState, transport: Transport) -> Router {
    let authenticating = state.clone();
    let recording = state.clone();
    let following = state.clone();
    let (router, rules) = routes().into_parts();
    let gate = Gate {
        transport,
        rules: Arc::new(rules),
    };
    let leaders = Arc::new(Leaders::default());
    router
        // Inside authentication, so it sees the caller.
        .route_layer(middleware::from_fn(move |request, next| {
            activity::record(recording.clone(), request, next)
        }))
        // A route layer sees the matched route, which the permission table keys on.
        .route_layer(middleware::from_fn(move |request, next| {
            access::authenticate(authenticating.clone(), gate.clone(), request, next)
        }))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BODY_BYTES))
        .layer(middleware::from_fn(require_version))
        .layer(middleware::from_fn(move |request, next| {
            mark_follower(following.clone(), Arc::clone(&leaders), request, next)
        }))
        .with_state(state)
}

// Consensus members keep their node for as long as they are members, so the
// lookup is cached.
#[derive(Default)]
struct Leaders(Mutex<HashMap<u64, NodeId>>);

impl Leaders {
    async fn node(&self, state: &ApiState, member: u64) -> Option<NodeId> {
        if let Some(node) = sync::lock(&self.0).get(&member) {
            return Some(*node);
        }

        let node = state
            .controller
            .call(MemberNode { member })
            .await
            .ok()
            .flatten()?;
        sync::lock(&self.0).insert(member, node);
        Some(node)
    }
}

async fn mark_follower(
    state: ApiState,
    leaders: Arc<Leaders>,
    request: Request,
    next: Next,
) -> Response {
    let mut response = next.run(request).await;
    let leadership = &state.leadership;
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
