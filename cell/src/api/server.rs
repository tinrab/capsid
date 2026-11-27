use std::{
    collections::HashSet,
    env,
    fs::{self, File, TryLockError},
    future,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, mpsc},
    thread,
};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Request},
    http::{HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use rustix::fs::{FileTypeExt, MetadataExt};
use serde::Serialize;
use tokio::{signal::unix::SignalKind, sync::Semaphore};
use cell_model::api::{FOLLOWER_HEADER, VERSION_HEADER};
use cell_model::RuntimeMode;

use super::{
    ApiState, DaemonOptions, ExecutionHandle, Message, PeerSocket, UPLOAD_CONCURRENCY,
    actor::Actor, cache, checkpoints, cluster, egress, groups, images, instances,
    ledgers, networks, pools, registry_logins, secrets, templates, volumes, workloads, workspaces,
};
use crate::{
    cluster::{
        Service,
        controllers::{ControllerConnections, RaftPeers},
    },
    error::{Error, Result},
    host,
    host::StateLayout,
    management::Disposal,
    preparation::Images,
    private_network::GatewayKind,
    pruning, pull, recovery,
    secrets::HostKey,
    storage::ArtifactCache,
    store::{Authority, ControllerStore, Leadership},
    template, versions,
    worker::{DriverPaths, PrivateGateway, Worker, WorkerConfig},
    workload,
};

const CONTROL_QUEUE: usize = 128;

const MAX_EGRESS_CALLS: usize = 16;

const MAX_REQUEST_BODY_BYTES: usize = 64 * 1024;

pub async fn serve(
    root: PathBuf,
    socket: PathBuf,
    mode: RuntimeMode,
    paths: DriverPaths,
    options: DaemonOptions,
) -> Result<()> {
    let lock = lock_state(&root)?;
    let root = fs::canonicalize(root)?;
    let secret_key = load_secret_key(options.secret_key_file.as_deref(), &root)?;
    let secret_key_configured = secret_key.is_some();
    recovery::check(&root)?;
    crate::cluster::check_standalone(&root)?;
    crate::store::check_controller_binding(&root)?;
    // Preserve the existing formatter upgrade fence before either DB migrates.
    let authority = Authority::start(
        &root.controller_db(),
        RaftPeers(Arc::new(ControllerConnections::new(&root))),
    )?;
    let store = ControllerStore::open(&root.controller_db())?;
    let leadership = authority.leadership();
    let key_checked = match &secret_key {
        Some(key) => store.check_secret_key(key)?,
        None => true,
    };
    let workspace_gateway = crate::workspace::gateway::Service::start(
        root.clone(),
        mode,
        crate::workspace::gateway::Endpoint::Local(socket.clone()),
    );
    let guest_gateway = crate::guest::gateway::Service::start(
        root.clone(),
        mode,
        crate::guest::gateway::Endpoint::Local(socket.clone()),
    );
    let mut worker = Worker::open(WorkerConfig {
        network: options.network,
        workspace_gateway: Some(workspace_gateway.handle()),
        guest_gateway: Some(guest_gateway.handle()),
        private_gateway: Some(PrivateGateway {
            kind: GatewayKind::ControllerApi,
            socket: absolute(&socket)?,
        }),
        private_networks: store.list_private_networks()?,
        secret_key: secret_key.clone(),
        ..WorkerConfig::new(root.clone(), mode, paths.clone())
    })?;
    worker.bind_controller(&store)?;
    let cluster = Arc::new(Service::default());
    recovery::check_worker_history(&root)?;
    let cache = ArtifactCache::configure(&root, options.cache_limit_bytes)?;
    let mut images = Images::open(
        root.clone(),
        options.guest_assets.as_deref(),
        mode,
        paths.clone(),
        options.builder_concurrency,
    )?;
    let management = crate::management::Controller::open(
        &root,
        mode,
        paths.clone(),
        images.management_runtime(),
        Disposal::Release,
    )?;
    let publishers = workload::Publishers::open(&root, paths.cell.clone())?;
    let volumes = crate::volume::Controller::open(&root, paths.cell, mode, paths.docker.as_ref())?;
    let pulls = pull::Controller::open(&root, options.registry)?;
    worker.reserve_publications(store.publication_memory_mib()?);
    let mut pruner = pruning::Controller::open(&root)?;
    pruner.recover(&store, &mut images)?;
    let listener = bind_socket(&socket).await?;
    cluster.resume(&root, worker.inspect_node()?.id).await?;
    let (sender, receiver) = mpsc::sync_channel::<Message>(CONTROL_QUEUE);
    let sender = Arc::new(sender);
    let commits = store.ledger_commits();
    cluster.attach_execution(ExecutionHandle {
        sender: Arc::downgrade(&sender),
        commits: Arc::clone(&commits),
    });
    let workspaces = crate::workspace::Controller::new(
        tokio::runtime::Handle::current(),
        Arc::clone(&cluster.attachments),
    );
    let actor = Actor {
        root: root.clone(),
        worker,
        store,
        images,
        management,
        publishers,
        volumes,
        pulls,
        pruner,
        workspaces,
        secret_key,
        key_checked,
        autoscale: workload::autoscale::Controller::new(),
        templates: template::Controller::new(),
        pool_claims: pools::Pending::default(),
        leading: false,
    };
    let actor = thread::spawn(move || actor.run(receiver));
    let uploads = Arc::new(Semaphore::new(UPLOAD_CONCURRENCY as usize));
    let draining_uploads = Arc::clone(&uploads);
    let state = ApiState {
        secret_key_configured,
        cluster: Arc::clone(&cluster),
        root: Arc::new(root),
        sender,
        uploads,
        sessions: Arc::new(Semaphore::new(cell_protocol::session::MAX_ACTIVE)),
        copies: Arc::new(Semaphore::new(cell_protocol::copy::MAX_ACTIVE)),
        egress_calls: Arc::new(Semaphore::new(MAX_EGRESS_CALLS)),
        management_attachments: Arc::new(Mutex::new(HashSet::new())),
        mode,
        cache,
        commits,
    };
    let app = router(state, leadership);
    let result = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<PeerSocket>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await;
    cluster.shutdown().await;
    workspace_gateway.shutdown().await;
    guest_gateway.shutdown().await;
    drain(&draining_uploads, &socket, actor).await?;
    drop(authority);
    drop(lock);
    Ok(result?)
}

fn absolute(socket: &Path) -> Result<PathBuf> {
    if socket.is_absolute() {
        return Ok(socket.to_owned());
    }
    Ok(env::current_dir()?.join(socket))
}

async fn drain(
    uploads: &Arc<Semaphore>,
    socket: &Path,
    actor: thread::JoinHandle<()>,
) -> Result<()> {
    // A cancelled handler can leave a blocking cache reservation or fallocate
    // task running. Keep the daemon lock until those tasks relinquish their
    // permits, so a replacement daemon cannot forget their future disk budget.
    let _uploads_drained = Arc::clone(uploads)
        .acquire_many_owned(UPLOAD_CONCURRENCY)
        .await
        .map_err(|_| Error::internal("upload admission stopped before shutdown drain"))?;
    let _ = fs::remove_file(socket);
    actor
        .join()
        .map_err(|_| Error::internal("control worker panicked"))
}

fn lock_state(root: &Path) -> Result<File> {
    host::private_directory(root)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("daemon.lock"))?;
    lock.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => Error::busy("another daemon owns this state directory"),
        TryLockError::Error(error) => error.into(),
    })?;
    Ok(lock)
}

fn load_secret_key(path: Option<&Path>, root: &Path) -> Result<Option<Arc<HostKey>>> {
    let Some(path) = path else {
        return Ok(None);
    };
    if fs::canonicalize(path)?.starts_with(root) {
        return Err(Error::invalid(
            "managed secret key must be outside the node state directory",
        ));
    }
    Ok(Some(Arc::new(HostKey::load(path)?)))
}

// Replaces a stale socket left by a stopped daemon, never a live or foreign one.
async fn bind_socket(socket: &Path) -> Result<tokio::net::UnixListener> {
    if let Some(parent) = socket.parent() {
        host::private_directory(parent)?;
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

    let listener = tokio::net::UnixListener::bind(socket)?;
    fs::set_permissions(socket, fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

fn router(state: ApiState, leadership: Leadership) -> Router {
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
        .merge(instances::routes())
        .merge(cache::routes())
        .merge(checkpoints::routes())
        .merge(templates::routes())
        .merge(pools::routes())
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BODY_BYTES))
        .layer(middleware::from_fn(require_version))
        .layer(middleware::from_fn(move |request, next| {
            mark_follower(leadership.clone(), request, next)
        }))
        .with_state(state)
}

async fn shutdown_signal() {
    let mut terminate = tokio::signal::unix::signal(SignalKind::terminate()).ok();
    let terminated = async {
        match &mut terminate {
            Some(signal) => {
                signal.recv().await;
            }
            None => future::pending::<()>().await,
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        () = terminated => {}
    }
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
    if version.is_some_and(|value| value.to_str().ok() != Some(&versions::API.to_string())) {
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
