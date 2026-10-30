//! Listener setup, actor ownership, reconciliation, and shutdown.

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Request},
    http::{HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};

use super::{
    Action, ApiError, ApiState, DaemonOptions, ExecutionHandle, Message, PeerSocket,
    UPLOAD_CONCURRENCY, VERSION, VERSION_HEADER, attempt, attempts, autoscale_queue,
    autoscale_queue_mutation, autoscale_queue_report, cache_usage, cancel_run, checkpoints,
    cluster_controller_remove, cluster_controllers, cluster_drain, cluster_drain_status,
    cluster_fence_proxy, cluster_info, cluster_initialize, cluster_networking, cluster_nodes,
    cluster_peers, cluster_proxy_ownership, cluster_recover, cluster_relays, cluster_replace_peer,
    cluster_resume_node, cluster_revoke, cluster_token, copy_files, create, deploy_workload,
    egress, exec, exec_session, exec_status, health, image_inspect, image_list, import,
    import_image, inspect, job_groups, job_retry, job_run, job_runs, ledgers, list, logs,
    node_inspect, operation, peer, pools, preparation, private_network, prune, prune_status,
    pull_image, pull_status, release_transfer, remove, run, run_status, secrets, session_attach,
    start, stop, tcp, templates, upload, volume_create, volume_inspect, volume_list, volume_remove,
    workload_autoscale, workload_inspect, workload_list, workload_remove, workload_revisions,
    workload_rollback, workload_scale, workspaces,
};
use crate::{
    admission::Reservations,
    api::{
        FOLLOWER_HEADER,
        attachments::select,
        control::{dispatch, refresh_admission},
    },
    autoscale::runtime::Runtime,
    cluster::Service,
    guest::children,
    host,
    management::Recovery,
    preparation::ImageJobs,
    pruning::Pruner,
    pull::PullJobs,
    recovery, runs,
    secrets::HostKey,
    storage::ArtifactCache,
    store::{ControllerStore, Leadership, StoreError},
    supervisor::{self, RuntimeMode},
    worker::{DriverPaths, Worker},
    workload::sources,
};
use rustix::fs::{FileTypeExt, MetadataExt};
use serde_json::Value;
use std::{
    collections::HashSet,
    env,
    fs::{self, File},
    future, io,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

/// How often the state actor reconciles, between handling messages.
const RECONCILE_INTERVAL: Duration = Duration::from_millis(50);

/// Serve a protected Unix socket; shutdown leaves independent VMs running.
pub async fn serve(
    root: PathBuf,
    socket: PathBuf,
    mode: RuntimeMode,
    paths: DriverPaths,
    options: DaemonOptions,
) -> io::Result<()> {
    supervisor::private_directory(&root)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("daemon.lock"))?;
    lock.try_lock()
        .map_err(|e| io::Error::other(format!("another daemon owns this state directory: {e}")))?;
    let root = fs::canonicalize(root)?;
    let secret_key = options
        .secret_key_file
        .as_deref()
        .map(|path| {
            if fs::canonicalize(path)?.starts_with(&root) {
                return Err(io::Error::other(
                    "managed secret key must be outside the node state directory",
                ));
            }
            HostKey::load(path)
        })
        .transpose()?;
    let secret_key = secret_key.map(Arc::new);
    let secret_key_configured = secret_key.is_some();
    recovery::check(&root)?;
    crate::cluster::check_standalone(&root)?;
    crate::store::check_controller_binding(&root).map_err(io::Error::other)?;
    // Preserve the existing formatter upgrade fence before either DB migrates.
    let mut store = ControllerStore::open(&root.join("controller.db")).map_err(io::Error::other)?;
    let leadership = store.leadership();
    let mut key_checked = match &secret_key {
        Some(key) => store.check_secret_key(key).map_err(io::Error::other)?,
        None => true,
    };
    let mut worker = Worker::open(root.clone(), mode, paths.clone())?;
    let workspace_gateway = crate::workspace::gateway::Service::start(
        root.clone(),
        mode,
        crate::workspace::gateway::Endpoint::Local(socket.clone()),
    );
    worker.configure_workspace_gateway(workspace_gateway.handle());
    let guest_gateway = crate::guest::gateway::Service::start(
        root.clone(),
        mode,
        crate::guest::gateway::Endpoint::Local(socket.clone()),
    );
    worker.configure_guest_gateway(guest_gateway.handle());
    worker.bind_controller(&store)?;
    worker.configure_private_networks(store.private_networks().map_err(io::Error::other)?);
    worker.configure_private_api(if socket.is_absolute() {
        socket.clone()
    } else {
        env::current_dir()?.join(&socket)
    });
    worker.configure_secret_key(secret_key.clone());
    let cluster = Arc::new(Service::default());
    recovery::check_worker_history(&root)?;
    worker.configure_network(options.network)?;
    let cache = ArtifactCache::configure(&root, options.cache_limit_bytes)?;
    let mut images = ImageJobs::open(
        root.clone(),
        options.guest_assets.as_deref(),
        mode,
        paths.clone(),
        options.builder_concurrency,
    )?;
    let mut management = crate::management::Jobs::open(
        &root,
        mode,
        paths.clone(),
        images.management_runtime(),
        Recovery::Release,
    )?;
    let mut publishers = crate::publication::Jobs::open(&root, paths.cell.clone())?;
    let mut volumes = crate::volume_jobs::Jobs::open(&root, paths.cell, mode)?;
    let mut pulls = PullJobs::open(&root, options.registry)?;
    worker.reserve_publications(store.publication_memory_mib().map_err(io::Error::other)?);
    let mut pruner = Pruner::open(&root)?;
    pruner.recover(&store, &mut images)?;
    if let Some(parent) = socket.parent() {
        supervisor::private_directory(parent)?;
    }
    if socket.exists() {
        let metadata = fs::symlink_metadata(&socket)?;
        if !metadata.file_type().is_socket()
            || metadata.uid() != rustix::process::geteuid().as_raw()
        {
            return Err(io::Error::other(
                "API path already exists and is not an owned Unix socket",
            ));
        }
        if tokio::net::UnixStream::connect(&socket).await.is_ok() {
            return Err(io::Error::other(
                "the requested API socket is already served",
            ));
        }
        fs::remove_file(&socket)?;
    }
    let listener = tokio::net::UnixListener::bind(&socket)?;
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600))?;
    cluster.resume(&root, worker.inspect_node()?.id).await?;
    let (sender, receiver) = mpsc::sync_channel::<Message>(128);
    let sender = Arc::new(sender);
    let commits = store.ledger_commits();
    cluster.attach_execution(ExecutionHandle {
        sender: Arc::downgrade(&sender),
        commits: Arc::clone(&commits),
    });
    let mut workspaces = crate::workspace::runtime::Jobs::new(
        tokio::runtime::Handle::current(),
        Arc::clone(&cluster.attachments),
    );
    let actor_root = root.clone();
    let actor = thread::spawn(move || {
        let mut autoscale = Runtime::new();
        let mut templates = crate::template::runtime::Jobs::new();
        let mut pool_claims = pools::Pending::default();
        let mut leading = false;
        let mut reconciled = Instant::now();
        loop {
            match receiver.recv_timeout(RECONCILE_INTERVAL) {
                Ok(Message::EgressCredential { request, reply }) => {
                    let result =
                        egress::credential_value(&worker, &store, secret_key.as_deref(), &request);
                    let _ = reply.send(result);
                }
                Ok(Message::Attachment {
                    target,
                    attempt,
                    purpose,
                    reply,
                }) => {
                    let _ = reply.send(
                        select(&store, &actor_root, &target, attempt, purpose)
                            .map_err(ApiError::from),
                    );
                }
                Ok(Message::ManagementState { id, reply }) => {
                    let _ = reply.send(management.state(id).map_err(ApiError::from));
                }
                Ok(Message::ManagementClose { id, release, reply }) => {
                    let _ = reply.send(management.close(id, release).map_err(ApiError::from));
                }
                Ok(Message::Api { action, reply }) => {
                    let claim = match action.as_ref() {
                        Action::PoolClaim(_, request) => Some(request.request_id),
                        _ => None,
                    };
                    if claim.is_some() && reply.is_closed() {
                        // No claim was accepted before this connection disappeared.
                    } else if claim.is_some() && pool_claims.full() {
                        let _ = reply.send(Err(ApiError(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "pool reply queue is full".into(),
                        )));
                    } else {
                        let result = dispatch(
                            *action,
                            &actor_root,
                            &mut worker,
                            &mut store,
                            &mut images,
                            &mut pruner,
                            &mut pulls,
                            &mut management,
                            secret_key.as_deref(),
                        );
                        if let (Some(request), Ok(value)) = (claim, &result)
                            && matches!(
                                value
                                    .get("state")
                                    .and_then(|state| state.get("kind"))
                                    .and_then(Value::as_str),
                                Some("waiting" | "reserved")
                            )
                        {
                            pool_claims.hold(request, reply);
                        } else {
                            // Accepted mutations and committed claims remain replayable.
                            let _ = reply.send(result);
                        }
                    }
                }
                Ok(Message::Worker { request, reply }) => {
                    let _ = reply.send(crate::cluster::execute_control(
                        &actor_root,
                        &mut store,
                        request,
                        secret_key.as_deref(),
                    ));
                }
                Ok(Message::PeerProfile { config, reply }) => {
                    let result =
                        refresh_admission(&actor_root, &mut worker, &store, &images, &management)
                            .and_then(|_| {
                                let all = store.list().map_err(io::Error::other)?;
                                worker.configure_peer_profile(&config, &all)
                            });
                    let _ = reply.send(result);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
            // Reconcile on an interval, not after every message: under load one
            // pass costs tens of milliseconds, which every guest call would wait.
            if reconciled.elapsed() < RECONCILE_INTERVAL {
                continue;
            }
            reconciled = Instant::now();
            // A joining controller verifies its secret key once the replicated
            // binding arrives; a mismatched key can never decrypt.
            if !key_checked && let Some(key) = &secret_key {
                match store.check_secret_key(key) {
                    Ok(bound) => key_checked = bound,
                    Err(error) => {
                        eprintln!("managed secret key differs from the cluster's: {error}");
                        key_checked = true;
                    }
                }
            }
            // Only the leading controller reconciles; a follower applies the
            // leader's changes and would only fail to write its own.
            if !store.is_leader() {
                leading = false;
                if let Err(error) = publishers.withdraw() {
                    eprintln!("service publications: {error}");
                }
                continue;
            }
            if !leading {
                // Waiters accepted under an earlier leader resume here.
                if let Err(error) = store.recover_pool_waiters() {
                    eprintln!("pool waiter recovery: {error}");
                    continue;
                }
                leading = true;
            }
            if let Err(error) = store.promote_controllers() {
                eprintln!("controller promotion: {error}");
            }
            let publication_memory = match store.publication_memory_mib() {
                Ok(memory) => memory,
                Err(error) => {
                    eprintln!("service publication reservations: {error}");
                    continue;
                }
            };
            worker.reserve_publications(publication_memory);
            if let Err(error) = publishers.poll(&mut store) {
                eprintln!("service publications: {error}");
            }
            if let Err(error) = children::reap(&mut store) {
                eprintln!("guest children: {error}");
            }
            if let Err(error) = pruner.poll(&mut images) {
                eprintln!("cache pruning: {error}");
            }
            worker.reserve_acquisitions(pulls.reservations());
            let helpers = refresh_admission(&actor_root, &mut worker, &store, &images, &management);
            let instances = store.list();
            if let Err(error) = &instances {
                eprintln!("registry admission: {error}");
            }
            if let Err(error) = pulls.poll(&mut images, &mut worker, instances.as_deref().ok()) {
                eprintln!("registry acquisition: {error}");
            }
            worker.reserve_acquisitions(pulls.reservations());
            if let Err(error) = &helpers {
                eprintln!("shared resource reservations: {error}");
            }
            if let Err(error) =
                runs::poll(&actor_root, &mut worker, &mut store, &images, &mut pulls)
            {
                eprintln!("run acquisition: {error}");
            }
            if let Err(error) = crate::job_group::runtime::poll(&worker, &mut store) {
                eprintln!("job-group reconciliation: {error}");
            }
            if let Err(error) = sources::poll(&actor_root, &mut store, &images, &mut pulls) {
                eprintln!("revision acquisition: {error}");
            }
            if let Err(error) =
                crate::workload::runtime::poll(&actor_root, &mut worker, &mut store, &management)
            {
                eprintln!("workload reconciliation: {error}");
            }
            if let Err(error) = host::unix_millis()
                .map_err(StoreError::from)
                .and_then(|now| store.expire_management(now))
            {
                eprintln!("remote management expiry: {error}");
            }
            if let Err(error) = management.poll(&mut worker) {
                eprintln!("file management: {error}");
            }
            if let Err(error) = volumes.poll(&mut store) {
                eprintln!("volume provisioning: {error}");
            }
            if let Err(error) = workspaces.poll(&actor_root, &mut store, &worker) {
                eprintln!("workspace storage reconciliation: {error}");
            }
            if let Err(error) =
                crate::job::runtime::poll_all(&actor_root, &mut worker, &mut store, &management)
            {
                eprintln!("job reconciliation: {error}");
            }
            if let Err(error) = crate::checkpoint::runtime::poll(&actor_root, &mut store, &worker) {
                eprintln!("checkpoint reconciliation: {error}");
            }
            if let Err(error) = templates.poll(&actor_root, &mut store, &worker) {
                eprintln!("filesystem templates: {error}");
            }
            if let Err(error) = worker.reconcile(&mut store) {
                eprintln!("worker reconciliation: {error}");
            }
            if let Err(error) = pool_claims.cancel_disconnected(&mut store) {
                // Failed cancellation must not allow an unowned waiter to dispatch.
                eprintln!("sandbox pool cancellation: {error}");
            } else {
                if let Err(error) = crate::pool::runtime::poll(&actor_root, &worker, &mut store) {
                    eprintln!("sandbox pool reconciliation: {error}");
                }
                if let Err(error) = pool_claims.finish(&store) {
                    eprintln!("sandbox pool replies: {error}");
                }
            }
            if let Err(error) = publishers.poll(&mut store) {
                eprintln!("service publications: {error}");
            }
            if let Err(error) = worker.collect_history(&mut store) {
                eprintln!("attempt history collection: {error}");
            }
            if let Err(error) = autoscale.poll(&actor_root, &mut store) {
                eprintln!("autoscale reconciliation: {error}");
            }
            if let Err(error) =
                crate::restart::runtime::poll(&actor_root, &mut worker, &mut store, &management)
            {
                eprintln!("automatic restart: {error}");
            }
            if let Ok(helpers) = helpers {
                match store
                    .list()
                    .map_err(io::Error::other)
                    .and_then(|instances| worker.reservations(&instances, None))
                    .and_then(|applications| {
                        images.reconcile(
                            applications
                                + helpers
                                + Reservations {
                                    memory_mib: publication_memory,
                                    disk_bytes: 0,
                                },
                        )
                    }) {
                    Ok(()) => {}
                    Err(error) => eprintln!("image reconciliation: {error}"),
                }
            }
        }
    });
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
        egress_calls: Arc::new(Semaphore::new(16)),
        management_attachments: Arc::new(Mutex::new(HashSet::new())),
        mode,
        cache,
        commits,
    };
    let app = Router::new()
        .route("/v1/peer-data/{node}/{peer}", get(peer::data))
        .route("/v1/workspace-data", post(workspaces::data))
        .route("/v1/private/connect", post(private_network::connect))
        .route(
            "/v1/networks",
            get(private_network::list).post(private_network::create),
        )
        .route("/v1/networks/{target}", get(private_network::inspect))
        .route("/v1/networks/{target}/status", get(private_network::status))
        .route(
            "/v1/networks/{target}/remove",
            post(private_network::remove),
        )
        .route("/v1/guest", post(ledgers::guest))
        .route("/v1/ledgers", get(ledgers::list).post(ledgers::create))
        .route("/v1/ledgers/{target}", get(ledgers::inspect))
        .route("/v1/ledgers/{target}/remove", post(ledgers::remove))
        .route("/v1/ledgers/{target}/snapshot", post(ledgers::snapshot))
        .route(
            "/v1/ledgers/{target}/entries",
            get(ledgers::read).post(ledgers::append),
        )
        .route("/v1/secrets", get(secrets::list))
        .route("/v1/egress", get(egress::list).post(egress::put))
        .route("/v1/egress/remove", post(egress::remove))
        .route(
            "/v1/egress/local",
            post(egress::local).layer(DefaultBodyLimit::max(8192)),
        )
        .route(
            "/v1/egress/credential",
            post(egress::credential).layer(DefaultBodyLimit::max(8192)),
        )
        .route("/v1/egress/grants/{id}", get(egress::grant))
        .route("/v1/instances/{target}/egress", get(egress::status))
        .route("/v1/egress/grants/{id}/inspection", get(egress::inspection))
        .route("/v1/egress/grants/{id}/operations", get(egress::operations))
        .route("/v1/egress/grants/{id}/revoke", post(egress::revoke))
        .route("/v1/egress/names/{name}", get(egress::inspect))
        .route(
            "/v1/egress/revisions/{id}/{revision}",
            get(egress::revision),
        )
        .route(
            "/v1/secrets/{name}",
            get(secrets::inspect).post(secrets::put),
        )
        .route("/v1/workloads", get(workload_list).post(deploy_workload))
        .route(
            "/v1/job-groups",
            get(job_groups::list).post(job_groups::create),
        )
        .route("/v1/job-groups/{target}", get(job_groups::inspect))
        .route("/v1/job-groups/{target}/submit", post(job_groups::submit))
        .route("/v1/job-groups/{target}/cancel", post(job_groups::cancel))
        .route("/v1/job-groups/{target}/remove", post(job_groups::remove))
        .route("/v1/workloads/{target}", get(workload_inspect))
        .route("/v1/workloads/{target}/revisions", get(workload_revisions))
        .route("/v1/workloads/{target}/runs", get(job_runs))
        .route("/v1/workloads/{target}/runs/{run}", get(job_run))
        .route("/v1/workloads/{target}/retry", post(job_retry))
        .route("/v1/workloads/{target}/rollback", post(workload_rollback))
        .route("/v1/workloads/{target}/scale", post(workload_scale))
        .route("/v1/workloads/{target}/autoscale", post(workload_autoscale))
        .route(
            "/v1/workloads/{target}/autoscale/queue",
            get(autoscale_queue).post(autoscale_queue_mutation),
        )
        .route(
            "/v1/workloads/{target}/autoscale/queue/report",
            post(autoscale_queue_report),
        )
        .route("/v1/workloads/{target}/remove", post(workload_remove))
        .route("/v1/volumes", get(volume_list).post(volume_create))
        .route(
            "/v1/workspaces",
            get(workspaces::list).post(workspaces::create),
        )
        .route("/v1/workspaces/{target}", get(workspaces::inspect))
        .route("/v1/workspaces/{target}/attach", post(workspaces::attach))
        .route("/v1/workspaces/{target}/remove", post(workspaces::remove))
        .route(
            "/v1/workspace-attachments/{id}",
            get(workspaces::attachment),
        )
        .route(
            "/v1/workspace-attachments/{id}/detach",
            post(workspaces::detach),
        )
        .route("/v1/volumes/{target}", get(volume_inspect))
        .route("/v1/volumes/{target}/remove", post(volume_remove))
        .route("/v1/image-imports", post(import_image))
        .route("/v1/image-catalog", get(image_list))
        .route("/v1/image-catalog/{*name}", get(image_inspect))
        .route("/v1/image-pulls", post(pull_image))
        .route("/v1/image-pulls/{id}", get(pull_status))
        .route("/v1/image-preparations/{id}", get(preparation))
        .route("/v1/health", get(health))
        .route("/v1/node", get(node_inspect))
        .route("/v1/cluster", get(cluster_info).post(cluster_initialize))
        .route("/v1/cluster/tokens", post(cluster_token))
        .route("/v1/cluster/recover", post(cluster_recover))
        .route("/v1/cluster/nodes", get(cluster_nodes))
        .route("/v1/cluster/relays", get(cluster_relays))
        .route("/v1/cluster/peers", get(cluster_peers))
        .route("/v1/cluster/networking", get(cluster_networking))
        .route("/v1/cluster/controllers", get(cluster_controllers))
        .route(
            "/v1/cluster/controllers/{member}/remove",
            post(cluster_controller_remove),
        )
        .route("/v1/cluster/peers/replace", post(cluster_replace_peer))
        .route(
            "/v1/cluster/nodes/{node}/drain",
            get(cluster_drain_status).post(cluster_drain),
        )
        .route("/v1/cluster/nodes/{node}/resume", post(cluster_resume_node))
        .route("/v1/cluster/nodes/{node}/revoke", post(cluster_revoke))
        .route(
            "/v1/cluster/nodes/{node}/proxy-ownership",
            get(cluster_proxy_ownership),
        )
        .route(
            "/v1/cluster/nodes/{node}/fence-proxy",
            post(cluster_fence_proxy),
        )
        .route("/v1/cache", get(cache_usage))
        .route("/v1/cache/prunes", post(prune))
        .route("/v1/cache/prunes/{id}", get(prune_status))
        .route("/v1/transfers/{id}/release", post(release_transfer))
        .route("/v1/artifacts/{id}", put(upload))
        .route("/v1/images/{id}", post(import))
        .route("/v1/instances", post(create).get(list))
        .route("/v1/runs", post(run))
        .route("/v1/runs/{id}", get(run_status))
        .route("/v1/runs/{id}/cancel", post(cancel_run))
        .route("/v1/instances/{target}", get(inspect))
        .route("/v1/instances/{target}/stop", post(stop))
        .route("/v1/instances/{target}/start", post(start))
        .route("/v1/instances/{target}/attempts", get(attempts))
        .route("/v1/instances/{target}/attempts/{attempt}", get(attempt))
        .route("/v1/instances/{target}/remove", post(remove))
        .route(
            "/v1/checkpoints",
            get(checkpoints::list).post(checkpoints::create),
        )
        .route("/v1/checkpoints/{target}", get(checkpoints::inspect))
        .route(
            "/v1/checkpoints/{target}/restore",
            post(checkpoints::restore),
        )
        .route("/v1/checkpoints/{target}/remove", post(checkpoints::remove))
        .route(
            "/v1/templates",
            get(templates::list).post(templates::create),
        )
        .route("/v1/templates/{target}", get(templates::inspect))
        .route("/v1/templates/{target}/remove", post(templates::remove))
        .route("/v1/pools", get(pools::list).post(pools::create))
        .route("/v1/pools/{target}", get(pools::inspect))
        .route("/v1/pools/{target}/mutate", post(pools::mutate))
        .route("/v1/pools/{target}/claim", post(pools::claim))
        .route("/v1/pool-claims/{target}", get(pools::inspect_claim))
        .route("/v1/pool-claims/{target}/cancel", post(pools::cancel_claim))
        .route("/v1/pool-claims/{target}/release", post(pools::release))
        .route("/v1/instances/{target}/exec", post(exec))
        .route("/v1/instances/{target}/files", post(copy_files))
        .route("/v1/instances/{target}/tcp/{port}", get(tcp::attach))
        .route("/v1/instances/{target}/exec-sessions", post(exec_session))
        .route(
            "/v1/instances/{target}/exec-sessions/{id}/attach",
            get(session_attach),
        )
        .route("/v1/instances/{target}/exec/{id}", get(exec_status))
        .route("/v1/instances/{target}/logs", get(logs))
        .route("/v1/operations/{id}", get(operation))
        .layer(DefaultBodyLimit::max(64 * 1024))
        .layer(middleware::from_fn(require_version))
        .layer(middleware::from_fn(move |request, next| {
            mark_follower(leadership.clone(), request, next)
        }))
        .with_state(state);
    let result = axum::serve(listener, app.into_make_service_with_connect_info::<PeerSocket>()).with_graceful_shutdown(async {
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = async { if let Some(signal) = &mut terminate { signal.recv().await; } else { future::pending::<()>().await; } } => {} }
    }).await;
    cluster.shutdown().await;
    workspace_gateway.shutdown().await;
    guest_gateway.shutdown().await;
    // A cancelled handler can leave a blocking cache reservation or fallocate
    // task running. Keep the daemon lock until those tasks relinquish their
    // permits, so a replacement daemon cannot forget their future disk budget.
    let _uploads_drained = draining_uploads
        .acquire_many_owned(UPLOAD_CONCURRENCY)
        .await
        .map_err(|_| io::Error::other("upload admission stopped before shutdown drain"))?;
    let _ = fs::remove_file(socket);
    actor
        .join()
        .map_err(|_| io::Error::other("control worker panicked"))?;
    drop(lock);
    result
}

/// Tell callers when this controller follows: its reads may be stale and it
/// refuses changes. The value names the leader when known.
async fn mark_follower(leadership: Leadership, request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    if leadership.follows()
        && let Ok(value) = HeaderValue::from_str(&leadership.leader_address().unwrap_or_default())
    {
        response.headers_mut().insert(FOLLOWER_HEADER, value);
    }
    response
}

/// Reject callers built against a different API. Internal callers may omit the header.
async fn require_version(request: Request, next: Next) -> Response {
    let version = request.headers().get(VERSION_HEADER);
    if version.is_some_and(|value| value.to_str().ok() != Some(&VERSION.to_string())) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "client and daemon API versions differ; use one build for both"
            })),
        )
            .into_response();
    }
    next.run(request).await
}
