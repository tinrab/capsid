//! The state actor: the one thread that owns controller state, handles API
//! messages, and reconciles between them.

use std::{
    fmt::Display,
    io,
    path::PathBuf,
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};

use axum::http::StatusCode;
use serde_json::Value;

use super::{Action, ApiError, Message, egress, pools};
use crate::{
    admission::Reservations,
    api::{
        attachments::select,
        control::{dispatch, refresh_admission},
    },
    autoscale::runtime::Runtime,
    checkpoint, cluster,
    guest::children,
    host, job, job_group, management,
    preparation::ImageJobs,
    pruning::Pruner,
    publication,
    pull::{self, PullJobs},
    restart, runs,
    secrets::HostKey,
    store::{ControllerStore, StoreError},
    template, volume_jobs,
    worker::Worker,
    workload, workspace,
};

/// How often the actor reconciles, between handling messages.
const RECONCILE_INTERVAL: Duration = Duration::from_millis(50);

/// Everything the actor owns. Only its thread touches controller state.
pub(super) struct Actor {
    pub root: PathBuf,
    pub worker: Worker,
    pub store: ControllerStore,
    pub images: ImageJobs,
    pub management: management::Jobs,
    pub publishers: publication::Jobs,
    pub volumes: volume_jobs::Jobs,
    pub pulls: PullJobs,
    pub pruner: Pruner,
    pub workspaces: workspace::runtime::Jobs,
    pub secret_key: Option<Arc<HostKey>>,
    /// Whether the managed secret key was checked against the cluster's.
    pub key_checked: bool,
    pub autoscale: Runtime,
    pub templates: template::runtime::Jobs,
    pub pool_claims: pools::Pending,
    /// Whether this controller led during the last pass.
    pub leading: bool,
}

/// Report a failed reconciliation step; the next pass retries it.
fn report<T, E: Display>(step: &str, result: Result<T, E>) {
    if let Err(error) = result {
        eprintln!("{step}: {error}");
    }
}

impl Actor {
    /// Handle messages until every sender is gone, reconciling at most every
    /// `RECONCILE_INTERVAL`: under load one pass costs tens of milliseconds,
    /// which every waiting call would otherwise pay.
    pub fn run(mut self, receiver: mpsc::Receiver<Message>) {
        let mut reconciled = Instant::now();
        loop {
            match receiver.recv_timeout(RECONCILE_INTERVAL) {
                Ok(message) => self.handle(message),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
            if reconciled.elapsed() >= RECONCILE_INTERVAL {
                reconciled = Instant::now();
                self.reconcile();
            }
        }
    }

    fn handle(&mut self, message: Message) {
        match message {
            Message::EgressCredential { request, reply } => {
                let result = egress::credential_value(
                    &self.worker,
                    &self.store,
                    self.secret_key.as_deref(),
                    &request,
                );
                let _ = reply.send(result);
            }
            Message::Attachment {
                target,
                attempt,
                purpose,
                reply,
            } => {
                let selection = select(&self.store, &self.root, &target, attempt, purpose);
                let _ = reply.send(selection.map_err(ApiError::from));
            }
            Message::ManagementState { id, reply } => {
                let _ = reply.send(self.management.state(id).map_err(ApiError::from));
            }
            Message::ManagementClose { id, release, reply } => {
                let _ = reply.send(self.management.close(id, release).map_err(ApiError::from));
            }
            Message::Api { action, reply } => self.api(*action, reply),
            Message::Worker { request, reply } => {
                let _ = reply.send(cluster::execute_control(
                    &self.root,
                    &mut self.store,
                    request,
                    self.secret_key.as_deref(),
                ));
            }
            Message::PeerProfile { config, reply } => {
                let result = refresh_admission(
                    &self.root,
                    &mut self.worker,
                    &self.store,
                    &self.images,
                    &self.management,
                )
                .and_then(|_| {
                    let all = self.store.list().map_err(io::Error::other)?;
                    self.worker.configure_peer_profile(&config, &all)
                });
                let _ = reply.send(result);
            }
        }
    }

    /// Dispatch one API action. A pool claim that must wait for capacity
    /// keeps its reply until the claim is reserved or cancelled.
    fn api(
        &mut self,
        action: Action,
        reply: tokio::sync::oneshot::Sender<Result<Value, ApiError>>,
    ) {
        let claim = match &action {
            Action::PoolClaim(_, request) => Some(request.request_id),
            _ => None,
        };
        if claim.is_some() && reply.is_closed() {
            // No claim was accepted before this connection disappeared.
            return;
        }
        if claim.is_some() && self.pool_claims.full() {
            let _ = reply.send(Err(ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "pool reply queue is full".into(),
            )));
            return;
        }
        let result = dispatch(
            action,
            &self.root,
            &mut self.worker,
            &mut self.store,
            &mut self.images,
            &mut self.pruner,
            &mut self.pulls,
            &mut self.management,
            self.secret_key.as_deref(),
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
            self.pool_claims.hold(request, reply);
        } else {
            // Accepted mutations and committed claims remain replayable.
            let _ = reply.send(result);
        }
    }

    /// One reconciliation pass. Only the leading controller reconciles; a
    /// follower applies the leader's changes and would only fail to write.
    fn reconcile(&mut self) {
        self.check_secret_key();
        if !self.store.is_leader() {
            self.leading = false;
            report("service publications", self.publishers.withdraw());
            return;
        }
        if !self.leading {
            // Waiters accepted under an earlier leader resume here.
            if let Err(error) = self.store.recover_pool_waiters() {
                eprintln!("pool waiter recovery: {error}");
                return;
            }
            self.leading = true;
        }
        self.lead();
    }

    /// A joining controller verifies its secret key once the replicated
    /// binding arrives; a mismatched key can never decrypt.
    fn check_secret_key(&mut self) {
        if self.key_checked {
            return;
        }
        let Some(key) = &self.secret_key else {
            return;
        };
        match self.store.check_secret_key(key) {
            Ok(bound) => self.key_checked = bound,
            Err(error) => {
                eprintln!("managed secret key differs from the cluster's: {error}");
                self.key_checked = true;
            }
        }
    }

    fn lead(&mut self) {
        let Self {
            root,
            worker,
            store,
            images,
            management,
            publishers,
            volumes,
            pulls,
            pruner,
            workspaces,
            autoscale,
            templates,
            pool_claims,
            secret_key,
            ..
        } = self;
        report("controller promotion", store.promote_controllers());
        let publication_memory = match store.publication_memory_mib() {
            Ok(memory) => memory,
            Err(error) => {
                eprintln!("service publication reservations: {error}");
                return;
            }
        };
        worker.reserve_publications(publication_memory);
        report("service publications", publishers.poll(store));
        report("guest children", children::reap(store));
        report("cache pruning", pruner.poll(images));
        worker.reserve_acquisitions(pulls.reservations());
        let helpers = refresh_admission(root, worker, store, images, management);
        let instances = store.list();
        if let Err(error) = &instances {
            eprintln!("registry admission: {error}");
        }
        report(
            "registry acquisition",
            pulls.poll(images, worker, instances.as_deref().ok(), &|reference| {
                pull::registry_login(store, secret_key.as_deref(), reference)
            }),
        );
        worker.reserve_acquisitions(pulls.reservations());
        if let Err(error) = &helpers {
            eprintln!("shared resource reservations: {error}");
        }
        report(
            "run acquisition",
            runs::poll(root, worker, store, images, pulls),
        );
        report(
            "job-group reconciliation",
            job_group::runtime::poll(worker, store),
        );
        report(
            "revision acquisition",
            workload::sources::poll(root, store, images, pulls),
        );
        report(
            "workload reconciliation",
            workload::runtime::poll(root, worker, store, management),
        );
        report(
            "remote management expiry",
            host::unix_millis()
                .map_err(StoreError::from)
                .and_then(|now| store.expire_management(now)),
        );
        report("file management", management.poll(worker));
        report("volume provisioning", volumes.poll(store));
        report(
            "workspace storage reconciliation",
            workspaces.poll(root, store, worker),
        );
        report(
            "job reconciliation",
            job::runtime::poll_all(root, worker, store, management),
        );
        report(
            "checkpoint reconciliation",
            checkpoint::runtime::poll(root, store, worker),
        );
        report("filesystem templates", templates.poll(root, store, worker));
        report("worker reconciliation", worker.reconcile(store));
        match pool_claims.cancel_disconnected(store) {
            // Failed cancellation must not allow an unowned waiter to dispatch.
            Err(error) => eprintln!("sandbox pool cancellation: {error}"),
            Ok(()) => {
                report(
                    "sandbox pool reconciliation",
                    crate::pool::runtime::poll(root, worker, store),
                );
                report("sandbox pool replies", pool_claims.finish(store));
            }
        }
        report("service publications", publishers.poll(store));
        report("attempt history collection", worker.collect_history(store));
        report("autoscale reconciliation", autoscale.poll(root, store));
        report(
            "automatic restart",
            restart::runtime::poll(root, worker, store, management),
        );
        if let Ok(helpers) = helpers {
            report(
                "image reconciliation",
                store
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
                    }),
            );
        }
    }
}
