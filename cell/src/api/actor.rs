use std::{
    fmt::Display,
    path::PathBuf,
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};

use serde_json::Value;

use super::{Action, Message, PoolAction, egress, pools};
use crate::{
    api::{
        attachments::select,
        control::{dispatch, refresh_admission},
    },
    autoscale, checkpoint, cluster,
    controller::Context,
    error::{Error, Result},
    guest::children,
    job, management, pool,
    preparation::Images,
    pruning, publication, pull, restart, runs,
    secrets::HostKey,
    store::ControllerStore,
    template, volume,
    worker::{Worker, admission::Reservations},
    workload, workspace,
};

const RECONCILE_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) struct Actor {
    pub root: PathBuf,
    pub worker: Worker,
    pub store: ControllerStore,
    pub images: Images,
    pub management: management::Controller,
    pub publishers: publication::Controller,
    pub volumes: volume::Controller,
    pub pulls: pull::Controller,
    pub pruner: pruning::Controller,
    pub workspaces: workspace::Controller,
    pub secret_key: Option<Arc<HostKey>>,

    pub key_checked: bool,
    pub autoscale: autoscale::controller::Controller,
    pub templates: template::Controller,
    pub pool_claims: pools::Pending,

    pub leading: bool,
}

fn report<T, E: Display>(step: &str, result: Result<T, E>) {
    if let Err(error) = result {
        eprintln!("{step}: {error}");
    }
}

impl Actor {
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
                let _ = reply.send(selection);
            }
            Message::ManagementState { id, reply } => {
                let _ = reply.send(self.management.state(id));
            }
            Message::ManagementClose {
                id,
                disposal,
                reply,
            } => {
                let _ = reply.send(self.management.close(id, disposal));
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
                    let all = self.store.list_instances()?;
                    self.worker.configure_peer_profile(&config, &all)
                });
                let _ = reply.send(result);
            }
        }
    }

    fn api(&mut self, action: Action, reply: tokio::sync::oneshot::Sender<Result<Value, Error>>) {
        let claim = match &action {
            Action::Pool(PoolAction::Claim { request, .. }) => Some(request.request_id),
            _ => None,
        };
        if claim.is_some() && reply.is_closed() {
            // No claim was accepted before this connection disappeared.
            return;
        }

        if claim.is_some() && self.pool_claims.full() {
            let _ = reply.send(Err(Error::busy("pool reply queue is full")));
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
        let mut context = match Context::create(root.as_path(), store, worker) {
            Ok(context) => context,
            Err(error) => {
                eprintln!("controller clock: {error}");
                return;
            }
        };
        report("service publications", publishers.poll(&mut context));
        report("guest children", children::reap(context.store));
        report("cache pruning", pruner.poll(images));
        context.worker.reserve_acquisitions(pulls.reservations());
        let helpers = refresh_admission(
            context.root,
            context.worker,
            context.store,
            images,
            management,
        );
        let instances = context.store.list_instances();
        if let Err(error) = &instances {
            eprintln!("registry admission: {error}");
        }

        report(
            "registry acquisition",
            pulls.poll(
                &mut context,
                images,
                instances.as_deref().ok(),
                secret_key.as_deref(),
            ),
        );
        context.worker.reserve_acquisitions(pulls.reservations());
        if let Err(error) = &helpers {
            eprintln!("shared resource reservations: {error}");
        }

        report("run acquisition", runs::poll(&mut context, images, pulls));
        report(
            "job-group reconciliation",
            job::group::controller::poll(&mut context),
        );
        report(
            "revision acquisition",
            workload::sources::poll(&mut context, images, pulls),
        );
        report(
            "workload reconciliation",
            workload::controller::poll(&mut context, management),
        );
        report(
            "remote management expiry",
            context.store.expire_management(context.unix_ms),
        );
        report("file management", management.poll(context.worker));
        report("volume provisioning", volumes.poll(&mut context));
        report(
            "workspace storage reconciliation",
            workspaces.poll(&mut context),
        );
        report(
            "job reconciliation",
            job::controller::poll(&mut context, management),
        );
        report(
            "checkpoint reconciliation",
            checkpoint::controller::poll(&mut context),
        );
        report("filesystem templates", templates.poll(&mut context));
        report(
            "worker reconciliation",
            context.worker.reconcile(context.store),
        );
        match pool_claims.cancel_disconnected(context.store) {
            // Failed cancellation must not allow an unowned waiter to dispatch.
            Err(error) => eprintln!("sandbox pool cancellation: {error}"),
            Ok(()) => {
                report(
                    "sandbox pool reconciliation",
                    pool::controller::poll(&mut context),
                );
                report("sandbox pool replies", pool_claims.finish(context.store));
            }
        }

        report("service publications", publishers.poll(&mut context));
        report(
            "attempt history collection",
            context.worker.collect_history(context.store),
        );
        report("autoscale reconciliation", autoscale.poll(&mut context));
        report(
            "automatic restart",
            restart::controller::poll(&mut context, management),
        );
        if let Ok(helpers) = helpers {
            let reserved = Reservations {
                memory_mib: publication_memory,
                disk_bytes: 0,
            };
            report(
                "image reconciliation",
                context
                    .store
                    .list_instances()
                    .map_err(Error::from)
                    .and_then(|instances| context.worker.reservations(&instances, None))
                    .and_then(|applications| {
                        Ok(images.reconcile(applications + helpers + reserved)?)
                    }),
            );
        }
    }
}
