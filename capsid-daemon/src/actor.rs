use std::{
    error::Error as StdError,
    sync::mpsc,
    time::{Duration, Instant},
};

use capsid_bundle as bundle;
use capsid_controller::{Context, Core, Job};
use capsid_error::{Error, Result};
use capsid_guest_gateway::children;
use capsid_host::diagnostic;
use capsid_job::{self as job, runs};
use capsid_placement::reservation::Reservations;
use capsid_preparation::pull;
use capsid_protocol::ErrorReport;
use capsid_relocation::{self as relocation, capture, restart};
use capsid_supervisor::snapshot;
use capsid_volume as volume;
use capsid_workload::{self as workload, pool};
use capsid_workspace_host as workspace;

const RECONCILE_INTERVAL: Duration = Duration::from_millis(50);

// How often the leader deletes records whose removal finished a day ago.
const REAP_INTERVAL: Duration = Duration::from_secs(60);

// How often the leader asks again for the removals a purge needs; each pass
// opens a write for every record left, so it does not run every tick.
const PURGE_INTERVAL: Duration = Duration::from_secs(1);

// How often the leader moves durable sandboxes along: starting, stopping idle
// ones, and removing.
const DURABLE_INTERVAL: Duration = Duration::from_millis(250);

pub(crate) struct Actor {
    pub core: Core,
    pub publishers: workload::publishers::Publishers,
    pub volumes: volume::Controller,
    pub workspaces: workspace::Controller,
    pub autoscale: workload::autoscale::Controller,
    pub templates: relocation::template::Controller,
    pub key_checked: bool,
    pub leading: bool,
    pub bundles_swept: Option<Instant>,
    pub reaped: Option<Instant>,
    pub purged: Option<Instant>,
    pub durables: Option<Instant>,
}

// Whether `interval` passed since `last`, which it then resets.
fn due(last: &mut Option<Instant>, interval: Duration) -> bool {
    if last.is_some_and(|last| last.elapsed() < interval) {
        return false;
    }

    *last = Some(Instant::now());
    true
}

fn report<T, E: StdError>(step: &str, result: Result<T, E>) {
    if let Err(error) = result {
        diagnostic::error!("{step}: {}", error.report());
    }
}

// Adds to the usage buckets, then suspends the projects a budget stops.
fn meter(context: &mut Context<'_>) -> Result<()> {
    if !context.store.sample_usage(context.wall)? {
        return Ok(());
    }

    for transition in context.store.enforce_budgets(context.wall)? {
        let project = &transition.project;
        let reason = project
            .suspension
            .as_ref()
            .and_then(|suspension| suspension.reason.as_deref())
            .unwrap_or_default();
        diagnostic::warning!("suspended project {}: {reason}", project.name);
    }
    Ok(())
}

// Advances each project being purged, with the instances a file-management
// operation holds left for the next pass.
fn purge(context: &mut Context<'_>) -> Result<()> {
    let management = &context.management;
    let removed =
        context
            .store
            .advance_project_removals(context.wall, &context.boot, |instance| {
                management.busy(instance)
            })?;
    for project in removed {
        diagnostic::info!("purged project {}", project.name);
    }
    Ok(())
}

// Removes the code bundles and boot snapshots that nothing references.
fn sweep(context: &Context<'_>) -> Result<()> {
    bundle::sweep(context.root, &context.store.referenced_bundles()?)?;
    snapshot::sweep(context.root)?;
    Ok(())
}

impl Actor {
    pub(crate) fn run(mut self, receiver: mpsc::Receiver<Job>) {
        let mut reconciled = Instant::now();
        loop {
            match receiver.recv_timeout(RECONCILE_INTERVAL) {
                Ok(job) => {
                    job(self.core.context());
                    self.core.store.set_scope(None);
                    self.core.store.set_actor(None);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
            if reconciled.elapsed() >= RECONCILE_INTERVAL {
                reconciled = Instant::now();
                self.reconcile();
            }
        }
    }

    fn reconcile(&mut self) {
        self.check_secret_key();
        if !self.core.store.is_leader() {
            self.leading = false;
            report("service publications", self.publishers.withdraw());
            return;
        }

        if !self.leading {
            // Waiters accepted under an earlier leader resume here.
            if let Err(error) = self.core.store.recover_pool_waiters() {
                diagnostic::error!("pool waiter recovery: {}", error.report());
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

        let Some(key) = &self.core.secret_key else {
            return;
        };
        match self.core.store.check_secret_key(key) {
            Ok(bound) => self.key_checked = bound,
            Err(error) => {
                diagnostic::error!(
                    "managed secret key differs from the cluster's: {}",
                    error.report()
                );
                self.key_checked = true;
            }
        }
    }

    fn lead(&mut self) {
        let Self {
            core,
            publishers,
            volumes,
            workspaces,
            autoscale,
            templates,
            bundles_swept,
            reaped,
            purged,
            durables,
            ..
        } = self;
        report("controller promotion", core.store.promote_controllers());
        let publication_memory = match core.store.publication_memory_mib() {
            Ok(memory) => memory,
            Err(error) => {
                diagnostic::error!("service publication reservations: {}", error.report());
                return;
            }
        };
        core.worker.reserve_publications(publication_memory);
        let mut context = match core.context() {
            Ok(context) => context,
            Err(error) => {
                diagnostic::error!("controller clock: {}", error.report());
                return;
            }
        };
        report("service publications", publishers.poll(&mut context));
        report(
            "guest children",
            children::reap(context.store, context.wall, &context.boot),
        );
        report("cache pruning", context.pruner.poll(context.images));
        if due(bundles_swept, bundle::SWEEP_INTERVAL) {
            report("unused bundles and snapshots", sweep(&context));
        }

        let helpers = context.refresh_admission();
        report("registry acquisition", poll_pulls(&mut context));
        context
            .worker
            .reserve_acquisitions(context.pulls.reservations());
        if let Err(error) = &helpers {
            diagnostic::error!("shared resource reservations: {}", error.report());
        }

        reconcile_controllers(&mut context, volumes, workspaces, templates);
        report(
            "worker reconciliation",
            context.worker.reconcile(context.store),
        );
        reconcile_pools(&mut context);

        report("service publications", publishers.poll(&mut context));
        report(
            "attempt history collection",
            context.worker.collect_history(context.store),
        );
        report("autoscale reconciliation", autoscale.poll(&mut context));
        report("automatic restart", restart::poll(&mut context));
        report("usage metering", meter(&mut context));
        if due(durables, DURABLE_INTERVAL) {
            let worker = &context.worker;
            report(
                "durable sandboxes",
                context.store.advance_durables(context.wall, &|instance| {
                    worker.restart_ready(instance).unwrap_or(false)
                }),
            );
        }

        if due(purged, PURGE_INTERVAL) {
            report("project purge", purge(&mut context));
        }

        if due(reaped, REAP_INTERVAL) {
            report("removed records", context.store.reap_removed(context.wall));
        }

        if let Ok(helpers) = helpers {
            let reserved = Reservations {
                memory_mib: publication_memory,
                disk_bytes: 0,
            };
            report(
                "image reconciliation",
                context
                    .store
                    .all_instances()
                    .map_err(Error::from)
                    .and_then(|instances| context.worker.reservations(&instances, None))
                    .and_then(|applications| {
                        context.images.reconcile(applications + helpers + reserved)
                    }),
            );
        }
    }
}

fn reconcile_controllers(
    context: &mut Context<'_>,
    volumes: &mut volume::Controller,
    workspaces: &mut workspace::Controller,
    templates: &mut relocation::template::Controller,
) {
    report("run acquisition", runs::poll(context));
    report("job-group reconciliation", job::group::poll(context));
    report("revision acquisition", workload::sources::poll(context));
    report("workload reconciliation", workload::poll(context));
    report(
        "remote management expiry",
        context.store.expire_management(context.wall),
    );
    report("file management", context.management.poll(context.worker));
    report(
        "volume provisioning",
        volumes.poll_admitted(context.store, |_, _| Ok(true)),
    );
    report("workspace storage reconciliation", workspaces.poll(context));
    report("job reconciliation", job::poll(context));
    report("checkpoint reconciliation", capture::poll(context));
    report("sandbox moves", relocation::poll(context));
    report("filesystem templates", templates.poll(context));
}

fn reconcile_pools(context: &mut Context<'_>) {
    match context.pool_claims.cancel_disconnected(context.store) {
        // Failed cancellation must not allow an unowned waiter to dispatch.
        Err(error) => diagnostic::error!("sandbox pool cancellation: {}", error.report()),
        Ok(()) => {
            report("sandbox pool reconciliation", pool::poll(context));
            report(
                "sandbox pool replies",
                context.pool_claims.finish(context.store),
            );
        }
    }
}

fn poll_pulls(context: &mut Context<'_>) -> Result<()> {
    let instances = context.store.all_instances();
    if let Err(error) = &instances {
        diagnostic::error!("registry admission: {}", error.report());
    }

    let launch = pull::Launch {
        store: context.store,
        worker: context.worker,
        instances: instances.as_deref().ok(),
        key: context.secret_key,
    };
    context.pulls.poll(context.images, launch)
}
