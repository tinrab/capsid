use std::{
    error::Error as StdError,
    sync::mpsc,
    time::{Duration, Instant},
};

use capsid_bundle as bundle;
use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::{Context, Core, Job};
use capsid_core::{ErrorReport, diagnostic, throttle::Every};
use capsid_error::Result;
use capsid_guest_gateway::children;
use capsid_job::{self as job, group, runs};
use capsid_preparation::pull::{self, AcquisitionAdmission as _};
use capsid_relocation::{self as relocation, capture, restart};
use capsid_store::Requester;
use capsid_supervisor::snapshot;
use capsid_workload::{self as workload, autoscale, pool, publishers::Publishers, sources};
use capsid_workspace_host as workspace;

use crate::{issuers::Issuers, keyring::Sealing};

const RECONCILE_INTERVAL: Duration = Duration::from_millis(50);

// How often the leader deletes records whose removal finished a day ago.
pub(crate) const REAP_INTERVAL: Duration = Duration::from_secs(60);

// How often the leader asks again for the removals a purge needs; each pass
// opens a write for every record left, so it does not run every tick.
pub(crate) const PURGE_INTERVAL: Duration = Duration::from_secs(1);

// How often the leader moves durable sandboxes along: starting, stopping idle
// ones, and removing.
pub(crate) const DURABLE_INTERVAL: Duration = Duration::from_millis(250);

pub(crate) struct Actor {
    pub(crate) core: Core,
    pub(crate) publishers: Publishers,
    pub(crate) workspaces: workspace::Controller,
    pub(crate) autoscale: autoscale::Controller,
    pub(crate) sealing: Sealing,
    pub(crate) leading: bool,
    pub(crate) bundles_swept: Every,
    pub(crate) reaped: Every,
    pub(crate) purged: Every,
    pub(crate) durables: Every,
    pub(crate) issuers: Issuers,
}

// Logs a failed step of the control loop, which goes on with the next one.
pub(crate) fn report<T, E: StdError>(step: &str, result: Result<T, E>) -> Option<T> {
    result
        .map_err(|error| diagnostic::error!("{step}: {}", error.report()))
        .ok()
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

// Advances each project being purged.
fn purge(context: &mut Context<'_>) -> Result<()> {
    let removed = context
        .store
        .advance_project_removals(context.wall, &context.boot)?;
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
                    self.core.store.act_for(Requester::controller());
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
        let leader = self.core.store.is_leader();
        self.sealing
            .poll(&mut self.core.store, &self.core.keyring, leader);
        if !leader {
            self.leading = false;
            report("service publications", self.publishers.withdraw());
            // Builds and pulls it started as a leader may still run beside
            // this host's worker.
            report("shared resource reservations", self.follow());
            return;
        }

        if !self.leading {
            // Waiters accepted under an earlier leader resume here.
            if report(
                "pool waiter recovery",
                self.core.store.recover_pool_waiters(),
            )
            .is_none()
            {
                return;
            }

            self.leading = true;
        }

        self.lead();
    }

    fn follow(&mut self) -> Result<()> {
        let core = &mut self.core;
        core.admission.reserve_images(None);
        core.admission.reserve_publications(0);
        core.admission
            .reserve_acquisitions(core.pulls.reservations());
        core.admission
            .reserve_images(Some(core.images.reservations()?));
        Ok(())
    }

    fn lead(&mut self) {
        let Self {
            core,
            publishers,
            workspaces,
            autoscale,
            bundles_swept,
            reaped,
            purged,
            durables,
            issuers,
            ..
        } = self;
        report("controller promotion", core.store.promote_controllers());
        let Some(mut context) = report("controller clock", core.context()) else {
            return;
        };
        report("shared resource reservations", context.refresh_admission());
        report("service publications", publishers.poll(&mut context));
        report(
            "guest children",
            children::reap(context.store, context.wall, &context.boot),
        );
        report("cache pruning", context.pruner.poll(context.images));
        if bundles_swept.due() {
            report("unused bundles and snapshots", sweep(&context));
        }

        report("registry acquisition", poll_pulls(&mut context));
        context
            .admission
            .reserve_acquisitions(context.pulls.reservations());

        reconcile_controllers(&mut context, workspaces);
        reconcile_pools(&mut context);

        report("service publications", publishers.poll(&mut context));
        report("autoscale reconciliation", autoscale.poll(&mut context));
        report("automatic restart", restart::poll(&mut context));
        report("usage metering", meter(&mut context));
        report("issued credentials", issuers.poll(&mut context));
        if durables.due() {
            report("durable sandboxes", advance_durables(&mut context));
        }

        if purged.due() {
            report("project purge", purge(&mut context));
        }

        if reaped.due() {
            report("removed records", context.store.reap_removed(context.wall));
        }

        // Nothing starts while this host's reservations are unknown.
        if let Some(beside) = context.admission.beside_images() {
            report("image reconciliation", context.images.reconcile(beside));
        }
    }
}

fn advance_durables(context: &mut Context<'_>) -> Result<()> {
    let candidates = placement_candidates(context.root, context.store)?;
    Ok(context.store.advance_durables(context.wall, &candidates)?)
}

fn reconcile_controllers(context: &mut Context<'_>, workspaces: &mut workspace::Controller) {
    report("run acquisition", runs::poll(context));
    report("job-group reconciliation", group::poll(context));
    report("revision acquisition", sources::poll(context));
    report("workload reconciliation", workload::poll(context));
    report(
        "file management expiry",
        context.store.expire_management(context.wall),
    );
    report("workspace storage reconciliation", workspaces.poll(context));
    report("job reconciliation", job::poll(context));
    report("checkpoint reconciliation", capture::poll(context));
    report("sandbox moves", relocation::poll(context));
}

fn reconcile_pools(context: &mut Context<'_>) {
    // Failed cancellation must not allow an unowned waiter to dispatch.
    if report(
        "sandbox pool cancellation",
        context.pool_claims.cancel_disconnected(context.store),
    )
    .is_some()
    {
        report("sandbox pool reconciliation", pool::poll(context));
        report(
            "sandbox pool replies",
            context.pool_claims.finish(context.store),
        );
    }
}

fn poll_pulls(context: &mut Context<'_>) -> Result<()> {
    let launch = pull::Launch {
        store: context.store,
        admission: context.admission,
        keyring: context.keyring,
    };
    context.pulls.poll(context.images, launch)
}
