use std::{
    error::Error as StdError,
    iter,
    sync::mpsc,
    time::{Duration, Instant},
};

use capsid_api::resume_project;
use capsid_artifact::{blob, payload};
use capsid_authority::Changed;
use capsid_bundle as bundle;
use capsid_cluster_registry::placement::{placement_candidates, worker_inventory};
use capsid_controller::{Context, Core, Job};
use capsid_core::{ErrorReport, diagnostic, throttle::Every};
use capsid_error::Result;
use capsid_guest_gateway::children;
use capsid_host::StateRoot;
use capsid_job::{self as job, group, runs};
use capsid_model::{NodeId, WorkloadId, cluster::Labels};
use capsid_preparation::{
    self as preparation,
    pull::{self, AcquisitionAdmission as _},
};
use capsid_relocation::{self as relocation, capture, restart};
use capsid_store::{Requester, Scope, WorkerContact};
use capsid_supervisor::snapshot;
use capsid_worker_journal::WorkerJournal;
use capsid_workload::{
    self as workload, autoscale, functions, pool, publishers::Publishers, sources, wake,
};
use capsid_workspace_host as workspace;

use crate::{
    addresses::Addresses, certificates::Certificates, contacts::Contacts, issuers::Issuers,
    keyring::Sealing,
};

const RECONCILE_INTERVAL: Duration = Duration::from_millis(50);

// A pass handles what changed since the last one. A sweep looks at everything,
// for what no commit announces: time that passed, files, and reports of workers.
pub(crate) const SWEEP_INTERVAL: Duration = Duration::from_secs(1);

// Requests that wait are answered before the next pass, unless they keep coming
// for this long.
const MAX_REQUEST_TIME: Duration = Duration::from_millis(250);

// How often the leader deletes records whose removal or work ended a day ago.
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
    pub(crate) turn: workload::Turn,
    pub(crate) sealing: Sealing,
    pub(crate) leading: bool,
    pub(crate) swept: Every,
    pub(crate) bundles_swept: Every,
    pub(crate) reaped: Every,
    pub(crate) purged: Every,
    pub(crate) durables: Every,
    pub(crate) contacts: Contacts,
    pub(crate) issuers: Issuers,
    pub(crate) certificates: Certificates,
    pub(crate) addresses: Addresses,
}

// Logs a failed step of the control loop, which goes on with the next one.
pub(crate) fn report<T, E: StdError>(step: &str, result: Result<T, E>) -> Option<T> {
    result
        .map_err(|error| diagnostic::error!("{step}: {}", error.report()))
        .ok()
}

// Adds to the usage buckets, then suspends the projects a budget stops and
// resumes those that have room in it again.
fn meter(context: &mut Context<'_>) -> Result<()> {
    let workers = worker_inventory(context.root, context.store)?;
    let settled = workers
        .into_iter()
        .flat_map(|(_, nodes)| nodes)
        .filter_map(|node| Some((node.id, node.report?.settled_at)))
        .collect();
    if !context.store.sample_usage(context.wall, &settled)? {
        return Ok(());
    }

    let enforced = context.store.enforce_budgets(context.wall)?;
    for id in enforced.restored {
        let project = context.store.find_project(id)?;
        let resumed = resume_project(context, project);
        context.store.set_scope(Scope::All);
        let name = resumed?.project.path;
        diagnostic::info!("resumed project {name}, whose budget has room again");
    }

    for transition in enforced.suspended {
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
    let removed = context.store.advance_project_removals(context.wall)?;
    for project in removed {
        diagnostic::info!("purged project {}", project.name);
    }
    Ok(())
}

// Removes the code bundles and boot snapshots that nothing references.
fn sweep_bundles(context: &Context<'_>) -> Result<()> {
    bundle::sweep(context.root, &context.store.referenced_bundles()?)?;
    payload::sweep(context.root, &context.store.call_files()?)?;
    snapshot::sweep(context.root)?;
    Ok(())
}

impl Actor {
    pub(crate) fn run(mut self, receiver: mpsc::Receiver<Job>) {
        let mut reconciled = Instant::now();
        loop {
            let wait = RECONCILE_INTERVAL.saturating_sub(reconciled.elapsed());
            match receiver.recv_timeout(wait) {
                Ok(job) => self.answer(job, &receiver),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }

            if reconciled.elapsed() >= RECONCILE_INTERVAL {
                self.reconcile();
                // Counted from the end, so a slow pass leaves time for requests.
                reconciled = Instant::now();
            }
        }
    }

    fn answer(&mut self, first: Job, waiting: &mpsc::Receiver<Job>) {
        let started = Instant::now();
        for job in iter::once(first).chain(waiting.try_iter()) {
            job(self.core.context());
            self.core.store.act_for(Requester::controller());
            if started.elapsed() >= MAX_REQUEST_TIME {
                break;
            }
        }
    }

    fn reconcile(&mut self) {
        let leader = self.core.store.is_leader();
        self.sealing
            .poll(&mut self.core.store, &self.core.keyring, leader);
        if !leader {
            self.leading = false;
            self.contacts.clear();
            self.addresses.clear();
            self.core.pool_claims.clear();
            report("service publications", self.publishers.withdraw());
            // Builds and pulls it started as a leader may still run beside
            // this host's worker.
            report("shared resource reservations", self.follow());
            return;
        }

        if !self.leading {
            // The cluster listener opens the new epoch on its own time; until
            // then workers look offline here too.
            self.core.store.commits().lead();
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
            turn,
            swept,
            bundles_swept,
            reaped,
            purged,
            durables,
            contacts,
            issuers,
            certificates,
            addresses,
            ..
        } = self;
        report("controller promotion", core.store.promote_controllers());
        let Some(mut context) = report("controller clock", core.context()) else {
            return;
        };
        let commits = context.store.commits();
        let sweep = swept.due();
        let (mut due, room) = (commits.take_workloads(), commits.take_room() || sweep);
        if sweep {
            due = Changed::All;
        }

        let refreshed = if due.is_empty() {
            context.refresh_images()
        } else {
            context.refresh_admission()
        };
        report("shared resource reservations", refreshed);
        report("service publications", publishers.poll(&mut context, &due));
        if sweep {
            report(
                "guest children",
                children::reap(context.store, context.wall),
            );
            report(
                "records of removed objects",
                context.store.remove_owned_by_gone(context.wall),
            );
            report(
                "worker availability",
                workload::observe_workers(&mut context),
            );
            report("shared edge addresses", addresses.observe(&context));
        }

        report("cache pruning", context.pruner.poll(context.images));
        report("image names", context.images.sync_names(context.store));
        if bundles_swept.due() {
            report("unused bundles and snapshots", sweep_bundles(&context));
            report("blobs of buckets on this host", sweep_local_blobs(&context));
        }

        report("registry acquisition", poll_pulls(&mut context));
        context
            .admission
            .reserve_acquisitions(context.pulls.reservations());

        if sweep {
            report("script hosts", script_hosts(&mut context));
        }

        reconcile_controllers(&mut context, workspaces, &due, room, turn);
        if sweep {
            report("moves off workers", relocation::sweep(&mut context));
        }

        reconcile_pools(&mut context);
        let mut called = commits.take_functions();
        if sweep {
            called = Changed::All;
            report("expired calls", context.store.expire_calls(context.wall));
        }

        report(
            "function reconciliation",
            functions::poll(&mut context, &called),
        );

        // Routes follow at once what this pass changed, and the next pass goes on
        // from there.
        let changed = commits.take_workloads();
        commits.workloads_changed(changed.clone());
        due.merge(changed);
        report("service publications", publishers.poll(&mut context, &due));
        report("autoscale reconciliation", autoscale.poll(&mut context));
        report("automatic restart", restart::poll(&mut context, sweep));
        report("usage metering", meter(&mut context));
        report("issued credentials", issuers.poll(&mut context));
        report("edge certificates", certificates.poll(&mut context));
        if durables.due() {
            report(
                "durable sandboxes",
                advance_durables(&mut context, contacts),
            );
            report("durable shards", assign_shards(&mut context, contacts));
            report("ledger segments", assign_ledgers(&mut context, contacts));
            report("blobs of buckets", place_blobs(&mut context, contacts));
            report("faults", end_faults(&mut context));
            report(
                "sleeping sandboxes",
                context.store.advance_sleep(context.wall, context.now),
            );
            report("waking sandboxes", wake::poll(&mut context));
        }

        if purged.due() {
            report("project purge", purge(&mut context));
        }

        if reaped.due() {
            report("removed records", context.store.reap_removed(context.wall));
            report("ended image work", sweep_images(&mut context));
        }

        // Nothing starts while this host's reservations are unknown.
        if let Some(beside) = context.admission.beside_images() {
            report("image reconciliation", context.images.reconcile(beside));
        }
    }
}

// Deploys, updates, and removes the workloads that run projects' scripts.
fn script_hosts(context: &mut Context<'_>) -> Result<()> {
    for (project, change) in context.store.reconcile_script_hosts(context.wall)? {
        match change {
            Ok(change) => diagnostic::info!("script host of project {project}: {change:?}"),
            Err(error) => {
                diagnostic::error!("script host of project {project}: {}", error.report());
            }
        }
    }
    Ok(())
}

// Gives script durables' shards owners and replicas, with how long each
// worker has been away.
fn assign_shards(context: &mut Context<'_>, contacts: &mut Contacts) -> Result<()> {
    let Some((_, nodes)) = worker_inventory(context.root, context.store)? else {
        return Ok(());
    };
    let contacts = contacts.observe(&nodes, context.now);
    Ok(context
        .store
        .assign_durable_shards(context.wall, &contacts)?)
}

// Gives ledgers sequencers and replicas, and moves them off workers that are
// gone or draining.
fn assign_ledgers(context: &mut Context<'_>, contacts: &mut Contacts) -> Result<()> {
    let Some((_, nodes)) = worker_inventory(context.root, context.store)? else {
        return Ok(());
    };
    let contacts = contacts.observe(&nodes, context.now);
    Ok(context.store.assign_ledgers(context.wall, &contacts)?)
}

// Picks the workers that take new blobs, gives the blobs of lost holders new
// ones, and forgets the holders of blobs no object names.
fn place_blobs(context: &mut Context<'_>, contacts: &mut Contacts) -> Result<()> {
    let contacts = match worker_inventory(context.root, context.store)? {
        Some((_, nodes)) => contacts.observe(&nodes, context.now),
        // Before a cluster exists, this host holds the blobs itself.
        None => vec![WorkerContact {
            node: local_node(context.root)?,
            online: true,
            silent_ms: 0,
            labels: Labels::default(),
            ingress: false,
        }],
    };
    Ok(context.store.place_blobs(&contacts)?)
}

fn local_node(root: &StateRoot) -> Result<NodeId> {
    Ok(WorkerJournal::open(&root.worker_db())?.node_id()?)
}

// Before a cluster exists, no worker sweeps the blobs this host holds, so
// the controller does.
fn sweep_local_blobs(context: &Context<'_>) -> Result<()> {
    if worker_inventory(context.root, context.store)?.is_some() {
        return Ok(());
    }

    let stale = blob::stale(context.root, blob::SWEEP_GRACE)?;
    let kept = context
        .store
        .blobs_kept(local_node(context.root)?, &stale)?;
    let dropped = stale
        .into_iter()
        .zip(kept)
        .filter_map(|(blob, kept)| (!kept).then_some(blob))
        .collect();
    blob::sweep(context.root, &dropped, blob::SWEEP_GRACE)?;
    Ok(())
}

// Ends the faults whose time ran out, or whose instance or ledger is gone.
fn end_faults(context: &mut Context<'_>) -> Result<()> {
    for fault in context.store.end_faults(context.wall)? {
        diagnostic::info!("fault {} of project {} ended", fault.id, fault.project);
    }
    Ok(())
}

// Starts, stops, and replaces durable sandboxes, and starts elsewhere those
// whose worker is gone.
fn advance_durables(context: &mut Context<'_>, contacts: &mut Contacts) -> Result<()> {
    let candidates = placement_candidates(context.root, context.store)?;
    let observed = match worker_inventory(context.root, context.store)? {
        Some((_, nodes)) => contacts.observe(&nodes, context.now),
        None => Vec::new(),
    };
    Ok(context
        .store
        .advance_durables(context.wall, &candidates, &observed)?)
}

fn reconcile_controllers(
    context: &mut Context<'_>,
    workspaces: &mut workspace::Controller,
    due: &Changed<WorkloadId>,
    room: bool,
    turn: &mut workload::Turn,
) {
    report("run acquisition", runs::poll(context, room));
    report("job-group reconciliation", group::poll(context, due));
    report("revision acquisition", sources::poll(context));
    report(
        "workload reconciliation",
        workload::poll(context, due, turn),
    );
    report(
        "file management expiry",
        context.store.expire_management(context.wall),
    );
    report("workspace storage reconciliation", workspaces.poll(context));
    report("job reconciliation", job::poll(context, due));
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

fn sweep_images(context: &mut Context<'_>) -> Result<()> {
    preparation::sweep(
        context.store,
        context.images,
        context.pulls,
        context.pruner,
        context.wall,
    )
}

fn poll_pulls(context: &mut Context<'_>) -> Result<()> {
    let launch = pull::Launch {
        store: context.store,
        admission: context.admission,
        keyring: context.keyring,
    };
    context.pulls.poll(context.images, launch)
}
