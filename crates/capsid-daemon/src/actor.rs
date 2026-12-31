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
use capsid_job::{self as job, builds, group, runs};
use capsid_model::{NodeId, WorkloadId, cluster::Labels};
use capsid_placement::reservation::Reservations;
use capsid_preparation::requests::{ImageAdmission as _, Turn};
use capsid_relocation::{self as relocation, capture, fork, pressure, removal, restart};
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
const SWEEP_INTERVAL: Duration = Duration::from_secs(1);

// Requests that wait are answered before the next pass, unless they keep coming
// for this long.
const REQUESTS_TIMEOUT: Duration = Duration::from_millis(250);

// How often the leader deletes records whose removal or work ended a day ago.
const REAP_INTERVAL: Duration = Duration::from_secs(60);

// How often the leader asks again for the removals a purge needs; each pass
// opens a write for every record left, so it does not run every tick.
const PURGE_INTERVAL: Duration = Duration::from_secs(1);

// How often the leader moves durable sandboxes along: starting, stopping idle
// ones, and removing.
const DURABLE_INTERVAL: Duration = Duration::from_millis(250);

pub(crate) struct Actor {
    core: Core,

    publishers: Publishers,

    workspaces: workspace::Controller,

    autoscale: autoscale::Controller,

    turn: workload::Turn,

    sealing: Sealing,

    leading: bool,

    swept: Every,

    bundles_swept: Every,

    reaped: Every,

    purged: Every,

    durables: Every,

    contacts: Contacts,

    issuers: Issuers,

    certificates: Certificates,

    addresses: Addresses,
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
    if context.store.held_since()?.is_none() {
        bundle::sweep(context.root, &context.store.referenced_bundles()?)?;
        payload::sweep(context.root, &context.store.call_files()?)?;
    }

    snapshot::sweep(context.root)?;
    Ok(())
}

impl Actor {
    pub(crate) fn new(
        core: Core,
        publishers: Publishers,
        workspaces: workspace::Controller,
    ) -> Self {
        Self {
            core,
            publishers,
            workspaces,
            autoscale: autoscale::Controller::new(),
            turn: Default::default(),
            sealing: Default::default(),
            leading: false,
            swept: Every::new(SWEEP_INTERVAL),
            bundles_swept: Every::new(bundle::SWEEP_INTERVAL),
            reaped: Every::new(REAP_INTERVAL),
            purged: Every::new(PURGE_INTERVAL),
            durables: Every::new(DURABLE_INTERVAL),
            contacts: Default::default(),
            issuers: Default::default(),
            certificates: Default::default(),
            addresses: Default::default(),
        }
    }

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
            if started.elapsed() >= REQUESTS_TIMEOUT {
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
            self.core.images.abandon();
            self.core.admission.hold_images(Reservations::default());
            self.core.admission.reserve_publications(Some(0));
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

        if !due.is_empty() {
            report(
                "memory of service publications",
                context.refresh_publications(),
            );
        }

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

        if bundles_swept.due() {
            report("unused bundles and snapshots", sweep_bundles(&context));
            report("blobs of buckets on this host", sweep_local_blobs(&context));
        }

        report("pulls and imports of images", poll_images(&mut context));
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
            report("storage placement", place_storage(&mut context, contacts));
            report("faults", end_faults(&mut context));
            report(
                "sleeping sandboxes",
                context.store.advance_sleep(context.wall, context.now),
            );
            report(
                "sandboxes on hosts that go down",
                context.store.empty_leaving(context.wall),
            );
            report("waking sandboxes", wake::poll(&mut context));
            report("sandboxes short of memory", pressure::poll(&mut context));
        }

        if purged.due() {
            report("project purge", purge(&mut context));
        }

        if reaped.due() {
            report("removed records", context.store.reap_removed(context.wall));
            report("unused images", context.store.expire_images(context.wall));
            report(
                "unused build caches",
                context.store.expire_build_storage(context.wall),
            );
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

// Moves what workers keep along, with how long each of them has been away:
// durable sandboxes, the shards of script durables, ledgers, and the blobs of
// buckets.
fn place_storage(context: &mut Context<'_>, contacts: &mut Contacts) -> Result<()> {
    let Some((_, nodes)) = worker_inventory(context.root, context.store)? else {
        // Before a cluster exists, this host holds the blobs itself.
        let local = WorkerContact {
            node: local_node(context.root)?,
            online: true,
            silent_ms: 0,
            labels: Labels::default(),
            ingress: false,
        };
        report("blobs of buckets", context.store.place_blobs(&[local]));
        return Ok(());
    };
    let workers = contacts.observe(&nodes, context.now);
    report("durable sandboxes", advance_durables(context, &workers));
    let store = &mut *context.store;
    report(
        "durable shards",
        store.assign_durable_shards(context.wall, &workers),
    );
    report(
        "ledger segments",
        store.assign_ledgers(context.wall, &workers),
    );
    report(
        "shards that ended",
        store.remove_unneeded_shards(context.wall),
    );
    report(
        "shards of services",
        store.assign_shards(context.wall, context.now, &workers),
    );
    report("blobs of buckets", store.place_blobs(&workers));
    Ok(())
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
fn advance_durables(context: &mut Context<'_>, workers: &[WorkerContact]) -> Result<()> {
    let candidates = placement_candidates(context.root, context.store)?;
    Ok(context
        .store
        .advance_durables(context.wall, &candidates, workers)?)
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
    report("removals", removal::poll(context));
    report("forks", fork::poll(context));
    report("image builds", builds::poll(context));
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

fn poll_images(context: &mut Context<'_>) -> Result<()> {
    context.images.poll(&mut Turn {
        store: context.store,
        admission: context.admission,
        keyring: context.keyring,
        now: context.wall,
    })
}
