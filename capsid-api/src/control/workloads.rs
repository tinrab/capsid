use std::path::Path;

use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::{Context, Request};
use capsid_database::{Resource, StoreError};
use capsid_error::Result;
use capsid_model::{
    InstanceId, JobRunId, Name, RequestId, Valid,
    autoscale::{self, queue},
    job::{RetryRequest, Run},
    publication::Http,
    workload::{
        Change, DeployPlan, DeployRequest, Inspection, Kind, Placement, PlanRequest,
        PromoteRequest, RemoveRequest, RevisionInspection, RollbackRequest, ScaleRequest, Spec,
        TrafficRequest, Workload,
    },
};
use capsid_network as network;
use capsid_placement::reservation::Footprint;
use capsid_store::{ActionRun, ControllerStore};
use capsid_workload::{inspect, reconcile_system};

use crate::control::secrets::require_no_restart;

// The inspection a mutation answers with, carrying what its request selected.
fn submission(
    root: &Path,
    store: &ControllerStore,
    workload: Workload,
    request: RequestId,
) -> Result<Inspection> {
    let mut inspection = inspect(store, root, workload)?;
    inspection.submission = store.get_workload_selection(request)?;
    inspection.job_submission = job_submission(store, &inspection, request)?;
    Ok(inspection)
}

fn job_submission(
    store: &ControllerStore,
    inspection: &Inspection,
    request: RequestId,
) -> Result<Option<Run>> {
    Ok(store
        .get_job_submission(request)?
        .map(|id| store.find_job_run(inspection.workload.id, id))
        .transpose()?)
}

pub(crate) struct Deploy {
    pub request: DeployRequest,
}

impl Request for Deploy {
    type Reply = Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, mut context: Context<'_>) -> Result<Inspection> {
        let request = self.request;
        let spec = Valid::create(request.spec)?;
        if let Some(workload) = context
            .store
            .replay_deploy_workload(request.request_id, &spec)?
        {
            return submission(context.root, context.store, workload, request.request_id);
        }

        admit(&mut context, &spec)?;
        let mut workload = context.store.deploy_workload_expecting(
            request.request_id,
            spec,
            request.expect,
            context.wall,
        )?;
        // A new system workload answers with its workers' replicas, so the
        // deploy follows them instead of an empty workload.
        if workload.system {
            reconcile_system(&mut context, &workload)?;
            workload = context.store.find_workload(workload.id)?;
        }
        submission(context.root, context.store, workload, request.request_id)
    }
}

// What a deploy checks before the store accepts it; a plan checks the same.
fn admit(context: &mut Context<'_>, spec: &Valid<Spec>) -> Result<()> {
    let template = &spec.template;
    context
        .worker
        .validate_egress(template.launch.egress, template.launch.runtime)?;
    context
        .store
        .validate_private_attachment(template.launch.private_network.as_ref())?;
    if template.launch.private_network.is_some() && matches!(template.placement, Placement::Local) {
        network::preflight_private()?;
    }

    if template.kind == Kind::Job {
        require_no_restart(&template.launch.secrets)?;
    }

    context.store.check_bindings(&template.launch.secrets)?;

    if !template.launch.published_ports.is_empty() {
        match context.store.find_workload(&template.name) {
            Ok(_) => {}
            Err(StoreError::NotFound {
                resource: Resource::Workload,
                ..
            }) => {
                context
                    .worker
                    .reserve_publications(context.store.publication_memory_mib()?);
                context.worker.admit_publication(
                    &context.store.all_instances()?,
                    template.http.as_ref().map_or(0, Http::memory_mib),
                )?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

pub(crate) struct Plan {
    pub request: PlanRequest,
}

impl Request for Plan {
    type Reply = DeployPlan;

    const ADMITS_RESOURCES: bool = true;

    fn run(self, mut context: Context<'_>) -> Result<DeployPlan> {
        let spec = Valid::create(self.request.spec)?;
        admit(&mut context, &spec)?;
        let candidates = match &spec.template.placement {
            Placement::Local => None,
            Placement::Cluster(_) => match placement_candidates(context.store, context.root) {
                Ok(candidates) => Some(candidates),
                Err(error) if error.is_infrastructure() => return Err(error),
                // Without an inventory there is no worker to place on,
                // which the plan reports for each replica.
                Err(_) => Some(Vec::new()),
            },
        };
        // The local worker admits a replica only when it launches; the plan
        // asks it now.
        let local = match candidates {
            Some(_) => None,
            None => context
                .worker
                .admit_replacement(
                    Footprint::from(&spec.template.launch),
                    &context.store.all_instances()?,
                )
                .err()
                .map(|error| error.blocked()),
        };
        let mut plan = context
            .store
            .plan_workload(spec, candidates.as_deref(), context.wall)?;
        if let Some(blocked) = local {
            for replica in &mut plan.replicas {
                if matches!(replica.change, Change::Launch | Change::Replace) {
                    replica.blocked = Some(blocked.clone());
                }
            }
        }
        Ok(plan)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Workload>;

    fn run(self, context: Context<'_>) -> Result<Vec<Workload>> {
        Ok(context.store.list_workloads()?)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        inspect(
            context.store,
            context.root,
            context.store.find_workload(&self.target)?,
        )
    }
}

pub(crate) struct Revisions {
    pub target: String,
}

impl Request for Revisions {
    type Reply = Vec<RevisionInspection>;

    fn run(self, context: Context<'_>) -> Result<Vec<RevisionInspection>> {
        Ok(context
            .store
            .list_workload_revisions(&self.target)?
            .into_iter()
            .map(|revision| {
                Ok(RevisionInspection {
                    source: context.store.find_revision_source(revision.id)?,
                    revision,
                })
            })
            .collect::<capsid_database::Result<_>>()?)
    }
}

pub(crate) struct JobRuns {
    pub target: String,
}

impl Request for JobRuns {
    type Reply = Vec<Run>;

    fn run(self, context: Context<'_>) -> Result<Vec<Run>> {
        Ok(context.store.list_job_runs(&self.target)?)
    }
}

pub(crate) struct JobRun {
    pub target: String,

    pub run: JobRunId,
}

impl Request for JobRun {
    type Reply = Run;

    fn run(self, context: Context<'_>) -> Result<Run> {
        Ok(context.store.find_job_run(&self.target, self.run)?)
    }
}

pub(crate) struct JobRetry {
    pub target: String,

    pub request: RetryRequest,
}

impl Request for JobRetry {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let workload =
            context
                .store
                .retry_job(&self.target, &self.request, context.wall, &context.boot)?;
        let mut inspection = inspect(context.store, context.root, workload)?;
        inspection.job_submission =
            job_submission(context.store, &inspection, self.request.request_id)?;
        Ok(inspection)
    }
}

pub(crate) struct Rollback {
    pub target: String,

    pub request: RollbackRequest,
}

impl Request for Rollback {
    type Reply = Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let request = self.request;
        let workload = context.store.rollback_workload(
            &self.target,
            request.request_id,
            request.revision,
            context.wall,
        )?;
        let mut inspection = inspect(context.store, context.root, workload)?;
        inspection.submission = context.store.get_workload_selection(request.request_id)?;
        Ok(inspection)
    }
}

pub(crate) struct StartAction {
    pub target: String,

    pub action: Name,

    pub ordinal: Option<u16>,
}

impl Request for StartAction {
    type Reply = ActionRun;

    fn run(self, context: Context<'_>) -> Result<ActionRun> {
        Ok(context
            .store
            .start_action(&self.target, &self.action, self.ordinal, context.wall)?)
    }
}

pub(crate) struct CheckActionInstance {
    pub target: String,

    pub instance: InstanceId,
}

impl Request for CheckActionInstance {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        Ok(context
            .store
            .check_action_instance(&self.target, self.instance)?)
    }
}

pub(crate) struct Promote {
    pub target: String,

    pub request: PromoteRequest,
}

impl Request for Promote {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let workload = context.store.promote_workload(&self.target, context.wall)?;
        inspect(context.store, context.root, workload)
    }
}

pub(crate) struct Traffic {
    pub target: String,

    pub request: TrafficRequest,
}

impl Request for Traffic {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let workload =
            context
                .store
                .set_workload_traffic(&self.target, self.request.percent, context.wall)?;
        inspect(context.store, context.root, workload)
    }
}

pub(crate) struct Scale {
    pub target: String,

    pub request: ScaleRequest,
}

impl Request for Scale {
    type Reply = Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let (target, request) = (self.target, self.request);
        let workload = match context.store.replay_scale_workload(
            &target,
            request.request_id,
            request.replicas,
        )? {
            Some(workload) => workload,
            None => context.store.scale_workload(
                &target,
                request.request_id,
                request.replicas,
                context.wall,
            )?,
        };
        let mut inspection = inspect(context.store, context.root, workload)?;
        inspection.submission = context.store.get_workload_selection(request.request_id)?;
        Ok(inspection)
    }
}

pub(crate) struct Autoscale {
    pub target: String,

    pub mutation: autoscale::Mutation,
}

impl Request for Autoscale {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.mutation.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let workload = context.store.put_autoscale(&self.target, &self.mutation)?;
        inspect(context.store, context.root, workload)
    }
}

pub(crate) struct Queue {
    pub target: String,
}

impl Request for Queue {
    type Reply = queue::State;

    fn run(self, context: Context<'_>) -> Result<queue::State> {
        let workload = context.store.find_workload(&self.target)?;
        Ok(context.store.autoscale_queue(workload.id)?)
    }
}

pub(crate) struct QueueMutate {
    pub target: String,

    pub mutation: queue::Mutation,
}

impl Request for QueueMutate {
    type Reply = queue::State;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.mutation.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<queue::State> {
        Ok(context
            .store
            .put_autoscale_queue(&self.target, &self.mutation, &context.boot)?)
    }
}

pub(crate) struct QueueReport {
    pub target: String,

    pub report: queue::Report,
}

impl Request for QueueReport {
    type Reply = queue::State;

    fn run(self, context: Context<'_>) -> Result<queue::State> {
        Ok(context
            .store
            .report_autoscale_queue(&self.target, &self.report, &context.boot)?)
    }
}

pub(crate) struct Remove {
    pub target: String,

    pub request: RemoveRequest,
}

impl Request for Remove {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let workload = context.store.remove_workload(
            &self.target,
            self.request.request_id,
            self.request.volumes,
            context.wall,
            &context.boot,
        )?;
        inspect(context.store, context.root, workload)
    }
}
