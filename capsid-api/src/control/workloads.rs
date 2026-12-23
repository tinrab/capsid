use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::{Context, Request};
use capsid_database::records::Page;
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_model::{
    InstanceId, JobRunId, Name, RequestId, Valid,
    autoscale::{self, queue},
    job::{RetryRequest, Run},
    kind::Owned,
    workload::{
        ActionRequest, DeployPlan, DeployRequest, Inspection, Kind, PlanRequest, PromoteRequest,
        RemoveRequest, RevisionInspection, RollbackRequest, ScaleRequest, Spec, TrafficRequest,
        Workload,
    },
};
use capsid_store::{ActionRun, ControllerStore};
use capsid_workload::{inspect, reconcile_system};

use crate::control::{kinds::Owner, secrets::require_no_restart};

// The inspection a mutation answers with, carrying what its request selected.
pub(crate) fn submission(
    root: &StateRoot,
    store: &ControllerStore,
    workload: Workload,
    request: RequestId,
) -> Result<Inspection> {
    let mut inspection = inspect(root, store, workload)?;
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

    pub owner: Option<Owner>,
}

impl Request for Deploy {
    type Reply = Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, mut context: Context<'_>) -> Result<Inspection> {
        Owner::check(self.owner, context.store)?;
        let inspection = deploy(&mut context, self.request)?;
        Owner::own(
            self.owner,
            context.store,
            Owned::Workload(inspection.workload.id),
        )?;
        Ok(inspection)
    }
}

fn deploy(context: &mut Context<'_>, mut request: DeployRequest) -> Result<Inspection> {
    context
        .store
        .resolve_private_network(&mut request.spec.template.launch)?;
    let spec = Valid::create(request.spec)?;
    if let Some(workload) = context
        .store
        .replay_deploy_workload(request.request_id, &spec)?
    {
        return submission(context.root, context.store, workload, request.request_id);
    }

    admit(context, &spec)?;
    let mut workload = context.store.deploy_workload_expecting(
        request.request_id,
        spec,
        request.expect,
        context.wall,
    )?;
    // A new system workload answers with its workers' replicas, so the
    // deploy follows them instead of an empty workload.
    if workload.system {
        reconcile_system(context, &workload)?;
        workload = context.store.find_workload(workload.id)?;
    }
    submission(context.root, context.store, workload, request.request_id)
}

// What a deploy checks before the store accepts it; a plan checks the same.
fn admit(context: &mut Context<'_>, spec: &Valid<Spec>) -> Result<()> {
    let template = &spec.template;
    context
        .store
        .validate_private_attachment(template.launch.private_attachment()?.as_ref())?;
    if template.kind == Kind::Job {
        require_no_restart(&template.launch.secrets)?;
    }

    context.store.check_bindings(&template.launch.secrets)?;

    if !template.launch.published_ports.is_empty()
        && context.store.get_workload(&template.name)?.is_none()
    {
        context
            .admission
            .reserve_publications(context.store.publication_memory_mib()?);
        context.admission.admit_publication()?;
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
        let mut spec = self.request.spec;
        context
            .store
            .resolve_private_network(&mut spec.template.launch)?;
        let spec = Valid::create(spec)?;
        admit(&mut context, &spec)?;
        let candidates = match placement_candidates(context.root, context.store) {
            Ok(candidates) => candidates,
            Err(error) if error.is_infrastructure() => return Err(error),
            // Without an inventory there is no worker to place on, which the
            // plan reports for each replica.
            Err(_) => Vec::new(),
        };
        Ok(context
            .store
            .plan_workload(spec, &candidates, context.wall)?)
    }
}

pub(crate) struct List {
    pub after: Option<String>,
}

impl Request for List {
    type Reply = Page<Workload>;

    fn run(self, context: Context<'_>) -> Result<Page<Workload>> {
        Ok(context.store.page_workloads(self.after.as_deref())?)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        inspect(
            context.root,
            context.store,
            context.store.find_workload(&self.target)?,
        )
    }
}

pub(crate) struct ListRevisions {
    pub target: String,
}

impl Request for ListRevisions {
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

pub(crate) struct ListRuns {
    pub target: String,

    pub after: Option<String>,
}

impl Request for ListRuns {
    type Reply = Page<Run>;

    fn run(self, context: Context<'_>) -> Result<Page<Run>> {
        Ok(context
            .store
            .page_job_runs(&self.target, self.after.as_deref())?)
    }
}

pub(crate) struct GetRun {
    pub target: String,

    pub run: JobRunId,
}

impl Request for GetRun {
    type Reply = Run;

    fn run(self, context: Context<'_>) -> Result<Run> {
        Ok(context.store.find_job_run(&self.target, self.run)?)
    }
}

pub(crate) struct Retry {
    pub target: String,

    pub request: RetryRequest,
}

impl Request for Retry {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let workload = context
            .store
            .retry_job(&self.target, &self.request, context.wall)?;
        let mut inspection = inspect(context.root, context.store, workload)?;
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
        submission(context.root, context.store, workload, request.request_id)
    }
}

pub(crate) struct StartAction {
    pub target: String,

    pub action: Name,

    pub request: ActionRequest,
}

impl Request for StartAction {
    type Reply = ActionRun;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<ActionRun> {
        Ok(context.store.start_action(
            &self.target,
            self.request.request_id,
            &self.action,
            self.request.ordinal,
            context.wall,
        )?)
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
        let workload =
            context
                .store
                .promote_workload(&self.target, self.request.request_id, context.wall)?;
        inspect(context.root, context.store, workload)
    }
}

pub(crate) struct Traffic {
    pub target: String,

    pub request: TrafficRequest,
}

impl Request for Traffic {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let workload =
            context
                .store
                .set_workload_traffic(&self.target, self.request.percent, context.wall)?;
        inspect(context.root, context.store, workload)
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
        submission(context.root, context.store, workload, request.request_id)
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
        let workload = context
            .store
            .put_autoscale(&self.target, &self.mutation, context.wall)?;
        inspect(context.root, context.store, workload)
    }
}

pub(crate) struct Queue {
    pub target: String,
}

impl Request for Queue {
    type Reply = queue::State;

    fn run(self, context: Context<'_>) -> Result<queue::State> {
        let workload = context.store.find_workload(&self.target)?;
        Ok(context.store.find_autoscale_queue(workload.id)?)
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
            .put_autoscale_queue(&self.target, &self.mutation, context.wall)?)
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
            .report_autoscale_queue(&self.target, &self.report, context.wall)?)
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
        )?;
        inspect(context.root, context.store, workload)
    }
}
