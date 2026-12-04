use std::path::Path;

use capsid_model::{
    IdempotentRequest, JobRunId, RequestId, Valid,
    autoscale::{self, queue},
    job::{RetryRequest, Run},
    publication::Http,
    workload::{
        DeployRequest, Inspection, Placement, RevisionInspection, RollbackRequest, ScaleRequest,
        Workload,
    },
};
use capsid_store::{ControllerStore, Resource, StoreError};

use capsid_controller::{Context, Request};
use capsid_workload::{controller, sources};
use capsid_network as netns;
use capsid_error::Result;

// The inspection a mutation answers with, carrying what its request selected.
fn submission(
    root: &Path,
    store: &ControllerStore,
    workload: Workload,
    request: RequestId,
) -> Result<Inspection> {
    let mut inspection = controller::inspect(root, store, workload)?;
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
        .map(|id| store.find_job_run(&inspection.workload.id.to_string(), id))
        .transpose()?)
}

pub(crate) struct Deploy {
    pub(crate) request: DeployRequest,
}

impl Request for Deploy {
    type Reply = Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let Context {
            root,
            worker,
            store,
            secret_key,
            ..
        } = context;
        let request = self.request;
        let spec = Valid::create(request.spec)?;
        let template = &spec.template;
        worker.validate_egress(template.launch.egress)?;
        if let Some(workload) = store.replay_deploy_workload(request.request_id, &spec)? {
            return submission(root, store, workload, request.request_id);
        }

        store.validate_private_attachment(template.launch.private_network.as_ref())?;
        if template.launch.private_network.is_some()
            && matches!(template.placement, Placement::Local)
        {
            netns::preflight_private()?;
        }

        if !template.launch.secret_environment.is_empty() {
            store.check_secret_bindings(
                secret_key,
                &template.launch.secret_environment,
                &template.launch.environment,
            )?;
        }

        if !template.launch.published_ports.is_empty() {
            match store.find_workload(&template.name) {
                Ok(_) => {}
                Err(StoreError::NotFound {
                    resource: Resource::Workload,
                    ..
                }) => {
                    worker.admission_mut().publication_memory_mib =
                        store.publication_memory_mib()?;
                    worker.admit_publication(
                        &store.list_instances()?,
                        template.http.as_ref().map_or(0, Http::memory_mib),
                    )?;
                }
                Err(error) => return Err(error.into()),
            }
        }

        let source = sources::select_template(root, worker, store, &spec)?;
        let workload = store.deploy_workload_with_source(request.request_id, spec, source)?;
        submission(root, store, workload, request.request_id)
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
    pub(crate) target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Inspection> {
        controller::inspect(root, store, store.find_workload(&self.target)?)
    }
}

pub(crate) struct Revisions {
    pub(crate) target: String,
}

impl Request for Revisions {
    type Reply = Vec<RevisionInspection>;

    fn run(self, Context { store, .. }: Context<'_>) -> Result<Vec<RevisionInspection>> {
        Ok(store
            .list_workload_revisions(&self.target)?
            .into_iter()
            .map(|revision| {
                Ok(RevisionInspection {
                    source: store.find_revision_source(revision.id)?,
                    revision,
                })
            })
            .collect::<Result<_, StoreError>>()?)
    }
}

pub(crate) struct JobRuns {
    pub(crate) target: String,
}

impl Request for JobRuns {
    type Reply = Vec<Run>;

    fn run(self, context: Context<'_>) -> Result<Vec<Run>> {
        Ok(context.store.list_job_runs(&self.target)?)
    }
}

pub(crate) struct JobRun {
    pub(crate) target: String,

    pub(crate) run: JobRunId,
}

impl Request for JobRun {
    type Reply = Run;

    fn run(self, context: Context<'_>) -> Result<Run> {
        Ok(context.store.find_job_run(&self.target, self.run)?)
    }
}

pub(crate) struct JobRetry {
    pub(crate) target: String,

    pub(crate) request: RetryRequest,
}

impl Request for JobRetry {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(
        self,
        Context {
            root, store, boot, ..
        }: Context<'_>,
    ) -> Result<Inspection> {
        let workload = store.retry_job(&self.target, &self.request, &boot)?;
        let mut inspection = controller::inspect(root, store, workload)?;
        inspection.job_submission = job_submission(store, &inspection, self.request.request_id)?;
        Ok(inspection)
    }
}

pub(crate) struct Rollback {
    pub(crate) target: String,

    pub(crate) request: RollbackRequest,
}

impl Request for Rollback {
    type Reply = Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Inspection> {
        let request = self.request;
        let workload =
            store.rollback_workload(&self.target, request.request_id, request.revision)?;
        let mut inspection = controller::inspect(root, store, workload)?;
        inspection.submission = store.get_workload_selection(request.request_id)?;
        Ok(inspection)
    }
}

pub(crate) struct Scale {
    pub(crate) target: String,

    pub(crate) request: ScaleRequest,
}

impl Request for Scale {
    type Reply = Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Inspection> {
        let (target, request) = (self.target, self.request);
        let workload =
            match store.replay_scale_workload(&target, request.request_id, request.replicas)? {
                Some(workload) => workload,
                None => store.scale_workload(&target, request.request_id, request.replicas)?,
            };
        let mut inspection = controller::inspect(root, store, workload)?;
        inspection.submission = store.get_workload_selection(request.request_id)?;
        Ok(inspection)
    }
}

pub(crate) struct Autoscale {
    pub(crate) target: String,

    pub(crate) mutation: autoscale::Mutation,
}

impl Request for Autoscale {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.mutation.request_id)
    }

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Inspection> {
        let workload = store.put_autoscale(&self.target, &self.mutation)?;
        controller::inspect(root, store, workload)
    }
}

pub(crate) struct Queue {
    pub(crate) target: String,
}

impl Request for Queue {
    type Reply = queue::State;

    fn run(self, Context { store, .. }: Context<'_>) -> Result<queue::State> {
        let workload = store.find_workload(&self.target)?;
        Ok(store.autoscale_queue(workload.id)?)
    }
}

pub(crate) struct QueueMutate {
    pub(crate) target: String,

    pub(crate) mutation: queue::Mutation,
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
    pub(crate) target: String,

    pub(crate) report: queue::Report,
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
    pub(crate) target: String,

    pub(crate) request: IdempotentRequest,
}

impl Request for Remove {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Inspection> {
        let workload = store.remove_workload(&self.target, self.request.request_id)?;
        controller::inspect(root, store, workload)
    }
}
