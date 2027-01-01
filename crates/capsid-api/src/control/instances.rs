use std::collections::BTreeSet;

use capsid_attachment::{
    self as attachment, Access, Target,
    selection::{self, Purpose, Selection},
};
use capsid_cluster::require_egress;
use capsid_cluster_registry::placement::{
    placement_candidates, require_online_worker, require_private_worker, require_worker,
};
use capsid_controller::{Context, InstanceUse, Request};
use capsid_database::records::Page;
use capsid_error::{Error, Result};
use capsid_job::runs;
use capsid_model::{
    Attempt, AttemptId, DesiredState, EgressPolicy, Instance, InstanceId, ObservedState, Operation,
    OperationId, OperationKind, RequestId, Runtime, SleepReason, Valid,
    api::{CopyRequest, CreateRequest, Creation, InstanceRequest, RemoveRequest, RunRequest},
    change::ChangeRequest,
    management as remote,
    placement::{Class, Pending},
    run::{RunIntent, RunResponse},
};
use capsid_placement::node::Capability;
use capsid_protocol::copy;
use capsid_relocation::wake::wake;
use capsid_store::{NewInstance, Wake as Woken};
use capsid_worker as worker;

use crate::{control::secrets::require_no_restart, pages::InstanceQuery};

pub(crate) enum StartReply {
    Waiting { instance: InstanceId },
    Accepted { operation: Operation },
}

pub(crate) enum CopyTarget {
    // A management boot copies out of a stopped instance.
    Managed { target: Target },

    Running { target: Target },

    Complete { receipt: copy::Receipt },

    Waiting { instance: InstanceId },
}

// The runtimes that the online workers offer between them, and the caller's
// project allows, or none at all while no worker is online.
pub(crate) struct Runtimes;

impl Request for Runtimes {
    type Reply = Option<BTreeSet<Runtime>>;

    fn run(self, context: Context<'_>) -> Result<Option<BTreeSet<Runtime>>> {
        let terms = context.store.project_terms(context.store.project())?;
        let workers = placement_candidates(context.root, context.store)?;
        Ok((!workers.is_empty()).then(|| {
            workers
                .into_iter()
                .flat_map(|worker| worker.report.runtimes)
                .filter(|runtime| terms.policy().runtimes.contains(runtime))
                .collect()
        }))
    }
}

pub(crate) struct TcpAttach {
    pub target: String,
}

impl Request for TcpAttach {
    type Reply = Target;

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lease(&self.target))
    }

    fn run(self, context: Context<'_>) -> Result<Target> {
        let instance = context.store.find_instance(&self.target)?;
        if !instance.serves_traffic() {
            return Err(Error::conflict(
                "TCP attachment requires a running, ready instance",
            ));
        }
        Ok(Target::of(&instance))
    }
}

pub(crate) struct Run {
    pub request: RunRequest,
}

impl Request for Run {
    type Reply = RunResponse;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<RunResponse> {
        run(context, self.request)
    }
}

pub(crate) struct RunStatus {
    pub request_id: RequestId,
}

impl Request for RunStatus {
    type Reply = RunResponse;

    fn run(self, context: Context<'_>) -> Result<RunResponse> {
        runs::status(context.store, self.request_id)
    }
}

pub(crate) struct CancelRun {
    pub request_id: RequestId,
}

impl Request for CancelRun {
    type Reply = RunIntent;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<RunIntent> {
        runs::cancel(context.store, self.request_id, context.wall)
    }
}

pub(crate) struct Create {
    pub request: CreateRequest,
}

impl Request for Create {
    type Reply = Creation;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, mut context: Context<'_>) -> Result<Creation> {
        create(&mut context, self.request)
    }
}

pub(crate) struct List {
    pub query: InstanceQuery,
}

impl Request for List {
    type Reply = Page<Instance>;

    fn run(self, context: Context<'_>) -> Result<Page<Instance>> {
        let InstanceQuery { after, tags } = self.query;
        let mut page = context.store.page_instances(after.as_deref())?;
        page.records
            .retain(|instance| instance.spec.tags.contains(&tags));
        Ok(page)
    }
}

pub(crate) struct ListPending;

impl Request for ListPending {
    type Reply = Vec<Pending>;

    fn run(self, context: Context<'_>) -> Result<Vec<Pending>> {
        Ok(context.store.pending(context.wall)?)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Instance;

    fn run(self, context: Context<'_>) -> Result<Instance> {
        Ok(context.store.find_instance(&self.target)?)
    }
}

pub(crate) struct GetOperation {
    pub id: OperationId,
}

impl Request for GetOperation {
    type Reply = Operation;

    fn run(self, context: Context<'_>) -> Result<Operation> {
        Ok(context.store.find_operation(self.id)?)
    }
}

pub(crate) struct ListAttempts {
    pub target: String,
}

impl Request for ListAttempts {
    type Reply = Vec<Attempt>;

    fn run(self, context: Context<'_>) -> Result<Vec<Attempt>> {
        Ok(context.store.list_attempts(&self.target)?)
    }
}

pub(crate) struct GetAttempt {
    pub target: String,

    pub attempt: AttemptId,
}

impl Request for GetAttempt {
    type Reply = Attempt;

    fn run(self, context: Context<'_>) -> Result<Attempt> {
        Ok(context.store.find_attempt(&self.target, self.attempt)?)
    }
}

pub(crate) struct Start {
    pub target: String,

    pub request: InstanceRequest,
}

impl Request for Start {
    type Reply = StartReply;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lifecycle(&self.target))
    }

    fn run(self, mut context: Context<'_>) -> Result<StartReply> {
        start(&mut context, &self.target, &self.request)
    }
}

pub(crate) struct Stop {
    pub target: String,

    pub request: InstanceRequest,
}

impl Request for Stop {
    type Reply = Operation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lifecycle(&self.target))
    }

    fn run(self, context: Context<'_>) -> Result<Operation> {
        let InstanceRequest {
            request_id,
            expected_attempt,
        } = self.request;
        let (action, now) = (OperationKind::Stop, context.wall);
        let store = &mut *context.store;
        let instance = store.find_instance(&self.target)?;
        if let Some(operation) = store.get_operation_for_request(request_id, instance.id, action)? {
            return Ok(operation);
        }

        selection::check_expected(&instance, expected_attempt)?;
        store.discard_sleep(instance.id, now)?;
        Ok(store.request_operation(instance.id, request_id, action, now)?)
    }
}

pub(crate) struct Set {
    pub target: String,

    pub request: ChangeRequest,
}

impl Request for Set {
    type Reply = Instance;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Instance> {
        let instance = context.store.find_instance(&self.target)?;
        if self.request.change.egress.is_some()
            && matches!(instance.observed, ObservedState::Running { .. })
        {
            require_egress(
                context.root,
                context.store,
                instance.worker,
                EgressPolicy::Closed,
            )?;
        }
        Ok(context
            .store
            .change_instance(instance.id, self.request, context.wall)?)
    }
}

// The instance, once it runs with every change made to it.
pub(crate) struct GetAsChanged {
    pub id: InstanceId,
}

impl Request for GetAsChanged {
    type Reply = Option<Instance>;

    fn run(self, context: Context<'_>) -> Result<Option<Instance>> {
        let instance = context.store.find_instance(self.id)?;
        Ok(context
            .store
            .runs_as_changed(&instance)?
            .then_some(instance))
    }
}

pub(crate) struct Remove {
    pub target: String,

    pub request: RemoveRequest,
}

impl Request for Remove {
    type Reply = Operation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lifecycle(&self.target))
    }

    fn run(self, context: Context<'_>) -> Result<Operation> {
        let RemoveRequest {
            request_id,
            expected_attempt,
            force,
        } = self.request;
        let (action, now) = (OperationKind::Remove, context.wall);
        let store = &mut *context.store;
        let instance = store.find_instance(&self.target)?;
        if let Some(operation) = store.get_operation_for_request(request_id, instance.id, action)? {
            return Ok(operation);
        }

        selection::check_expected(&instance, expected_attempt)?;
        store.discard_sleep(instance.id, now)?;
        Ok(if force {
            store.remove_instance(instance.id, request_id, now)?
        } else {
            store.request_operation(instance.id, request_id, action, now)?
        })
    }
}

pub(crate) struct Sleep {
    pub target: String,

    pub request: InstanceRequest,
}

impl Request for Sleep {
    type Reply = Operation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lifecycle(&self.target))
    }

    fn run(self, mut context: Context<'_>) -> Result<Operation> {
        sleep(&mut context, &self.target, &self.request)
    }
}

// Asks a sleeping sandbox to wake and answers with where it stands; any
// other sandbox is left as it is.
pub(crate) struct Wake {
    pub target: String,
}

impl Request for Wake {
    type Reply = Instance;

    const ADMITS_RESOURCES: bool = true;

    fn run(self, mut context: Context<'_>) -> Result<Instance> {
        let instance = context.store.find_instance(&self.target)?;
        if instance.awake() {
            return Ok(instance);
        }

        wake(&mut context, instance.id, Class::Urgent)?;
        Ok(context.store.find_instance(instance.id)?)
    }
}

pub(crate) struct CopyEndpoint {
    pub target: String,

    pub request: CopyRequest,
}

impl Request for CopyEndpoint {
    type Reply = CopyTarget;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lease(&self.target))
    }

    fn run(self, mut context: Context<'_>) -> Result<CopyTarget> {
        let instance = context.store.find_instance(&self.target)?;
        selection::check_expected(&instance, self.request.expected_attempt)?;
        copy_target(&mut context, &instance, &self.request)
    }
}

pub(crate) struct ManagementAccepted {
    pub attempt: AttemptId,
}

impl Request for ManagementAccepted {
    type Reply = bool;

    fn run(self, context: Context<'_>) -> Result<bool> {
        let lease = context.store.find_management_lease(self.attempt)?;
        if !lease.intent.open_at(context.wall) || lease.state.terminated() {
            return Err(Error::conflict(
                "management request closed before copy; retry the original copy identity to inspect its outcome",
            ));
        }
        Ok(context.store.management_accepted(self.attempt)?)
    }
}

pub(crate) struct CloseManagement {
    pub attempt: AttemptId,
}

impl Request for CloseManagement {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        context.store.close_management(self.attempt)?;
        Ok(())
    }
}

pub(crate) struct Select {
    pub target: String,

    pub attempt: Option<AttemptId>,

    pub purpose: Purpose,
}

impl Request for Select {
    type Reply = Selection;

    fn run(self, context: Context<'_>) -> Result<Selection> {
        selection::select(
            context.root,
            context.store,
            &self.target,
            self.attempt,
            self.purpose,
            context.wall,
        )
    }
}

fn run(mut context: Context<'_>, request: RunRequest) -> Result<RunResponse> {
    let store = &*context.store;
    let replay = store.get_creation(request.request_id)?.is_some()
        || store.get_run_intent(request.request_id)?.is_some();
    if !replay {
        let launch = &request.run.launch;
        require_no_restart(&launch.secrets)?;
        store.check_bindings(&launch.secrets)?;
    }
    runs::start(&mut context, request.request_id, request.run)
}

fn create(context: &mut Context<'_>, request: CreateRequest) -> Result<Creation> {
    let store = &*context.store;
    if let Some(creation) = store.replay_create_instance(request.request_id, &request.spec)? {
        return Ok(creation);
    }

    let spec = &request.spec;
    store.validate_private_attachment(spec.private_network.as_ref())?;
    require_no_restart(&spec.secrets)?;
    store.check_bindings(&spec.secrets)?;
    // The digest of an image that the caller's project doesn't see grants
    // nothing.
    if store.requires_references() {
        store.find_image(&spec.image.to_string())?;
    } else {
        store.find_image_record(&spec.image)?;
    }

    worker::validate_launch(context.root, spec)?;
    context.create_instance(NewInstance::new(
        request.request_id,
        request.spec,
        context.wall,
    ))
}

pub(crate) fn start(
    context: &mut Context<'_>,
    target: &str,
    request: &InstanceRequest,
) -> Result<StartReply> {
    let store = &*context.store;
    let instance = store.find_instance(target)?;
    if let Some(operation) =
        store.get_operation_for_request(request.request_id, instance.id, OperationKind::Start)?
    {
        return Ok(StartReply::Accepted { operation });
    }

    if instance.sleep.is_some() {
        match wake(context, instance.id, Class::Urgent)? {
            Woken::Waking(Some(operation)) => return Ok(StartReply::Accepted { operation }),
            Woken::Waking(None) => {
                return Ok(StartReply::Waiting {
                    instance: instance.id,
                });
            }
            Woken::Awake => {}
        }
    }

    if instance.desired != DesiredState::Stopped || !instance.observed.ended() {
        return Err(Error::conflict(
            "start requires a stopped or failed instance; stop and confirm termination first",
        ));
    }

    selection::check_expected(&instance, request.expected_attempt)?;

    if !context.store.restart_ready(&instance)? {
        return Ok(StartReply::Waiting {
            instance: instance.id,
        });
    }

    require_startable(context, &instance)?;
    worker::admit_metadata(&context.root.controller_db())?;
    Ok(StartReply::Accepted {
        operation: context.store.request_operation(
            instance.id,
            request.request_id,
            OperationKind::Start,
            context.wall,
        )?,
    })
}

// An instance starts again on the worker that has its disk.
fn require_startable(context: &Context<'_>, instance: &Instance) -> Result<()> {
    let (store, root, node) = (&*context.store, context.root, instance.worker);
    require_worker(root, store, node, &[Capability::Execution])?;
    require_egress(root, store, node, instance.spec.egress)?;
    if instance.spec.private_network.is_some() {
        require_private_worker(root, store, node)?;
    }
    Ok(())
}

// A sandbox already asleep answers with the stop that put it to sleep.
fn sleep(context: &mut Context<'_>, target: &str, request: &InstanceRequest) -> Result<Operation> {
    let wall = context.wall;
    let store = &mut *context.store;
    let instance = store.find_instance(target)?;
    if instance.sleep.is_none() {
        selection::check_expected(&instance, request.expected_attempt)?;
    }

    let instance = store.sleep_instance(
        instance.id,
        request.request_id,
        SleepReason::Requested,
        wall,
    )?;
    let sleep = instance
        .sleep
        .ok_or_else(|| Error::internal("a sandbox put to sleep has no sleep"))?;
    Ok(store.sleep_operation(&sleep)?)
}

fn copy_target(
    context: &mut Context<'_>,
    instance: &Instance,
    request: &CopyRequest,
) -> Result<CopyTarget> {
    if instance.desired != DesiredState::Absent
        && instance.observed != ObservedState::Removed
        && let Some(receipt) = context.store.cached_management_upload(
            instance.id,
            request.request_id,
            &request.action,
        )?
    {
        return Ok(CopyTarget::Complete { receipt });
    }

    if !matches!(instance.observed, ObservedState::Running { .. }) {
        return stopped_copy_target(context, instance, request);
    }

    require_online_worker(
        context.root,
        context.store,
        instance.worker,
        &[Capability::Attachments, Capability::RemoteCopy],
    )?;
    let target = Target::of(instance);
    attachment::check(context.store, &target, Access::Application, context.wall)?;
    if matches!(request.action, copy::Action::Upload { .. }) {
        context
            .store
            .bind_copy(request.request_id, instance.id, &request.action)?;
    }
    Ok(CopyTarget::Running { target })
}

// A stopped instance is copied through a management boot on its worker.
fn stopped_copy_target(
    context: &mut Context<'_>,
    instance: &Instance,
    request: &CopyRequest,
) -> Result<CopyTarget> {
    // Its disk belongs to the memory in its checkpoint.
    if instance.sleep.is_some() {
        return Err(Error::busy(format!(
            "sandbox {} is asleep; copy once it wakes",
            instance.spec.name
        )));
    }

    let node = instance.worker;
    if instance.desired != DesiredState::Stopped || !instance.observed.ended() {
        return Err(Error::conflict(
            "copy requires a running or confirmed stopped instance",
        ));
    }

    let report = placement_candidates(context.root, context.store)?
        .into_iter()
        .find(|candidate| candidate.node == node && candidate.report.has(Capability::Management))
        .ok_or_else(|| Error::busy("copying from a stopped instance requires its worker online"))?
        .report;
    if !context.store.restart_ready(instance)? {
        return Ok(CopyTarget::Waiting {
            instance: instance.id,
        });
    }

    let lease = context.store.begin_management(
        &Valid::create(remote::Request {
            instance: instance.id,
            expected_attempt: instance.attempt,
            request_id: request.request_id,
            action: request.action.clone(),
        })?,
        &report,
        context.wall,
    )?;
    Ok(CopyTarget::Managed {
        target: Target {
            attempt: lease.intent.id,
            ..Target::of(instance)
        },
    })
}
