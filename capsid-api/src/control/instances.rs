use std::num::NonZeroU16;

use capsid_attachment::{
    self as attachment, Access, Target,
    selection::{self, Purpose, Selection},
};
use capsid_cluster::egress_authority;
use capsid_cluster_registry::placement::{
    placement_candidates, require_online_worker, require_private_worker, require_worker,
};
use capsid_controller::{Context, InstanceUse, Request};
use capsid_database::records::Page;
use capsid_error::{Error, Result};
use capsid_job::runs;
use capsid_model::{
    Attempt, AttemptId, DesiredState, Instance, InstanceId, ObservedState, Operation, OperationId,
    OperationKind, RequestId, SleepReason,
    api::{CopyRequest, CreateRequest, Creation, InstanceRequest, RunRequest},
    management as remote,
    placement::Pending,
    run::{RunIntent, RunResponse},
};
use capsid_placement::node::Capability;
use capsid_protocol::copy;
use capsid_store::{NewInstance, Wake as Woken};
use capsid_worker::{self as worker, UploadAllocation};

use crate::control::secrets::require_no_restart;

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

pub(crate) struct ReserveUpload {
    pub bytes: u64,
}

impl Request for ReserveUpload {
    type Reply = UploadAllocation;

    const ADMITS_RESOURCES: bool = true;

    // Dropping a disconnected receiver also drops its reservation.
    fn run(self, context: Context<'_>) -> Result<UploadAllocation> {
        context.admission.reserve_upload(self.bytes)
    }
}

pub(crate) struct TcpAttach {
    pub target: String,

    pub port: NonZeroU16,
}

impl Request for TcpAttach {
    type Reply = Target;

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lease(&self.target))
    }

    fn run(self, context: Context<'_>) -> Result<Target> {
        tcp_attach(&context, &self.target, self.port)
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
        runs::cancel(context.store, self.request_id)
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
    pub after: Option<String>,
}

impl Request for List {
    type Reply = Page<Instance>;

    fn run(self, context: Context<'_>) -> Result<Page<Instance>> {
        Ok(context.store.page_instances(self.after.as_deref())?)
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

pub(crate) struct Attempts {
    pub target: String,
}

impl Request for Attempts {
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

pub(crate) struct Mutate {
    pub target: String,

    pub request: InstanceRequest,

    pub kind: OperationKind,
}

impl Request for Mutate {
    type Reply = Operation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lifecycle(&self.target))
    }

    fn run(self, mut context: Context<'_>) -> Result<Operation> {
        mutate(&mut context, &self.target, &self.request, self.kind)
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

    fn run(self, context: Context<'_>) -> Result<Instance> {
        let instance = context.store.find_instance(&self.target)?;
        if instance.sleep.is_none() || instance.serves_traffic() {
            return Ok(instance);
        }

        context.store.wake_instance(instance.id, context.wall)?;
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

fn tcp_attach(context: &Context<'_>, target: &str, port: NonZeroU16) -> Result<Target> {
    let instance = context.store.find_instance(target)?;
    if !instance.serves_traffic() {
        return Err(Error::conflict(
            "TCP attachment requires a running, ready instance",
        ));
    }

    if !instance.spec.declares_port(port) {
        return Err(Error::denied(
            "guest port is not declared for this instance; publish or expose it when creating it",
        ));
    }
    Ok(Target::of(&instance))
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
    // A token names an image by digest only when its project sees a name for
    // it; the digest alone grants nothing.
    if store.requires_references() {
        let image = &spec.image;
        if !context
            .images
            .names_image(&store.lineage(store.project())?, image)?
        {
            return Err(Error::not_found(format!("image {image} not found")));
        }
    }

    worker::validate_image(context.root, spec)?;
    context.create_instance(NewInstance::new(request.request_id, request.spec))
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
        match context.store.wake_instance(instance.id, context.wall)? {
            Woken::Waking(Some(operation)) => return Ok(StartReply::Accepted { operation }),
            Woken::Waking(None) => {
                return Ok(StartReply::Waiting {
                    instance: instance.id,
                });
            }
            Woken::Awake => {}
        }
    }

    if instance.desired != DesiredState::Stopped
        || !matches!(
            instance.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        )
    {
        return Err(Error::conflict(
            "start requires a stopped or failed instance; stop and confirm termination first",
        ));
    }

    if request
        .expected_attempt
        .is_some_and(|id| id != instance.attempt)
    {
        return Err(Error::conflict("instance attempt changed"));
    }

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
        )?,
    })
}

// An instance starts again on the worker that has its disk.
fn require_startable(context: &Context<'_>, instance: &Instance) -> Result<()> {
    let (store, root, node) = (&*context.store, context.root, instance.worker);
    require_worker(root, store, node, &[Capability::Execution])?;
    egress_authority::require(root, store, node, instance.spec.egress)?;
    if instance.spec.private_network.is_some() {
        require_private_worker(root, store, node)?;
    }
    Ok(())
}

fn mutate(
    context: &mut Context<'_>,
    target: &str,
    request: &InstanceRequest,
    action: OperationKind,
) -> Result<Operation> {
    let store = &mut *context.store;
    let instance = store.find_instance(target)?;
    if let Some(operation) =
        store.get_operation_for_request(request.request_id, instance.id, action)?
    {
        return Ok(operation);
    }

    if request
        .expected_attempt
        .is_some_and(|id| id != instance.attempt)
    {
        return Err(Error::conflict("instance attempt changed"));
    }

    if matches!(action, OperationKind::Stop | OperationKind::Remove) {
        store.discard_sleep(instance.id)?;
    }
    Ok(store.request_operation(instance.id, request.request_id, action)?)
}

// A sandbox already asleep answers with the stop that put it to sleep.
fn sleep(context: &mut Context<'_>, target: &str, request: &InstanceRequest) -> Result<Operation> {
    let wall = context.wall;
    let store = &mut *context.store;
    let instance = store.find_instance(target)?;
    if instance.sleep.is_none()
        && request
            .expected_attempt
            .is_some_and(|id| id != instance.attempt)
    {
        return Err(Error::conflict("instance attempt changed"));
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
    let node = instance.worker;
    // Its disk belongs to the memory in its checkpoint.
    if instance.sleep.is_some() {
        return Err(Error::busy(format!(
            "sandbox {} is asleep; copy once it wakes",
            instance.spec.name
        )));
    }

    if instance.desired != DesiredState::Stopped
        || !matches!(
            instance.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        )
    {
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
        &remote::Request {
            instance: instance.id,
            expected_attempt: instance.attempt,
            request: request.request_id,
            action: request.action.clone(),
            now: context.wall,
        },
        &report,
    )?;
    Ok(CopyTarget::Managed {
        target: Target {
            attempt: lease.intent.id,
            ..Target::of(instance)
        },
    })
}
