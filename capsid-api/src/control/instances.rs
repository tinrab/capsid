use std::{num::NonZeroU16, path::PathBuf};

use capsid_artifact::ArtifactCache;
use capsid_attachment::{
    self as attachment, Access, Target,
    selection::{Purpose, Selection},
};
use capsid_attempt::SupervisorConfig;
use capsid_cluster as cluster;
use capsid_controller::{Context, InstanceUse, Request};
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_job::runs;
use capsid_model::{
    Attempt, AttemptId, DesiredState, Instance, InstanceId, NodeId, ObservedState, Operation,
    OperationId, OperationKind, PublishedPort, RequestId, TransferId,
    api::{CopyRequest, CreateRequest, Creation, InstanceRequest, RunRequest},
    management::{self as remote, Desired},
    run::{RunIntent, RunResponse},
};
use capsid_placement::node::Capability;
use capsid_protocol::copy;
use capsid_runtime::Channel;
use capsid_store::{NewInstance, Placement};
use capsid_worker::{
    self as worker,
    admission::UploadAllocation,
    management::{self, Disposal, staging},
};

use crate::GuestEndpoint;

fn remote_attachment_guard(instance: &Instance) -> Result<()> {
    if instance.worker.is_some() {
        return Err(Error::unsupported(
            "remote attachment routing is not available yet",
        ));
    }
    Ok(())
}

fn require_unpublished(published_ports: &[PublishedPort]) -> Result<()> {
    if !published_ports.is_empty() {
        return Err(Error::unsupported(
            "remote runs require no publications; use a cluster service declaration to publish ports",
        ));
    }
    Ok(())
}

pub(crate) enum StartReply {
    Waiting { instance: InstanceId },
    Accepted { operation: Operation },
}

pub(crate) enum CopyTarget {
    ManagedRemote {
        target: Target,
    },
    Complete {
        receipt: copy::Receipt,
    },
    Remote {
        target: Target,
    },
    Running {
        endpoint: GuestEndpoint,
    },
    Waiting {
        instance: InstanceId,
    },
    Managed {
        attempt: AttemptId,
        staging: PathBuf,
    },
}

pub(crate) enum TcpTarget {
    Local { endpoint: GuestEndpoint },

    Remote { target: Target },
}

pub(crate) struct ReserveUpload {
    pub bytes: u64,
}

impl Request for ReserveUpload {
    type Reply = UploadAllocation;

    const ADMITS_RESOURCES: bool = true;

    // Dropping a disconnected receiver also drops its reservation.
    fn run(self, Context { worker, store, .. }: Context<'_>) -> Result<UploadAllocation> {
        worker.reserve_upload(self.bytes, &store.list_instances()?)
    }
}

pub(crate) struct TcpAttach {
    pub target: String,

    pub port: NonZeroU16,
}

impl Request for TcpAttach {
    type Reply = TcpTarget;

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lease(&self.target))
    }

    fn run(self, context: Context<'_>) -> Result<TcpTarget> {
        tcp_attach(context, &self.target, self.port)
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

    pub transfer: Option<TransferId>,
}

impl Request for Create {
    type Reply = Creation;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Creation> {
        create(context, self.request, self.transfer)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Instance>;

    fn run(self, context: Context<'_>) -> Result<Vec<Instance>> {
        Ok(context.store.list_instances()?)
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

    fn run(self, context: Context<'_>) -> Result<StartReply> {
        start(context, &self.target, &self.request)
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

    fn run(self, context: Context<'_>) -> Result<Operation> {
        mutate(context, &self.target, &self.request, self.kind)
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

    fn run(self, context: Context<'_>) -> Result<CopyTarget> {
        let instance = context.store.find_instance(&self.target)?;
        capsid_attachment::selection::check_expected(&instance, self.request.expected_attempt)?;
        match instance.worker {
            Some(node) => remote_copy_target(context, node, &instance, &self.request),
            None => local_copy_target(context, &instance, &self.request),
        }
    }
}

pub(crate) struct ManagementAccepted {
    pub attempt: AttemptId,
}

impl Request for ManagementAccepted {
    type Reply = bool;

    fn run(self, Context { store, wall, .. }: Context<'_>) -> Result<bool> {
        let lease = store.find_management_lease(self.attempt)?;
        if lease.intent.desired != Desired::Open
            || lease.state.terminated()
            || wall.reached(lease.intent.expires_ms)
        {
            return Err(Error::conflict(
                "management request closed before copy; retry the original copy identity to inspect its outcome",
            ));
        }
        Ok(store.management_accepted(self.attempt)?)
    }
}

pub(crate) struct CloseRemoteManagement {
    pub attempt: AttemptId,
}

impl Request for CloseRemoteManagement {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        context.store.close_management(self.attempt)?;
        Ok(())
    }
}

pub(crate) struct InspectManagement {
    pub attempt: AttemptId,
}

impl Request for InspectManagement {
    type Reply = management::State;

    fn run(self, context: Context<'_>) -> Result<management::State> {
        context.management.state(self.attempt)
    }
}

pub(crate) struct DisposeManagement {
    pub attempt: AttemptId,

    pub disposal: Disposal,
}

impl Request for DisposeManagement {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        context.management.close(self.attempt, self.disposal)
    }
}

pub(crate) struct Select {
    pub target: String,

    pub attempt: Option<AttemptId>,

    pub purpose: Purpose,
}

impl Request for Select {
    type Reply = Selection;

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Selection> {
        capsid_attachment::selection::select(store, root, &self.target, self.attempt, self.purpose)
    }
}

fn tcp_attach(
    Context { root, store, .. }: Context<'_>,
    target: &str,
    port: NonZeroU16,
) -> Result<TcpTarget> {
    let instance = store.find_instance(target)?;
    if !matches!(
        instance.observed,
        ObservedState::Running { application_ready, .. }
            if application_ready || instance.spec.process.readiness.is_none()
    ) || instance.desired != DesiredState::Running
    {
        return Err(Error::conflict(
            "TCP attachment requires a running, ready instance",
        ));
    }

    if !instance
        .spec
        .published_ports
        .iter()
        .any(|declared| declared.guest_port == port)
    {
        return Err(Error::denied(
            "guest port is not declared for this instance; declare a TCP publication when creating it",
        ));
    }

    let directory = root.attempt(instance.attempt);
    if let Some(node) = instance.worker {
        return Ok(TcpTarget::Remote {
            target: Target {
                node,
                instance: instance.id,
                attempt: instance.attempt,
            },
        });
    }

    let config: SupervisorConfig = capsid_host::read_json(&directory.supervisor())?;
    Ok(TcpTarget::Local {
        endpoint: GuestEndpoint {
            channel: Channel::of(root, &config.launch()),
            attempt: instance.attempt,
        },
    })
}

fn run(
    Context {
        root,
        worker,
        store,
        images,
        secret_key,
        ..
    }: Context<'_>,
    request: RunRequest,
) -> Result<RunResponse> {
    if store.get_creation(request.request_id)?.is_none()
        && store.get_run_intent(request.request_id)?.is_none()
    {
        store.check_secret_bindings(
            secret_key,
            &request.run.launch.secret_environment,
            &request.run.launch.environment,
        )?;
    }

    if let Some(node) = request.worker
        && store.get_creation(request.request_id)?.is_none()
        && store.get_run_intent(request.request_id)?.is_none()
    {
        capsid_cluster_registry::placement::require_worker(
            store,
            root,
            node,
            &[Capability::Execution],
        )?;
        cluster::egress_authority::require(store, root, node, request.run.launch.egress)?;
        if !request.run.launch.secret_environment.is_empty() {
            capsid_cluster_registry::placement::require_worker(
                store,
                root,
                node,
                &[Capability::Execution, Capability::SecretEnvironment],
            )?;
        }

        require_unpublished(&request.run.launch.published_ports)?;
    }
    runs::start(
        root,
        worker,
        store,
        images,
        request.request_id,
        request.run,
        request.worker,
    )
}

fn create(
    Context {
        root,
        worker,
        store,
        images,
        secret_key,
        ..
    }: Context<'_>,
    request: CreateRequest,
    transfer: Option<TransferId>,
) -> Result<Creation> {
    if let Some(creation) = store.replay_create_instance(request.request_id, &request.spec)? {
        if creation.instance.worker != request.worker {
            return Err(Error::conflict("request ID belongs to another worker"));
        }
        return Ok(creation);
    }

    store.validate_private_attachment(request.spec.private_network.as_ref())?;
    if let Some(node) = request.worker {
        capsid_cluster_registry::placement::require_worker(
            store,
            root,
            node,
            &[Capability::Execution],
        )?;
        cluster::egress_authority::require(store, root, node, request.spec.egress)?;
        if request.spec.private_network.is_some() {
            capsid_cluster_registry::placement::require_private_worker(store, root, node)?;
        }

        if !request.spec.secret_environment.is_empty() {
            capsid_cluster_registry::placement::require_worker(
                store,
                root,
                node,
                &[Capability::Execution, Capability::SecretEnvironment],
            )?;
        }

        require_unpublished(&request.spec.published_ports)?;
    }

    store.check_secret_bindings(
        secret_key,
        &request.spec.secret_environment,
        &request.spec.environment,
    )?;
    // A token names an image by digest only when its project published it or
    // sees a name for it; the digest alone grants nothing.
    if store.requires_references() {
        let project = store.project();
        let image = &request.spec.image;
        if !store.holds_prepared_image(project, image)? && !images.names_image(project, image)? {
            return Err(Error::not_found(format!("image {image} not found")));
        }
    }

    let mut guard = ArtifactCache::open(root).try_lock()?;
    if request.worker.is_some() {
        worker.validate_image(&request.spec)?;
    } else {
        worker.validate(&request.spec)?;
    }

    let creation = store.create_instance(NewInstance {
        placement: Placement::from_worker(request.worker),
        ..NewInstance::new(request.request_id, request.spec)
    })?;
    if let Some(transfer) = transfer {
        guard.consume(transfer)?;
    }
    Ok(creation)
}

fn start(
    Context {
        root,
        worker,
        store,
        management,
        secret_key,
        ..
    }: Context<'_>,
    target: &str,
    request: &InstanceRequest,
) -> Result<StartReply> {
    let instance = store.find_instance(target)?;
    if let Some(operation) =
        store.get_operation_for_request(request.request_id, instance.id, OperationKind::Start)?
    {
        return Ok(StartReply::Accepted { operation });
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

    if management.busy(instance.id) {
        return Err(Error::conflict(
            "instance is in use by a file-management operation",
        ));
    }

    let ready = if instance.worker.is_some() {
        store.remote_restart_ready(&instance)?
    } else {
        worker.restart_ready(&instance)?
    };
    if !ready {
        return Ok(StartReply::Waiting {
            instance: instance.id,
        });
    }

    if let Some(node) = instance.worker {
        capsid_cluster_registry::placement::require_worker(
            store,
            root,
            node,
            &[Capability::Execution],
        )?;
        cluster::egress_authority::require(store, root, node, instance.spec.egress)?;
        if instance.spec.private_network.is_some() {
            capsid_cluster_registry::placement::require_private_worker(store, root, node)?;
        }
        if !instance.spec.secret_environment.is_empty() {
            capsid_cluster_registry::placement::require_worker(
                store,
                root,
                node,
                &[Capability::Execution, Capability::SecretEnvironment],
            )?;
        }
    }

    store.check_secret_bindings(
        secret_key,
        &instance.spec.secret_environment,
        &instance.spec.environment,
    )?;
    worker::admit_metadata(root)?;
    Ok(StartReply::Accepted {
        operation: store.request_operation(
            instance.id,
            request.request_id,
            OperationKind::Start,
        )?,
    })
}

fn mutate(
    Context {
        store, management, ..
    }: Context<'_>,
    target: &str,
    request: &InstanceRequest,
    action: OperationKind,
) -> Result<Operation> {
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

    if action == OperationKind::Remove && management.busy(instance.id) {
        return Err(Error::conflict(
            "instance is in use by a file-management operation",
        ));
    }
    Ok(store.request_operation(instance.id, request.request_id, action)?)
}

fn remote_copy_target(
    context: Context<'_>,
    node: NodeId,
    instance: &Instance,
    request: &CopyRequest,
) -> Result<CopyTarget> {
    if request.expected_attempt.is_none() {
        return Err(Error::conflict(
            "remote copy requires expected_attempt, so a retry never targets a new VM",
        ));
    }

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
        return stopped_remote_copy_target(context, node, instance, request);
    }

    capsid_cluster_registry::placement::require_online_worker(
        context.store,
        context.root,
        node,
        &[Capability::Attachments, Capability::RemoteCopy],
    )?;
    let target = Target {
        node,
        instance: instance.id,
        attempt: instance.attempt,
    };
    attachment::check(context.store, &target, Access::Application)?;
    if matches!(request.action, copy::Action::Upload { .. }) {
        context
            .store
            .bind_copy(request.request_id, instance.id, &request.action)?;
    }
    Ok(CopyTarget::Remote { target })
}

// A stopped remote instance is copied through a management boot on its worker.
fn stopped_remote_copy_target(
    Context {
        root,
        store,
        images,
        wall,
        ..
    }: Context<'_>,
    node: NodeId,
    instance: &Instance,
    request: &CopyRequest,
) -> Result<CopyTarget> {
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

    let report =
        capsid_cluster_registry::placement::placement_candidates(store, root, &Default::default())?
            .into_iter()
            .find(|candidate| {
                candidate.node == node && candidate.report.has(Capability::Management)
            })
            .ok_or_else(|| {
                Error::conflict(
                    "stopped remote copy requires an online worker with management support",
                )
            })?
            .report;
    if !store.remote_restart_ready(instance)? {
        return Ok(CopyTarget::Waiting {
            instance: instance.id,
        });
    }

    let prepared = staging::prepare(root, &instance.spec.image, images.management_runtime())?;
    let lease = store.begin_management(
        &remote::Request {
            instance: instance.id,
            expected_attempt: instance.attempt,
            request: request.request_id,
            action: request.action.clone(),
            runtime_image: prepared.image.clone(),
            temporary_bytes: prepared.temporary_bytes,
            now: wall,
        },
        &report,
    )?;
    Ok(CopyTarget::ManagedRemote {
        target: Target {
            node,
            instance: instance.id,
            attempt: lease.intent.id,
        },
    })
}

fn local_copy_target(
    Context {
        root,
        worker,
        store,
        management,
        ..
    }: Context<'_>,
    instance: &Instance,
    request: &CopyRequest,
) -> Result<CopyTarget> {
    let id = request.request_id;
    if matches!(request.action, copy::Action::Upload { .. }) {
        store.bind_copy(id, instance.id, &request.action)?;
    }

    if !matches!(instance.observed, ObservedState::Running { .. }) {
        if instance.desired == DesiredState::Absent
            || !matches!(
                instance.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            )
        {
            return Err(Error::conflict(
                "copy requires a running or confirmed stopped instance",
            ));
        }

        if !worker.instance_terminated(instance)? {
            return Ok(CopyTarget::Waiting {
                instance: instance.id,
            });
        }

        let attempt = management.start(instance, id, worker, &store.list_instances()?)?;
        return Ok(CopyTarget::Managed {
            attempt,
            staging: root.join("management").join(attempt.to_string()),
        });
    }

    remote_attachment_guard(instance)?;
    let config: SupervisorConfig =
        capsid_host::read_json(&root.attempt(instance.attempt).supervisor())?;
    Ok(CopyTarget::Running {
        endpoint: GuestEndpoint {
            channel: Channel::of(root, &config.launch()),
            attempt: instance.attempt,
        },
    })
}
