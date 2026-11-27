use std::{num::NonZeroU16, path::PathBuf};

use cell_model::{
    Attempt, AttemptId, DesiredState, Instance, InstanceId, NodeId, ObservedState, Operation,
    OperationId, OperationKind, RequestId, TransferId,
    time::UnixMillis,
};
use cell_protocol::copy;
use cell_model::api::{CopyRequest, CreateRequest, Creation, InstanceRequest, RunRequest};

use super::{InstanceUse, Owners, Request, remote_attachment_guard, require_unpublished};
use crate::{
    api::{GuestEndpoint, attachments},
    attachment::{Access, Target},
    cluster::{self, private_services},
    error::{Error, Result},
    host::{self, StateLayout},
    management::{
        preparation,
        remote::{self, Desired},
    },
    node::Capability,
    runs::{self, RunIntent, RunResponse},
    runtime::Channel,
    storage::ArtifactCache,
    store::{NewInstance, Placement},
    supervisor::SupervisorConfig,
    worker::{self, admission::UploadAllocation},
};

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
    pub(crate) bytes: u64,
}

impl Request for ReserveUpload {
    type Reply = UploadAllocation;

    const ADMITS_RESOURCES: bool = true;

    // Dropping a disconnected receiver also drops its reservation.
    fn run(self, Owners { worker, store, .. }: Owners<'_>) -> Result<UploadAllocation> {
        worker.reserve_upload(self.bytes, &store.list_instances()?)
    }
}

pub(crate) struct TcpAttach {
    pub(crate) target: String,

    pub(crate) port: NonZeroU16,
}

impl Request for TcpAttach {
    type Reply = TcpTarget;

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lease(&self.target))
    }

    fn run(self, owners: Owners<'_>) -> Result<TcpTarget> {
        tcp_attach(owners, &self.target, self.port)
    }
}

pub(crate) struct Run {
    pub(crate) request: RunRequest,
}

impl Request for Run {
    type Reply = RunResponse;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, owners: Owners<'_>) -> Result<RunResponse> {
        run(owners, self.request)
    }
}

pub(crate) struct RunStatus {
    pub(crate) request_id: RequestId,
}

impl Request for RunStatus {
    type Reply = RunResponse;

    fn run(self, owners: Owners<'_>) -> Result<RunResponse> {
        runs::status(owners.store, self.request_id)
    }
}

pub(crate) struct CancelRun {
    pub(crate) request_id: RequestId,
}

impl Request for CancelRun {
    type Reply = RunIntent;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, owners: Owners<'_>) -> Result<RunIntent> {
        runs::cancel(owners.store, self.request_id)
    }
}

pub(crate) struct Create {
    pub(crate) request: CreateRequest,

    pub(crate) transfer: Option<TransferId>,
}

impl Request for Create {
    type Reply = Creation;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, owners: Owners<'_>) -> Result<Creation> {
        create(owners, self.request, self.transfer)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Instance>;

    fn run(self, owners: Owners<'_>) -> Result<Vec<Instance>> {
        Ok(owners.store.list_instances()?)
    }
}

pub(crate) struct Get {
    pub(crate) target: String,
}

impl Request for Get {
    type Reply = Instance;

    fn run(self, owners: Owners<'_>) -> Result<Instance> {
        Ok(owners.store.find_instance(&self.target)?)
    }
}

pub(crate) struct GetOperation {
    pub(crate) id: OperationId,
}

impl Request for GetOperation {
    type Reply = Operation;

    fn run(self, owners: Owners<'_>) -> Result<Operation> {
        Ok(owners.store.find_operation(self.id)?)
    }
}

pub(crate) struct Attempts {
    pub(crate) target: String,
}

impl Request for Attempts {
    type Reply = Vec<Attempt>;

    fn run(self, owners: Owners<'_>) -> Result<Vec<Attempt>> {
        Ok(owners.store.list_attempts(&self.target)?)
    }
}

pub(crate) struct GetAttempt {
    pub(crate) target: String,

    pub(crate) attempt: AttemptId,
}

impl Request for GetAttempt {
    type Reply = Attempt;

    fn run(self, owners: Owners<'_>) -> Result<Attempt> {
        Ok(owners.store.find_attempt(&self.target, self.attempt)?)
    }
}

pub(crate) struct Start {
    pub(crate) target: String,

    pub(crate) request: InstanceRequest,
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

    fn run(self, owners: Owners<'_>) -> Result<StartReply> {
        start(owners, &self.target, &self.request)
    }
}

pub(crate) struct Mutate {
    pub(crate) target: String,

    pub(crate) request: InstanceRequest,

    pub(crate) kind: OperationKind,
}

impl Request for Mutate {
    type Reply = Operation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lifecycle(&self.target))
    }

    fn run(self, owners: Owners<'_>) -> Result<Operation> {
        mutate(owners, &self.target, &self.request, self.kind)
    }
}

pub(crate) struct CopyEndpoint {
    pub(crate) target: String,

    pub(crate) request: CopyRequest,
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

    fn run(self, owners: Owners<'_>) -> Result<CopyTarget> {
        let instance = owners.store.find_instance(&self.target)?;
        attachments::check_expected(&instance, self.request.expected_attempt)?;
        match instance.worker {
            Some(node) => remote_copy_target(owners, node, &instance, &self.request),
            None => local_copy_target(owners, &instance, &self.request),
        }
    }
}

pub(crate) struct ManagementAccepted {
    pub(crate) attempt: AttemptId,
}

impl Request for ManagementAccepted {
    type Reply = bool;

    fn run(self, Owners { store, .. }: Owners<'_>) -> Result<bool> {
        let lease = store.find_management_lease(self.attempt)?;
        if lease.intent.desired != Desired::Open
            || lease.state.terminated()
            || UnixMillis::now().reached(lease.intent.expires_ms)
        {
            return Err(Error::conflict(
                "management request closed before copy; retry the original copy identity to inspect its outcome",
            ));
        }
        Ok(store.management_accepted(self.attempt)?)
    }
}

pub(crate) struct ManagementClose {
    pub(crate) attempt: AttemptId,
}

impl Request for ManagementClose {
    type Reply = ();

    fn run(self, owners: Owners<'_>) -> Result<()> {
        owners.store.close_management(self.attempt)?;
        Ok(())
    }
}

fn tcp_attach(
    Owners { root, store, .. }: Owners<'_>,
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

    let config: SupervisorConfig = host::read_json(&directory.supervisor())?;
    Ok(TcpTarget::Local {
        endpoint: GuestEndpoint {
            channel: Channel::of(root, &config.launch()),
            attempt: instance.attempt,
        },
    })
}

fn run(
    Owners {
        root,
        worker,
        store,
        images,
        secret_key,
        ..
    }: Owners<'_>,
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
        cluster::require_worker(root, node)?;
        cluster::egress_authority::require(root, node, request.run.launch.egress)?;
        if !request.run.launch.secret_environment.is_empty() {
            cluster::require_secret_worker(root, node)?;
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
    Owners {
        root,
        worker,
        store,
        secret_key,
        ..
    }: Owners<'_>,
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
        cluster::require_worker(root, node)?;
        cluster::egress_authority::require(root, node, request.spec.egress)?;
        if request.spec.private_network.is_some() {
            private_services::require(root, node)?;
        }

        if !request.spec.secret_environment.is_empty() {
            cluster::require_secret_worker(root, node)?;
        }

        require_unpublished(&request.spec.published_ports)?;
    }

    store.check_secret_bindings(
        secret_key,
        &request.spec.secret_environment,
        &request.spec.environment,
    )?;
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
    Owners {
        root,
        worker,
        store,
        management,
        secret_key,
        ..
    }: Owners<'_>,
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
        cluster::require_worker(root, node)?;
        cluster::egress_authority::require(root, node, instance.spec.egress)?;
        if instance.spec.private_network.is_some() {
            private_services::require(root, node)?;
        }
        if !instance.spec.secret_environment.is_empty() {
            cluster::require_secret_worker(root, node)?;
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
    Owners {
        store, management, ..
    }: Owners<'_>,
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
    owners: Owners<'_>,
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
        && let Some(receipt) = owners.store.cached_management_upload(
            instance.id,
            request.request_id,
            &request.action,
        )?
    {
        return Ok(CopyTarget::Complete { receipt });
    }

    if !matches!(instance.observed, ObservedState::Running { .. }) {
        return stopped_remote_copy_target(owners, node, instance, request);
    }

    cluster::attachments::require_worker(owners.root, node, &[Capability::RemoteCopy])?;
    let target = Target {
        node,
        instance: instance.id,
        attempt: instance.attempt,
    };
    cluster::attachments::check(owners.store, &target, Access::Application)?;
    if matches!(request.action, copy::Action::Upload { .. }) {
        owners
            .store
            .bind_copy(request.request_id, instance.id, &request.action)?;
    }
    Ok(CopyTarget::Remote { target })
}

// A stopped remote instance is copied through a management boot on its worker.
fn stopped_remote_copy_target(
    Owners {
        root,
        store,
        images,
        ..
    }: Owners<'_>,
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

    let report = cluster::placement_candidates(root, &Default::default())?
        .into_iter()
        .find(|candidate| candidate.node == node && candidate.report.has(Capability::Management))
        .ok_or_else(|| {
            Error::conflict("stopped remote copy requires an online worker with management support")
        })?
        .report;
    if !store.remote_restart_ready(instance)? {
        return Ok(CopyTarget::Waiting {
            instance: instance.id,
        });
    }

    let prepared = preparation::prepare(root, &instance.spec.image, images.management_runtime())?;
    let lease = store.begin_management(
        &remote::Request {
            instance: instance.id,
            expected_attempt: instance.attempt,
            request: request.request_id,
            action: request.action.clone(),
            runtime_image: prepared.image.clone(),
            temporary_bytes: prepared.temporary_bytes,
            now_ms: UnixMillis::now(),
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
    Owners {
        root,
        worker,
        store,
        management,
        ..
    }: Owners<'_>,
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
    let config: SupervisorConfig = host::read_json(&root.attempt(instance.attempt).supervisor())?;
    Ok(CopyTarget::Running {
        endpoint: GuestEndpoint {
            channel: Channel::of(root, &config.launch()),
            attempt: instance.attempt,
        },
    })
}
