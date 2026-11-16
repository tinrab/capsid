use serde_json::Value;

use super::{Owners, remote_attachment_guard, remote_run_options, remote_spec_options};
use crate::{
    api::{Action, CopyTarget, GuestEndpoint, StartReply, attachments, encode, tcp},
    cluster::{
        self,
        attachments::{Access, Target},
        private_services,
    },
    domain::{DesiredState, ObservedState, OperationKind},
    error::{Error, Result},
    host::{self, StateLayout},
    management::preparation,
    node::Capability,
    remote_management::{Desired, Request},
    retention, runs,
    runtime::Channel,
    storage::ArtifactCache,
    store::{NewInstance, Placement},
    supervisor::SupervisorConfig,
};

pub(crate) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, Error> {
    let Owners {
        root,
        worker,
        store,
        images,
        management,
        secret_key,
        ..
    } = owners;
    match action {
        Action::ReserveUpload(bytes, reply) => {
            let reservation = worker.reserve_upload(bytes, &store.list_instances()?)?;
            // Dropping a disconnected receiver also drops its reservation.
            let _ = reply.send(reservation);
            Ok(Value::Null)
        }
        Action::TcpAttach(target, port) => {
            let instance = store.find_instance(&target)?;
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
                return encode(tcp::Selection::Remote {
                    target: Target {
                        node,
                        instance: instance.id,
                        attempt: instance.attempt,
                    },
                });
            }

            let config: SupervisorConfig = host::read_json(&directory.supervisor())?;
            encode(tcp::Selection::Local {
                endpoint: GuestEndpoint {
                    channel: Channel::of(root, &config),
                    attempt: instance.attempt.to_string(),
                    request_id: String::new(),
                },
            })
        }
        Action::Run(request) => {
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

                remote_run_options(&request.run)?;
            }
            encode(runs::start(
                root,
                worker,
                store,
                images,
                request.request_id,
                request.run,
                request.worker,
            )?)
        }
        Action::RunStatus(id) => encode(runs::status(store, id)?),
        Action::CancelRun(id) => encode(runs::cancel(store, id)?),
        Action::Create(request, transfer) => {
            if let Some(creation) =
                store.replay_create_instance(request.request_id, &request.spec)?
            {
                if creation.instance.worker != request.worker {
                    return Err(Error::conflict("request ID belongs to another worker"));
                }
                return encode(creation);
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

                remote_spec_options(&request.spec)?;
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
            encode(creation)
        }
        Action::List => encode(store.list_instances()?),
        Action::Get(target) => encode(store.find_instance(&target)?),
        Action::Operation(id) => encode(store.find_operation(id)?),
        Action::Attempts(target, selected) => match selected {
            Some(id) => encode(store.find_attempt(&target, id)?),
            None => encode(store.list_attempts(&target)?),
        },
        Action::Start(target, request) => {
            let instance = store.find_instance(&target)?;
            if let Some(operation) = store.get_operation_for_request(
                request.request_id,
                instance.id,
                OperationKind::Start,
            )? {
                return encode(StartReply::Accepted { operation });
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
                return encode(StartReply::Waiting {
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
            retention::admit_metadata(root)?;
            encode(StartReply::Accepted {
                operation: store.request_operation(
                    instance.id,
                    request.request_id,
                    OperationKind::Start,
                )?,
            })
        }
        Action::Mutation(target, request, action) => {
            let instance = store.find_instance(&target)?;
            if let Some(operation) =
                store.get_operation_for_request(request.request_id, instance.id, action)?
            {
                return encode(operation);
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
            encode(store.request_operation(instance.id, request.request_id, action)?)
        }
        Action::CopyEndpoint(target, request) => {
            let instance = store.find_instance(&target)?;
            attachments::check_expected(&instance, request.expected_attempt)?;
            if let Some(node) = instance.worker {
                if request.expected_attempt.is_none() {
                    return Err(Error::conflict(
                        "remote copy requires expected_attempt, so a retry never targets a new VM",
                    ));
                }

                if instance.desired != DesiredState::Absent
                    && instance.observed != ObservedState::Removed
                    && let Some(receipt) = store.cached_management_upload(
                        instance.id,
                        request.request_id,
                        &request.action,
                    )?
                {
                    return encode(CopyTarget::Complete { receipt });
                }

                if !matches!(instance.observed, ObservedState::Running { .. }) {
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

                    let report=cluster::placement_candidates(root,&Default::default())?.into_iter()
                    .find(|candidate|candidate.node==node && candidate.report.has(Capability::Management))
                    .ok_or_else(||Error::conflict("stopped remote copy requires an online worker with management support"))?.report;
                    if !store.remote_restart_ready(&instance)? {
                        return encode(CopyTarget::Waiting {
                            instance: instance.id,
                        });
                    }

                    let prepared = preparation::prepare(
                        root,
                        &instance.spec.image,
                        images.management_runtime(),
                    )?;
                    let lease = store.begin_management(
                        &Request {
                            instance: instance.id,
                            expected_attempt: instance.attempt,
                            request: request.request_id,
                            action: request.action,
                            runtime_image: prepared.image.clone(),
                            temporary_bytes: prepared.temporary_bytes,
                            now_ms: host::unix_millis()?,
                        },
                        &report,
                    )?;
                    return encode(CopyTarget::ManagedRemote {
                        target: Target {
                            node,
                            instance: instance.id,
                            attempt: lease.intent.id,
                        },
                    });
                }

                cluster::attachments::require_copy(root, node)?;
                let target = Target {
                    node,
                    instance: instance.id,
                    attempt: instance.attempt,
                };
                cluster::attachments::check(store, &target, Access::Application)?;
                if matches!(request.action, cell_protocol::copy::Action::Upload { .. }) {
                    store.bind_copy(request.request_id, instance.id, &request.action)?;
                }
                return encode(CopyTarget::Remote { target });
            }

            let id = request.request_id;
            if matches!(request.action, cell_protocol::copy::Action::Upload { .. }) {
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

                if !worker.instance_terminated(&instance)? {
                    return encode(CopyTarget::Waiting {
                        instance: instance.id,
                    });
                }

                let attempt = management.start(&instance, id, worker, &store.list_instances()?)?;
                return encode(CopyTarget::Managed {
                    attempt,
                    staging: root.join("management").join(attempt.to_string()),
                });
            }

            let directory = root.attempt(instance.attempt);
            remote_attachment_guard(&instance)?;
            let config: SupervisorConfig = host::read_json(&directory.supervisor())?;
            let channel = Channel::of(root, &config);
            encode(CopyTarget::Running {
                endpoint: GuestEndpoint {
                    channel,
                    attempt: instance.attempt.to_string(),
                    request_id: id.to_string(),
                },
            })
        }
        Action::RemoteManagementAccepted(id) => {
            let lease = store.find_management_lease(id)?;
            if lease.intent.desired != Desired::Open
                || lease.state.terminated()
                || host::unix_millis()? >= lease.intent.expires_ms
            {
                return Err(Error::conflict(
                    "management request closed before copy; retry the original copy identity to inspect its outcome",
                ));
            }
            encode(store.management_accepted(id)?)
        }
        Action::RemoteManagementClose(id) => {
            store.close_management(id)?;
            encode(())
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
