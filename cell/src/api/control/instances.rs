//! Instances, runs, attempts, exec, copy, and logs.

use super::*;

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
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
            let reservation = worker.reserve_upload(bytes, &store.list()?)?;
            // Dropping a disconnected receiver also drops its reservation.
            let _ = reply.send(reservation);
            Ok(Value::Null)
        }
        Action::TcpAttach(target, port) => {
            let instance = store.get(&target)?;
            if !matches!(
                instance.observed,
                ObservedState::Running { application_ready, .. }
                    if application_ready || instance.spec.process.readiness.is_none()
            ) || instance.desired != crate::domain::DesiredState::Running
            {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "TCP attachment requires a running, ready instance".into(),
                ));
            }
            if !instance
                .spec
                .published_ports
                .iter()
                .any(|declared| declared.guest_port == port)
            {
                return Err(ApiError(StatusCode::FORBIDDEN, "guest port is not declared for this instance; declare a TCP publication when creating it".into()));
            }
            let directory = root.join("attempts").join(instance.attempt.to_string());
            if let Some(node) = instance.worker {
                return encode(tcp::Selection::Remote {
                    target: crate::cluster::attachments::Target {
                        node,
                        instance: instance.id,
                        attempt: instance.attempt,
                    },
                });
            }
            let config: SupervisorConfig = host::read_json(&directory.join("supervisor.json"))?;
            encode(tcp::Selection::Local {
                endpoint: GuestEndpoint {
                    socket: crate::supervisor::vm_root(root, &config).join("vsock.sock"),
                    attempt: instance.attempt.to_string(),
                    request_id: String::new(),
                },
            })
        }
        Action::Run(request) => {
            if store.creation(request.request_id)?.is_none()
                && store.run_intent(request.request_id)?.is_none()
            {
                store.check_secret_bindings(
                    secret_key,
                    &request.run.secret_environment,
                    &request.run.environment,
                )?;
            }
            if let Some(node) = request.worker
                && store.creation(request.request_id)?.is_none()
                && store.run_intent(request.request_id)?.is_none()
            {
                crate::cluster::require_worker(root, node)?;
                crate::cluster::egress::require(root, node, request.run.egress)?;
                if !request.run.secret_environment.is_empty() {
                    crate::cluster::require_secret_worker(root, node)?;
                }
                remote_run_options(&request.run)?;
            }
            encode(crate::runs::start(
                root,
                worker,
                store,
                images,
                request.request_id,
                request.run,
                request.worker,
            )?)
        }
        Action::RunStatus(id) => encode(crate::runs::status(store, id)?),
        Action::CancelRun(id) => encode(crate::runs::cancel(store, id)?),
        Action::Create(request, transfer) => {
            if let Some(creation) = store.creation_for_request(request.request_id, &request.spec)? {
                if creation.instance.worker != request.worker {
                    return Err(ApiError(
                        StatusCode::CONFLICT,
                        "request ID belongs to another worker".into(),
                    ));
                }
                return encode(creation);
            }
            store.validate_private_attachment(request.spec.private_network.as_ref())?;
            if let Some(node) = request.worker {
                crate::cluster::require_worker(root, node)?;
                crate::cluster::egress::require(root, node, request.spec.egress)?;
                if request.spec.private_network.is_some() {
                    crate::cluster::private_services::require(root, node)?;
                }
                if !request.spec.secret_environment.is_empty() {
                    crate::cluster::require_secret_worker(root, node)?;
                }
                remote_spec_options(&request.spec)?;
            }
            store.check_secret_bindings(
                secret_key,
                &request.spec.secret_environment,
                &request.spec.env,
            )?;
            let mut guard = ArtifactCache::open(root).try_lock()?;
            if request.worker.is_some() {
                worker.validate_image(&request.spec)?;
            } else {
                worker.validate(&request.spec)?;
            }
            let creation = store.create_on(request.request_id, request.spec, request.worker)?;
            if let Some(transfer) = transfer {
                guard.consume(transfer)?;
            }
            encode(creation)
        }
        Action::List => encode(store.list()?),
        Action::Get(target) => encode(store.get(&target)?),
        Action::Operation(id) => encode(store.operation(id)?),
        Action::Attempts(target, selected) => match selected {
            Some(id) => encode(store.attempt(&target, id)?),
            None => encode(store.attempts(&target)?),
        },
        Action::Start(target, request) => {
            let instance = store.get(&target)?;
            if let Some(operation) = store.operation_for_request(
                request.request_id,
                instance.id,
                OperationKind::Start,
            )? {
                return encode(StartReply::Accepted { operation });
            }
            if instance.desired != crate::domain::DesiredState::Stopped
                || !matches!(
                    instance.observed,
                    ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                )
            {
                return Err(ApiError(StatusCode::CONFLICT, "start requires a stopped or failed instance; stop and confirm termination first".into()));
            }
            if request
                .expected_attempt
                .is_some_and(|id| id != instance.attempt)
            {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "instance attempt changed".into(),
                ));
            }
            if management.busy(instance.id) {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "instance is in use by a file-management operation".into(),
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
                crate::cluster::require_worker(root, node)?;
                crate::cluster::egress::require(root, node, instance.spec.egress)?;
                if instance.spec.private_network.is_some() {
                    crate::cluster::private_services::require(root, node)?;
                }
                if !instance.spec.secret_environment.is_empty() {
                    crate::cluster::require_secret_worker(root, node)?;
                }
            }
            store.check_secret_bindings(
                secret_key,
                &instance.spec.secret_environment,
                &instance.spec.env,
            )?;
            crate::retention::admit_metadata(root)?;
            encode(StartReply::Accepted {
                operation: store.request(instance.id, request.request_id, OperationKind::Start)?,
            })
        }
        Action::Mutation(target, request, action) => {
            let instance = store.get(&target)?;
            if let Some(operation) =
                store.operation_for_request(request.request_id, instance.id, action)?
            {
                return encode(operation);
            }
            if request
                .expected_attempt
                .is_some_and(|id| id != instance.attempt)
            {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "instance attempt changed".into(),
                ));
            }
            if action == OperationKind::Remove && management.busy(instance.id) {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "instance is in use by a file-management operation".into(),
                ));
            }
            encode(store.request(instance.id, request.request_id, action)?)
        }
        Action::ExecSession(target, request) => {
            let instance = store.get(&target)?;
            attachments::check_expected(&instance, request.expected_attempt)?;
            if !matches!(instance.observed, ObservedState::Running { .. }) {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "exec requires a running instance".into(),
                ));
            }
            let directory = root.join("attempts").join(instance.attempt.to_string());
            remote_attachment_guard(&instance)?;
            let config: SupervisorConfig = host::read_json(&directory.join("supervisor.json"))?;
            let socket = crate::supervisor::vm_root(root, &config).join("vsock.sock");
            if !matches!(host::guest_request(&socket, instance.attempt, "exec-capabilities", cell_protocol::GuestAction::Capabilities),
            Ok(cell_protocol::GuestResult::Capabilities { exec_session_version, .. }) if exec_session_version == cell_protocol::session::VERSION)
            {
                return Err(ApiError(StatusCode::CONFLICT, "guest runtime does not support streaming exec; rebuild the image with current guest assets before starting a new instance".into()));
            }
            encode(host::guest_request(
                &socket,
                instance.attempt,
                &request.request_id.to_string(),
                cell_protocol::GuestAction::ExecSession {
                    argv: request.argv,
                    overrides: request.overrides,
                    options: request.options,
                    initial_size: request.initial_size,
                },
            )?)
        }
        Action::CopyEndpoint(target, request) => {
            let instance = store.get(&target)?;
            attachments::check_expected(&instance, request.expected_attempt)?;
            if let Some(node) = instance.worker {
                if request.expected_attempt.is_none() {
                    return Err(ApiError(StatusCode::CONFLICT, "remote copy requires expected_attempt; use a current CLI and preserve the selected attempt".into()));
                }
                if instance.desired != crate::domain::DesiredState::Absent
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
                    if instance.desired != crate::domain::DesiredState::Stopped
                        || !matches!(
                            instance.observed,
                            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                        )
                    {
                        return Err(ApiError(
                            StatusCode::CONFLICT,
                            "copy requires a running or confirmed stopped instance".into(),
                        ));
                    }
                    let report=crate::cluster::placement_candidates(root,&Default::default())?.into_iter()
                    .find(|candidate|candidate.node==node && candidate.report.has(Capability::Management))
                    .ok_or_else(||ApiError(StatusCode::CONFLICT,"stopped remote copy requires an online worker with management support".into()))?.report;
                    if !store.remote_restart_ready(&instance)? {
                        return encode(CopyTarget::Waiting {
                            instance: instance.id,
                        });
                    }
                    let prepared = crate::management::preparation::prepare(
                        root,
                        &instance.spec.image,
                        images.management_runtime(),
                    )?;
                    let lease = store.begin_management(
                        &crate::remote_management::Request {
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
                        target: crate::cluster::attachments::Target {
                            node,
                            instance: instance.id,
                            attempt: lease.intent.id,
                        },
                    });
                }
                crate::cluster::attachments::require_copy(root, node)?;
                let target = crate::cluster::attachments::Target {
                    node,
                    instance: instance.id,
                    attempt: instance.attempt,
                };
                crate::cluster::attachments::check(
                    store,
                    &target,
                    crate::cluster::attachments::Access::Application,
                )?;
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
                if instance.desired == crate::domain::DesiredState::Absent
                    || !matches!(
                        instance.observed,
                        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                    )
                {
                    return Err(ApiError(
                        StatusCode::CONFLICT,
                        "copy requires a running or confirmed stopped instance".into(),
                    ));
                }
                if !worker.instance_terminated(&instance)? {
                    return encode(CopyTarget::Waiting {
                        instance: instance.id,
                    });
                }
                let attempt = management.start(&instance, id, worker, &store.list()?)?;
                return encode(CopyTarget::Managed {
                    attempt,
                    staging: root.join("management").join(attempt.to_string()),
                });
            }
            let directory = root.join("attempts").join(instance.attempt.to_string());
            remote_attachment_guard(&instance)?;
            let config: SupervisorConfig = host::read_json(&directory.join("supervisor.json"))?;
            let socket = crate::supervisor::vm_root(root, &config).join("vsock.sock");
            if !matches!(host::guest_request(&socket, instance.attempt, "copy-capabilities", cell_protocol::GuestAction::Capabilities),
            Ok(cell_protocol::GuestResult::Capabilities { file_copy_version: Some(version), .. }) if version == cell_protocol::copy::VERSION)
            {
                return Err(ApiError(StatusCode::CONFLICT, "guest runtime does not support file copy; rebuild guest assets and start a new instance".into()));
            }
            if matches!(request.action, cell_protocol::copy::Action::Upload { .. }) {
                let boot: Value = host::read_json(
                    &crate::supervisor::vm_root(root, &config).join("config.json"),
                )?;
                if !boot
                    .get("drives")
                    .and_then(Value::as_array)
                    .is_some_and(|drives| {
                        drives.iter().any(|drive| {
                            drive.get("drive_id").and_then(Value::as_str) == Some("private")
                                && drive.get("cache_type").and_then(Value::as_str)
                                    == Some("Writeback")
                        })
                    })
                {
                    return Err(ApiError(StatusCode::CONFLICT, "this running instance uses a legacy disk cache mode; stop it to copy through a management guest, or create an instance with current host binaries".into()));
                }
            }
            encode(CopyTarget::Running {
                endpoint: GuestEndpoint {
                    socket,
                    attempt: instance.attempt.to_string(),
                    request_id: id.to_string(),
                },
            })
        }
        Action::RemoteManagementAccepted(id) => {
            let lease = store.management_lease(id)?;
            if lease.intent.desired != crate::remote_management::Desired::Open
                || lease.state.terminated()
                || host::unix_millis()? >= lease.intent.expires_ms
            {
                return Err(ApiError(StatusCode::CONFLICT,"management request closed before copy; retry the original copy identity to inspect its outcome".into()));
            }
            encode(store.management_accepted(id)?)
        }
        Action::RemoteManagementClose(id) => {
            store.close_management(id)?;
            encode(())
        }
        Action::SessionAttach(target, id, expected) => {
            let instance = store.get(&target)?;
            attachments::check_expected(&instance, expected)?;
            if !matches!(instance.observed, ObservedState::Running { .. }) {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "attachment requires a running instance".into(),
                ));
            }
            let directory = root.join("attempts").join(instance.attempt.to_string());
            remote_attachment_guard(&instance)?;
            let config: SupervisorConfig = host::read_json(&directory.join("supervisor.json"))?;
            // This private actor response is consumed by the upgrade handler only.
            encode(GuestEndpoint {
                socket: crate::supervisor::vm_root(root, &config).join("vsock.sock"),
                attempt: instance.attempt.to_string(),
                request_id: id.to_string(),
            })
        }
        Action::Exec(target, request) => {
            let instance = store.get(&target)?;
            attachments::check_expected(&instance, request.expected_attempt)?;
            if !matches!(instance.observed, ObservedState::Running { .. }) {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "exec requires a running instance".to_owned(),
                ));
            }
            let directory = root.join("attempts").join(instance.attempt.to_string());
            remote_attachment_guard(&instance)?;
            let config: SupervisorConfig = host::read_json(&directory.join("supervisor.json"))?;
            let result = host::guest_request(
                &crate::supervisor::vm_root(root, &config).join("vsock.sock"),
                instance.attempt,
                &request.request_id.to_string(),
                cell_protocol::GuestAction::Exec {
                    argv: request.argv,
                    overrides: request.overrides,
                },
            )?;
            encode(result)
        }
        Action::ExecStatus(target, id, expected) => {
            let instance = store.get(&target)?;
            attachments::check_expected(&instance, expected)?;
            let directory = root.join("attempts").join(instance.attempt.to_string());
            let result =
                match host::read_json::<SupervisorConfig>(&directory.join("supervisor.json")) {
                    Ok(config) => host::guest_request(
                        &crate::supervisor::vm_root(root, &config).join("vsock.sock"),
                        instance.attempt,
                        "exec-status",
                        cell_protocol::GuestAction::ExecStatus {
                            exec_id: id.to_string(),
                        },
                    )
                    .unwrap_or(cell_protocol::GuestResult::Exec {
                        state: cell_protocol::ExecState::Unknown,
                    }),
                    Err(_) => cell_protocol::GuestResult::Exec {
                        state: cell_protocol::ExecState::Unknown,
                    },
                };
            encode(result)
        }
        Action::Logs(target, offset, serial, selected) => {
            let instance = store.get(&target)?;
            let selected = selected.unwrap_or(instance.attempt);
            if instance.worker.is_some()
                && let Some(log) = store.remote_completion_log(instance.id, selected, serial)?
            {
                return encode(log.chunk(offset));
            }
            let attempt = store.attempt(&instance.id.to_string(), selected)?;
            if instance
                .completion
                .as_ref()
                .is_some_and(|c| c.attempt.id == attempt.id)
                && let Some(log) = store.completion_log(instance.id, serial)?
            {
                return encode(log.chunk(offset));
            }
            if instance.worker.is_some() {
                return Err(ApiError(StatusCode::CONFLICT,"remote attempt completion logs are not available or have left controller retention; live attachment routing is pending".into()));
            }
            let name = if serial {
                "serial-log.json"
            } else {
                "application-log.json"
            };
            let log = match host::read_json::<RetainedLog>(
                &root
                    .join("attempts")
                    .join(attempt.id.to_string())
                    .join(name),
            ) {
                Ok(log) => log,
                Err(e) if e.kind() == io::ErrorKind::NotFound => RetainedLog::default(),
                Err(e) => return Err(e.into()),
            };
            log.validate()?;
            encode(log.chunk(offset))
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
