//! Dispatch accepted API requests on the single control-state owner.

use super::*;
use crate::worker::IntentStore as _;

fn remote_attachment_guard(instance: &crate::domain::Instance) -> io::Result<()> {
    if instance.worker.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "remote attachment routing is not available yet",
        ));
    }
    Ok(())
}
fn remote_spec_options(spec: &InstanceSpec) -> io::Result<()> {
    if !spec.published_ports.is_empty() || !spec.restart.is_never() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "remote runs require no publications or automatic restart; use a cluster service declaration to publish ports",
        ));
    }
    Ok(())
}
fn remote_run_options(run: &RunSpec) -> io::Result<()> {
    if !run.published_ports.is_empty() || !run.restart.is_never() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "remote runs require no publications or automatic restart; use a cluster service declaration to publish ports",
        ));
    }
    Ok(())
}

pub(super) fn refresh_admission(
    root: &std::path::Path,
    worker: &mut Worker,
    store: &ControllerStore,
    images: &ImageJobs,
    management: &crate::management::Jobs,
) -> io::Result<crate::admission::Reservations> {
    // An unreadable owner must never leave a previously smaller budget usable.
    worker.reserve_auxiliary(None);
    let helpers = management.reservations()?
        + crate::volume_jobs::reservations(root, store)?
        + crate::template::files::reservations(root, store)?;
    let resources = images.reservations()? + helpers;
    worker.reserve_publications(store.publication_memory_mib().map_err(io::Error::other)?);
    worker.reserve_auxiliary(Some(resources));
    Ok(helpers)
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep control-state owners explicit at this single dispatch boundary."
)]
pub(super) fn dispatch(
    action: Action,
    root: &std::path::Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    images: &mut ImageJobs,
    pruner: &mut Pruner,
    pulls: &mut PullJobs,
    management: &mut crate::management::Jobs,
    secret_key: Option<&crate::secrets::HostKey>,
) -> Result<Value, ApiError> {
    worker.reserve_acquisitions(pulls.reservations());
    let request = match &action {
        Action::PoolCreate(value) => Some(value.request_id),
        Action::PoolMutate(_, value) => Some(value.request_id),
        Action::PoolClaim(_, value) => Some(value.request_id),
        Action::TemplateCreate(value) => Some(value.request_id),
        Action::TemplateRemove(_, value) => Some(value.request_id),
        Action::CheckpointCreate(value) => Some(value.request_id),
        Action::CheckpointRestore(_, value) | Action::CheckpointRemove(_, value) => {
            Some(value.request_id)
        }
        Action::WorkspaceCreate(value) => Some(value.request_id),
        Action::WorkspaceAttach(_, value) => Some(value.request_id),
        Action::WorkspaceDetach(_, value) => Some(value.request_id),
        Action::WorkspaceRemove(_, value) => Some(*value),
        Action::GroupCreate(value) => Some(value.request_id),
        Action::GroupSubmit(_, value) => Some(value.request_id),
        Action::GroupCancel(_, value) | Action::GroupRemove(_, value) => Some(value.request_id),
        Action::NetworkCreate(value) => Some(value.request_id),
        Action::NetworkRemove(_, value) => Some(*value),
        Action::SecretPut(value) => Some(value.request_id),
        Action::EgressPut(value) => Some(value.request_id),
        Action::EgressRemove(value) => Some(value.request_id),
        Action::EgressRevoke(_, value) => Some(value.request_id),
        Action::Deploy(value) => Some(value.request_id),
        Action::WorkloadRemove(_, value) => Some(value.request_id),
        Action::WorkloadRollback(_, value) => Some(value.request_id),
        Action::WorkloadScale(_, value) => Some(value.request_id),
        Action::Autoscale(_, value) => Some(value.request_id),
        Action::AutoscaleQueueMutation(_, value) => Some(value.request_id),
        Action::JobRetry(_, value) => Some(value.request_id),
        Action::VolumeCreate(value) => Some(value.request_id),
        Action::VolumeRemove(_, value) | Action::CancelRun(value) => Some(*value),
        Action::Pull(value) => Some(value.request_id),
        Action::Run(value) => Some(value.request_id),
        Action::Prune(value) => Some(value.request_id),
        Action::ImportImage(value, _) => Some(value.request_id),
        Action::Create(value, _) => Some(value.request_id),
        Action::Start(_, value) | Action::Mutation(_, value, _) => Some(value.request_id),
        Action::Exec(_, value) => Some(value.request_id),
        Action::ExecSession(_, value) => Some(value.request_id),
        Action::CopyEndpoint(_, value) => Some(value.request_id),
        _ => None,
    };
    if request.is_some_and(RequestId::is_internal) {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "request ID belongs to an automatic restart operation".into(),
        ));
    }
    let checkpoint_target = match &action {
        Action::Start(target, _)
        | Action::Mutation(target, _, _)
        | Action::Exec(target, _)
        | Action::ExecSession(target, _)
        | Action::CopyEndpoint(target, _)
        | Action::TcpAttach(target, _) => Some(target.as_str()),
        Action::WorkspaceAttach(_, request) => Some(request.instance.as_str()),
        _ => None,
    };
    if let Some(target) = checkpoint_target {
        let instance = store.get(target)?;
        let lifecycle = matches!(
            action,
            Action::Start(..) | Action::Mutation(..) | Action::WorkspaceAttach(..)
        );
        store.pool_access(instance.id, lifecycle)?;
        if store.checkpoint_busy(instance.id)? || store.template_busy(instance.id)? {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "instance is owned by an active checkpoint or template capture".into(),
            ));
        }
    }
    if matches!(
        &action,
        Action::ReserveUpload(_, _)
            | Action::TemplateCreate(_)
            | Action::GroupSubmit(_, _)
            | Action::Deploy(_)
            | Action::WorkloadRollback(_, _)
            | Action::WorkloadScale(_, _)
            | Action::VolumeCreate(_)
            | Action::Run(_)
            | Action::Create(_, _)
            | Action::Start(_, _)
            | Action::CheckpointRestore(_, _)
            | Action::CopyEndpoint(_, _)
    ) && let Err(error) = refresh_admission(root, worker, store, images, management)
    {
        // Existing receipts remain replayable. New admission fails closed
        // through the unavailable worker budget, while stop remains usable.
        eprintln!("shared resource reservations: {error}");
    }
    match action {
        Action::PoolCreate(request) => {
            if let Some(record) = store.pool_create_replay(&request)? {
                return encode(store.inspect_pool(&record.id.to_string())?);
            }
            request.spec.validate()?;
            let run = request.spec.run();
            let template = store.template(&request.spec.template)?;
            let (manifest, sandbox) = crate::template::files::select(root, &template, &run)?;
            worker.validate(&sandbox)?;
            let record = store.create_pool(request, template.id, manifest, sandbox)?;
            encode(store.inspect_pool(&record.id.to_string())?)
        }
        Action::Pools => encode(
            store
                .pools()?
                .into_iter()
                .filter(|record| record.state != crate::pool::State::Removed)
                .collect::<Vec<_>>(),
        ),
        Action::Pool(target) => encode(store.inspect_pool(&target)?),
        Action::PoolMutate(target, request) => encode(store.mutate_pool(&target, request)?),
        Action::PoolClaim(target, request) => {
            let claim =
                store.claim_pool(&target, request, &host::boot_time()?, host::unix_millis()?)?;
            encode(crate::pool::runtime::commit_claim(root, store, claim)?)
        }
        Action::PoolClaimLookup(target) => encode(store.pool_claim(&target)?),
        Action::PoolClaimCancel(target) => {
            encode(store.end_pool_claim(&target, crate::pool::End::Cancelled, None)?)
        }
        Action::PoolRelease(target, expected) => {
            encode(store.end_pool_claim(&target, crate::pool::End::Released, Some(expected))?)
        }
        Action::WorkspaceCreate(request) => encode(store.create_workspace(request)?),
        Action::WorkspaceData(source) => {
            encode(crate::workspace::data::select(root, store, source, None)?)
        }
        Action::WorkspaceDataCheck(source) => {
            crate::workspace::data::authorize(store, source, None, false)?;
            encode(())
        }
        Action::Workspaces => encode(store.workspaces()?),
        Action::Workspace(target) => encode(store.inspect_workspace(&target)?),
        Action::WorkspaceAttach(target, request) => {
            encode(store.attach_workspace(&target, request)?)
        }
        Action::WorkspaceAttachment(id) => encode(store.workspace_attachment(id)?),
        Action::WorkspaceDetach(id, request) => encode(store.detach_workspace(id, request)?),
        Action::WorkspaceRemove(target, request) => {
            encode(store.remove_workspace(&target, request)?)
        }
        Action::GroupCreate(request) => {
            let group = store.create_job_group(request.request_id, request.spec)?;
            encode(store.inspect_job_group(&group.id.to_string())?)
        }
        Action::Groups => encode(store.job_groups()?),
        Action::Group(target) => encode(store.inspect_job_group(&target)?),
        Action::GroupSubmit(target, request) => {
            // Resolve accepted identities before consulting mutable live prerequisites.
            let workload = if let Some(workload) =
                store.group_submission(&target, request.request_id, &request.spec)?
            {
                workload
            } else {
                worker.validate_egress(request.spec.egress)?;
                store.validate_private_attachment(request.spec.private_network.as_ref())?;
                if request.spec.private_network.is_some()
                    && matches!(request.spec.placement, crate::workload::Placement::Local)
                {
                    crate::egress::preflight_private()?;
                }
                if !request.spec.secret_environment.is_empty() {
                    store.check_secret_bindings(
                        secret_key,
                        &request.spec.secret_environment,
                        &request.spec.environment,
                    )?;
                }
                let source =
                    crate::workload::sources::select_template(root, worker, store, &request.spec)?;
                store.submit_group_job_with_source(
                    &target,
                    request.request_id,
                    request.spec,
                    source,
                )?
            };
            let mut inspection = crate::workload::runtime::inspect(root, store, workload)?;
            inspection.job_submission = store
                .job_submission(request.request_id)?
                .map(|id| store.job_run(&inspection.workload.id.to_string(), id))
                .transpose()?;
            encode(inspection)
        }
        Action::GroupCancel(target, request) => {
            let group = store.cancel_job_group(&target, request.request_id)?;
            encode(store.inspect_job_group(&group.id.to_string())?)
        }
        Action::GroupRemove(target, request) => {
            let group = store.remove_job_group(&target, request.request_id)?;
            encode(store.inspect_job_group(&group.id.to_string())?)
        }
        Action::PrivateConnect(request) => {
            let (service, target) = store.private_destination(&request, None)?;
            crate::private_network::verify_source(
                root,
                &store.get(&request.instance.to_string())?,
                &request,
            )?;
            let config: SupervisorConfig = host::read_json(
                &root
                    .join("attempts")
                    .join(target.attempt.to_string())
                    .join("supervisor.json"),
            )?;
            if config.instance != target.id || config.attempt != target.attempt {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "private backend attempt changed".into(),
                ));
            }
            encode(crate::private_network::Route {
                service,
                attempt: target.attempt,
                port: request.port,
                socket: crate::supervisor::vm_root(root, &config).join("vsock.sock"),
            })
        }
        Action::NetworkCreate(request) => {
            let network = store.create_private_network(request.request_id, request.spec)?;
            worker.configure_private_networks(store.private_networks()?);
            encode(network)
        }
        Action::Networks => encode(store.private_networks()?),
        Action::Network(target) => encode(store.private_network(&target)?),
        Action::NetworkStatus(target) => encode(store.inspect_private_network(&target)?),
        Action::NetworkRemove(target, request) => {
            let network = store.remove_private_network(&target, request)?;
            worker.configure_private_networks(store.private_networks()?);
            encode(network)
        }
        Action::SecretPut(request) => {
            let key = secret_key.ok_or_else(|| {
                ApiError(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "managed secrets require daemon --secret-key-file".into(),
                )
            })?;
            encode(store.put_secret(
                request.request_id,
                key,
                &request.name,
                request.expected,
                request.value.expose(),
            )?)
        }
        Action::Secrets => encode(store.secrets()?),
        Action::EgressPut(request) => encode(store.put_egress(
            request.request_id,
            &request.name,
            request.expected,
            request.definition,
        )?),
        Action::EgressRemove(request) => {
            encode(store.remove_egress(request.request_id, request.reference)?)
        }
        Action::EgressList(after) => encode(store.egress_entries(after.as_deref())?),
        Action::EgressNamed(name) => encode(store.egress_named(&name)?.ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                "network configuration not found".into(),
            )
        })?),
        Action::EgressRevision(reference) => encode(store.egress_revision(reference)?),
        Action::EgressGrant(id) => encode(store.egress_grant(id)?),
        Action::EgressInspection(id) => {
            let now = i64::try_from(host::unix_millis()?).map_err(io::Error::other)?;
            encode(store.inspect_egress_grant(id, now)?)
        }
        Action::EgressStatus(target) => {
            crate::domain::validate_instance_selector(&target)?;
            let instance = store.get(&target)?;
            let grant = store
                .egress_grant_for_attempt(instance.attempt)?
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        "no restricted-network grant issued for the current attempt",
                    )
                })?;
            if grant.scope.instance != instance.id || grant.scope.attempt != instance.attempt {
                return Err(
                    io::Error::other("network grant does not match the current execution").into(),
                );
            }
            let now = i64::try_from(host::unix_millis()?).map_err(io::Error::other)?;
            encode(store.inspect_egress_grant(grant.id, now)?)
        }
        Action::EgressOperations(id, filter, after) => {
            encode(store.egress_operations(id, filter, after)?)
        }
        Action::EgressLocal(request) => {
            egress::local_owner(worker, store, &request.handle)?;
            let now = i64::try_from(host::unix_millis()?).map_err(io::Error::other)?;
            encode(store.egress_request(&request.handle, request.action, now)?)
        }
        Action::EgressRevoke(id, request) => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(io::Error::other)?;
            let now = i64::try_from(now.as_millis()).map_err(io::Error::other)?;
            encode(store.revoke_egress_grant(request.request_id, id, now)?)
        }
        Action::Secret(name) => encode(
            store
                .secret(&name)?
                .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "secret not found".into()))?,
        ),
        Action::Node => encode(worker.inspect_node()?),
        Action::NodePolicies => encode(store.node_policies()?),
        Action::NodeLosses => encode(store.worker_losses()?),
        Action::NodeDrain(node, Some(request)) => {
            encode(store.drain_node(node, request, host::unix_millis()?)?)
        }
        Action::NodeDrain(node, None) => encode(store.node_drain(node, host::unix_millis()?)?),
        Action::NodeResume(node, request) => {
            encode(store.resume_node(node, request.request_id, host::unix_millis()?)?)
        }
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
        Action::Deploy(request) => {
            request.spec.validate()?;
            worker.validate_egress(request.spec.egress)?;
            if let Some(workload) = store.workload_deployment(request.request_id, &request.spec)? {
                let mut inspection = crate::workload::runtime::inspect(root, store, workload)?;
                inspection.submission = store.workload_selection(request.request_id)?;
                inspection.job_submission = store
                    .job_submission(request.request_id)?
                    .map(|id| store.job_run(&inspection.workload.id.to_string(), id))
                    .transpose()?;
                return encode(inspection);
            }
            store.validate_private_attachment(request.spec.private_network.as_ref())?;
            if request.spec.private_network.is_some()
                && matches!(request.spec.placement, crate::workload::Placement::Local)
            {
                crate::egress::preflight_private()?;
            }
            if !request.spec.secret_environment.is_empty() {
                store.check_secret_bindings(
                    secret_key,
                    &request.spec.secret_environment,
                    &request.spec.environment,
                )?;
            }
            if !request.spec.publish.is_empty() {
                if matches!(
                    request.spec.placement,
                    crate::workload::Placement::Cluster { .. }
                ) {
                    match store.workload(&request.spec.name) {
                        Ok(workload) => crate::publication::validate_ingress(root, &workload)?,
                        Err(StoreError::WorkloadNotFound(_)) => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                match store.workload(&request.spec.name) {
                    Ok(workload) => crate::publication::validate_scaling(
                        root,
                        &workload,
                        request.spec.replicas,
                    )?,
                    Err(StoreError::WorkloadNotFound(_)) => {
                        worker.reserve_publications(store.publication_memory_mib()?);
                        worker.admit_publication(
                            &store.list()?,
                            request
                                .spec
                                .http
                                .as_ref()
                                .map_or(0, crate::workload::Http::memory_mib),
                        )?;
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            let source =
                crate::workload::sources::select_template(root, worker, store, &request.spec)?;
            let workload =
                store.deploy_workload_with_source(request.request_id, request.spec, source)?;
            let mut inspection = crate::workload::runtime::inspect(root, store, workload)?;
            inspection.submission = store.workload_selection(request.request_id)?;
            inspection.job_submission = store
                .job_submission(request.request_id)?
                .map(|id| store.job_run(&inspection.workload.id.to_string(), id))
                .transpose()?;
            encode(inspection)
        }
        Action::JobRuns(target) => encode(store.job_runs(&target)?),
        Action::JobRun(target, id) => encode(store.job_run(&target, id)?),
        Action::JobRetry(target, request) => {
            let workload = store.retry_job(
                &target,
                request.request_id,
                request.allow_unknown,
                &host::boot_time()?,
            )?;
            let mut inspection = crate::workload::runtime::inspect(root, store, workload)?;
            inspection.job_submission = store
                .job_submission(request.request_id)?
                .map(|id| store.job_run(&inspection.workload.id.to_string(), id))
                .transpose()?;
            encode(inspection)
        }
        Action::WorkloadRevisions(target) => {
            let revisions = store
                .workload_revisions(&target)?
                .into_iter()
                .map(|revision| {
                    Ok(crate::workload::RevisionInspection {
                        source: store.revision_source(revision.id)?,
                        revision,
                    })
                })
                .collect::<Result<Vec<_>, StoreError>>()?;
            encode(revisions)
        }
        Action::WorkloadRollback(target, request) => {
            let workload =
                store.rollback_workload(&target, request.request_id, request.revision)?;
            let mut inspection = crate::workload::runtime::inspect(root, store, workload)?;
            inspection.submission = store.workload_selection(request.request_id)?;
            encode(inspection)
        }
        Action::WorkloadScale(target, request) => {
            let workload = if let Some(workload) =
                store.workload_scaling(&target, request.request_id, request.replicas)?
            {
                workload
            } else {
                let current = store.workload(&target)?;
                crate::publication::validate_scaling(root, &current, request.replicas)?;
                store.scale_workload(&target, request.request_id, request.replicas)?
            };
            let mut inspection = crate::workload::runtime::inspect(root, store, workload)?;
            inspection.submission = store.workload_selection(request.request_id)?;
            encode(inspection)
        }
        Action::Autoscale(target, request) => {
            let workload = store.mutate_autoscale(&target, &request)?;
            encode(crate::workload::runtime::inspect(root, store, workload)?)
        }
        Action::AutoscaleQueue(target) => {
            let workload = store.workload(&target)?;
            encode(store.autoscale_queue(workload.id)?)
        }
        Action::AutoscaleQueueMutation(target, request) => {
            encode(store.mutate_autoscale_queue(&target, &request, &host::boot_time()?)?)
        }
        Action::AutoscaleQueueReport(target, report) => {
            encode(store.report_autoscale_queue(&target, &report, &host::boot_time()?)?)
        }
        Action::Workloads => encode(store.workloads()?),
        Action::Workload(target) => encode(crate::workload::runtime::inspect(
            root,
            store,
            store.workload(&target)?,
        )?),
        Action::WorkloadRemove(target, request) => {
            let workload = store.remove_workload(&target, request.request_id)?;
            encode(crate::workload::runtime::inspect(root, store, workload)?)
        }
        Action::VolumeCreate(request) => {
            request.spec.validate()?;
            if let Some(volume) =
                store.volume_creation(request.request_id, &request.spec, request.worker)?
            {
                return encode(volume);
            }
            if let Some(node) = request.worker {
                let candidate = crate::cluster::placement_candidates(root, &Default::default())?
                    .into_iter()
                    .find(|candidate| {
                        candidate.node == node
                            && candidate.report.remote_volume_version
                                == Some(crate::remote_volumes::VERSION)
                    })
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::WouldBlock,
                            "volume creation requires the owning worker online with volume support",
                        )
                    })?;
                store.admit_remote_volume(node, &candidate.report, request.spec.size_mib)?;
                return encode(store.create_volume_on(
                    request.request_id,
                    request.spec,
                    Some(node),
                )?);
            }
            crate::volume_jobs::check_backend(root)?;
            if crate::volume_jobs::reservations(root, store)?.memory_mib
                / crate::volume_jobs::RESERVATION_MIB
                >= crate::volume::MAX_PROVISIONING_JOBS as u64
            {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "volume provisioning capacity is busy; deleting and failed workers retain their reservations until termination").into());
            }
            worker.admit_volume(request.spec.size_mib, &store.list()?)?;
            encode(store.create_volume(request.request_id, request.spec)?)
        }
        Action::Volumes => encode(store.volumes()?),
        Action::Volume(target) => {
            let volume = store.volume(&target)?;
            let (instances, runs) = store.volume_references(volume.id)?;
            encode(crate::volume::Inspection {
                workspaces: store.volume_workspaces(volume.id)?,
                workloads: store.volume_workloads(volume.id)?,
                ownership: match volume.worker {
                    Some(worker) => crate::volume::Ownership::RemoteUnknown { worker },
                    None => crate::disk::DiskLease::ownership(
                        root,
                        crate::disk::Disk::Volume(volume.id),
                    )?,
                },
                volume,
                instances,
                runs,
            })
        }
        Action::VolumeRemove(target, request) => {
            if let Some(volume) = store.volume_removal(&target, request)? {
                return encode(volume);
            }
            if store.volume(&target)?.worker.is_none() {
                crate::volume_jobs::check_backend(root)?;
            }
            encode(store.remove_volume(&target, request)?)
        }
        Action::Pull(request) => encode(pulls.start(request, images)?),
        Action::PullStatus(id) => encode(pulls.get(id)?),
        Action::Prune(request) => encode(pruner.start(request, store, images)?),
        Action::PruneStatus(id) => encode(pruner.get(id)?),
        Action::ImportImage(request, transfer) => {
            let mut guard = ArtifactCache::open(root).try_lock()?;
            let job = images.import(request)?;
            if let Some(transfer) = transfer {
                guard.consume(transfer)?;
            }
            encode(job)
        }
        Action::Images => encode(images.list()?),
        Action::Image(name) => encode(images.inspection(&name)?),
        Action::Preparation(id) => encode(images.get(id)?),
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
        Action::TemplateCreate(request) => {
            if let Some(record) = store.template_create_replay(&request)? {
                return encode(store.inspect_template(&record.id.to_string())?);
            }
            let instance = store.get(&request.instance)?;
            store.pool_access(instance.id, true)?;
            if instance.worker.is_some()
                || instance.desired != crate::domain::DesiredState::Stopped
                || !matches!(instance.observed, ObservedState::Stopped { .. })
            {
                return Err(StoreError::Conflict(
                    "template capture requires an explicitly stopped local standalone source"
                        .into(),
                )
                .into());
            }
            if management.busy(instance.id) || store.management_busy(instance.id)? {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "template source still has a file-management owner; wait for its operation to finish").into());
            }
            if !worker.restart_ready(&instance)? {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "template source application termination is not confirmed; stop it and wait for cleanup").into());
            }
            let _cache = ArtifactCache::open(root).try_lock()?;
            let reservation = crate::template::files::reservation(root, &instance.spec)?;
            let reserved = worker.reservations(&store.list()?, None)?
                + worker.auxiliary().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "template capture is waiting for shared storage reservations",
                    )
                })?;
            crate::template::files::headroom(
                root,
                reservation.saturating_add(reserved.disk_bytes),
            )?;
            let record = store.create_template(&request, reservation)?;
            encode(store.inspect_template(&record.id.to_string())?)
        }
        Action::Templates => {
            let mut values = Vec::new();
            for record in store.templates()? {
                if record.state != crate::template::State::Deleted {
                    values.push(store.inspect_template(&record.id.to_string())?);
                }
            }
            encode(values)
        }
        Action::Template(target) => encode(store.inspect_template(&target)?),
        Action::TemplateRemove(target, request) => {
            let record = store.remove_template(&target, request.request_id)?;
            encode(store.inspect_template(&record.id.to_string())?)
        }
        Action::CheckpointCreate(request) => {
            if let Some(record) = store.checkpoint_create_replay(&request)? {
                return encode(record);
            }
            let instance = store.get(&request.instance)?;
            store.pool_access(instance.id, true)?;
            if management.busy(instance.id) || store.management_busy(instance.id)? {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "instance is owned by a file-management operation".into(),
                ));
            }
            encode(store.create_checkpoint(&request)?)
        }
        Action::Checkpoints => encode(
            store
                .checkpoints()?
                .into_iter()
                .filter(|record| !matches!(record.state, crate::checkpoint::State::Deleted))
                .collect::<Vec<_>>(),
        ),
        Action::Checkpoint(target) => encode(store.checkpoint(&target)?),
        Action::CheckpointRestore(target, request) => {
            let checkpoint = store.checkpoint_restore_target(&target, request.request_id)?;
            let instance = store.get(&checkpoint.instance.to_string())?;
            if let Some(operation) = store.operation_for_request(
                request.request_id,
                instance.id,
                OperationKind::Start,
            )? {
                let checkpoint = store.restore_checkpoint(&target, request.request_id)?;
                return encode(serde_json::json!({"checkpoint":checkpoint,"operation":operation}));
            }
            if management.busy(instance.id)
                || store.management_busy(instance.id)?
                || store.checkpoint_busy(instance.id)?
            {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "instance is owned by another lifecycle operation".into(),
                ));
            }
            if instance.desired != crate::domain::DesiredState::Stopped
                || !worker.restart_ready(&instance)?
            {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "restore requires a stopped instance with confirmed VMM termination".into(),
                ));
            }
            let manifest = checkpoint.manifest.as_ref().ok_or_else(|| {
                ApiError(
                    StatusCode::CONFLICT,
                    "checkpoint has no complete manifest".into(),
                )
            })?;
            let config: SupervisorConfig = host::read_json(
                &root
                    .join("attempts")
                    .join(checkpoint.source_attempt.to_string())
                    .join("supervisor.json"),
            )?;
            manifest.verify(root, &config.firecracker)?;
            crate::checkpoint::quota::reserve(root, manifest.stored_bytes())?;
            worker.admit_restart(&instance, &store.list()?)?;
            let checkpoint = store.restore_checkpoint(&target, request.request_id)?;
            worker.reserve_attempt(&store.get(&instance.id.to_string())?)?;
            let operation = store
                .operation_for_request(request.request_id, instance.id, OperationKind::Start)?
                .ok_or_else(|| {
                    io::Error::other("accepted restore is missing its lifecycle receipt")
                })?;
            encode(serde_json::json!({"checkpoint":checkpoint,"operation":operation}))
        }
        Action::CheckpointRemove(target, request) => {
            let record = store.checkpoint_remove_target(&target, request.request_id)?;
            if !matches!(record.state, crate::checkpoint::State::Deleted) {
                let instance = store.get(&record.instance.to_string())?;
                if record.restores.contains(&instance.attempt)
                    && !worker.instance_terminated(&instance)?
                {
                    return Err(ApiError(
                        StatusCode::CONFLICT,
                        "restored VM still owns checkpoint inputs".into(),
                    ));
                }
            }
            encode(store.remove_checkpoint(&target, request.request_id)?)
        }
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
                        .find(|candidate|candidate.node==node && candidate.report.management_version==Some(crate::remote_management::VERSION))
                        .ok_or_else(||ApiError(StatusCode::CONFLICT,"stopped remote copy requires an online worker with management_version=1".into()))?.report;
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
    }
}
