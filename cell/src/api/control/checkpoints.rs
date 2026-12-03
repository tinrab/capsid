use std::path::Path;

use cell_host::StateLayout;
use cell_model::{
    DesiredState, IdempotentRequest, ObservedState, OperationKind, RequestId,
    api::Creation,
    checkpoint::{self, Checkpoint, ForkRequest, RestoreReply, State},
    cluster::Labels,
};
use cell_store::{
    ControllerStore, NewInstance, Placement, PoolAccess, node::Capability, placement::Candidate,
};

use crate::{
    cluster,
    controller::{Context, Request},
    error::{Error, Result},
    supervisor::{
        SupervisorConfig,
        checkpoint::{quota, verify_manifest},
    },
    worker::IntentStore,
};

pub(crate) struct Create {
    pub(crate) request: checkpoint::CreateRequest,
}

impl Request for Create {
    type Reply = Checkpoint;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        let Context {
            store, management, ..
        } = context;
        if let Some(record) = store.replay_create_checkpoint(&self.request)? {
            return Ok(record);
        }

        let instance = store.find_instance(&self.request.instance)?;
        store.pool_access(instance.id, PoolAccess::Lifecycle)?;
        if management.busy(instance.id) || store.management_busy(instance.id)? {
            return Err(Error::conflict(
                "instance is owned by a file-management operation",
            ));
        }
        Ok(store.create_checkpoint(&self.request)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Checkpoint>;

    fn run(self, context: Context<'_>) -> Result<Vec<Checkpoint>> {
        Ok(context
            .store
            .list_checkpoints()?
            .into_iter()
            .filter(|record| !matches!(record.state, State::Deleted))
            .collect())
    }
}

pub(crate) struct Get {
    pub(crate) target: String,
}

impl Request for Get {
    type Reply = Checkpoint;

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        Ok(context.store.find_checkpoint(&self.target)?)
    }
}

pub(crate) struct Restore {
    pub(crate) target: String,

    pub(crate) request: IdempotentRequest,
}

impl Request for Restore {
    type Reply = RestoreReply;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<RestoreReply> {
        let Context {
            root,
            worker,
            store,
            management,
            ..
        } = context;
        let (target, request) = (self.target, self.request.request_id);
        let checkpoint = store.checkpoint_restore_target(&target, request)?;
        let instance = store.find_instance(checkpoint.instance)?;
        if let Some(operation) =
            store.get_operation_for_request(request, instance.id, OperationKind::Start)?
        {
            let checkpoint = store.restore_checkpoint(&target, request)?;
            return Ok(RestoreReply {
                checkpoint,
                operation,
            });
        }

        if management.busy(instance.id)
            || store.management_busy(instance.id)?
            || store.checkpoint_busy(instance.id)?
        {
            return Err(Error::conflict(
                "instance is owned by another lifecycle operation",
            ));
        }

        let ready = if instance.worker.is_some() {
            store.remote_restart_ready(&instance)?
        } else {
            worker.restart_ready(&instance)?
        };
        if instance.desired != DesiredState::Stopped || !ready {
            return Err(Error::conflict(
                "restore requires a stopped instance with confirmed VMM termination",
            ));
        }

        let manifest = checkpoint
            .manifest
            .as_ref()
            .ok_or_else(|| Error::conflict("checkpoint has no complete manifest"))?;
        // A worker verifies its own checkpoint files when the restore starts.
        if instance.worker.is_none() {
            let config: SupervisorConfig =
                cell_host::read_json(&root.attempt(checkpoint.source_attempt).supervisor())?;
            verify_manifest(manifest, root, &config.runtime.firecracker()?.firecracker)?;
            quota::reserve(root, manifest.stored_bytes())?;
            worker.admit_restart(&instance, &store.list_instances()?)?;
        }

        let checkpoint = store.restore_checkpoint(&target, request)?;
        if instance.worker.is_none() {
            worker.reserve_attempt(&store.find_instance(instance.id)?)?;
        }

        let operation = store
            .get_operation_for_request(request, instance.id, OperationKind::Start)?
            .ok_or_else(|| Error::internal("accepted restore is missing its lifecycle receipt"))?;
        Ok(RestoreReply {
            checkpoint,
            operation,
        })
    }
}

pub(crate) struct Fork {
    pub(crate) target: String,

    pub(crate) request: ForkRequest,
}

impl Request for Fork {
    type Reply = Creation;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Creation> {
        let Context {
            root,
            worker,
            store,
            ..
        } = context;
        let record = store.find_checkpoint(&self.target)?;
        let manifest = record
            .manifest
            .as_ref()
            .ok_or_else(|| Error::conflict("checkpoint has no complete manifest"))?;
        let mut spec = manifest.spec.clone();
        spec.name = self.request.name;
        if let Some(creation) = store.replay_create_instance(self.request.request_id, &spec)? {
            return Ok(creation);
        }

        if !matches!(record.state, State::Ready) {
            return Err(Error::conflict("checkpoint is not ready to fork"));
        }

        let source = store.find_instance(record.instance)?;
        let Some(source_worker) = source.worker else {
            if self.request.node.is_some() || self.request.labels.is_some() {
                return Err(Error::conflict(
                    "a checkpoint captured on the controller host is restored only there",
                ));
            }

            worker.validate(&spec)?;
            let creation = store
                .create_instance(NewInstance::new(self.request.request_id, spec).fork(record.id))?;
            worker.reserve_attempt(&creation.instance)?;
            return Ok(creation);
        };

        worker.validate_image(&spec)?;
        let new = NewInstance::new(self.request.request_id, spec).fork(record.id);
        let creation = match (self.request.node, &self.request.labels) {
            // Without a placement the fork starts beside its source, which
            // holds the checkpoint's files.
            (None, None) => {
                cluster::require_worker(store, root, source_worker, &[Capability::Execution])?;
                store.create_instance(NewInstance {
                    placement: Placement::Worker(source_worker),
                    ..new
                })?
            }
            (Some(node), _) => {
                let candidates = compatible(store, root, &Labels::default(), manifest)?;
                if !candidates.iter().any(|candidate| candidate.node == node) {
                    return Err(Error::conflict(format!(
                        "worker {node} is not an online worker that can restore this checkpoint"
                    )));
                }
                store.create_instance(new.targeted(node, &candidates))?
            }
            (None, Some(labels)) => {
                let candidates = compatible(store, root, labels, manifest)?;
                if candidates.is_empty() {
                    return Err(Error::busy(
                        "no online worker with these labels can restore this checkpoint",
                    ));
                }
                store.create_instance(new.scheduled(&candidates))?
            }
        };
        Ok(creation)
    }
}

// The workers that serve these labels and report the CPU, kernel, and VMM the
// checkpoint was captured with.
fn compatible(
    store: &ControllerStore,
    root: &Path,
    labels: &Labels,
    manifest: &checkpoint::Manifest,
) -> Result<Vec<Candidate>> {
    Ok(cluster::placement_candidates(store, root, labels)?
        .into_iter()
        .filter(|candidate| {
            candidate.report.has(Capability::Execution)
                && candidate.report.restore.as_ref() == Some(&manifest.compatibility)
        })
        .collect())
}

pub(crate) struct Export {
    pub(crate) target: String,
}

impl Request for Export {
    type Reply = Checkpoint;

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        Ok(context.store.export_checkpoint(&self.target)?)
    }
}

pub(crate) struct Remove {
    pub(crate) target: String,

    pub(crate) request: IdempotentRequest,
}

impl Request for Remove {
    type Reply = Checkpoint;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        let Context { worker, store, .. } = context;
        let record = store.checkpoint_remove_target(&self.target, self.request.request_id)?;
        // A restore or fork clones the checkpoint's files while it starts; once
        // its VMM runs from the clones, the checkpoint can go.
        if !matches!(record.state, State::Deleted) {
            for instance in store.list_instances()? {
                let terminated = if instance.worker.is_some() {
                    store.remote_restart_ready(&instance)?
                } else {
                    worker.instance_terminated(&instance)?
                };
                if record.restores.contains(&instance.attempt)
                    && matches!(instance.observed, ObservedState::Pending { .. })
                    && !terminated
                {
                    return Err(Error::conflict(
                        "a restore is still starting from this checkpoint",
                    ));
                }
            }
        }
        Ok(store.remove_checkpoint(&self.target, self.request.request_id)?)
    }
}
