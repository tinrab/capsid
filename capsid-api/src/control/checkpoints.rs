use capsid_attempt::SupervisorConfig;
use capsid_checkpoint::{quota, verify_manifest};
use capsid_cluster_registry::placement::{require_worker, restore_candidates};
use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    DesiredState, IdempotentRequest, ObservedState, OperationKind, RequestId,
    api::Creation,
    checkpoint::{self, Checkpoint, ForkRequest, RestoreReply, State},
    cluster::Labels,
};
use capsid_placement::node::Capability;
use capsid_store::{NewInstance, Placement, PoolAccess};
use capsid_worker::IntentStore;

pub(crate) struct Create {
    pub request: checkpoint::CreateRequest,
}

impl Request for Create {
    type Reply = Checkpoint;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        let store = &mut *context.store;
        if let Some(record) = store.replay_create_checkpoint(&self.request)? {
            return Ok(record);
        }

        let instance = store.find_instance(&self.request.instance)?;
        store.pool_access(instance.id, PoolAccess::Lifecycle)?;
        if context.management.busy(instance.id) || store.management_busy(instance.id)? {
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
    pub target: String,
}

impl Request for Get {
    type Reply = Checkpoint;

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        Ok(context.store.find_checkpoint(&self.target)?)
    }
}

pub(crate) struct Restore {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for Restore {
    type Reply = RestoreReply;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, mut context: Context<'_>) -> Result<RestoreReply> {
        let (target, request) = (self.target, self.request.request_id);
        let checkpoint = context.store.checkpoint_restore_target(&target, request)?;
        let instance = context.store.find_instance(checkpoint.instance)?;
        if let Some(operation) =
            context
                .store
                .get_operation_for_request(request, instance.id, OperationKind::Start)?
        {
            let checkpoint = context.store.restore_checkpoint(&target, request)?;
            return Ok(RestoreReply {
                checkpoint,
                operation,
            });
        }

        if context.management.busy(instance.id)
            || context.store.management_busy(instance.id)?
            || context.store.checkpoint_busy(instance.id)?
        {
            return Err(Error::conflict(
                "instance is owned by another lifecycle operation",
            ));
        }

        if instance.desired != DesiredState::Stopped || !context.restart_ready(&instance)? {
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
            let directory = context.root.attempt(checkpoint.source_attempt);
            let config: SupervisorConfig = capsid_host::read_json(&directory.supervisor())?;
            let firecracker = &config.runtime.firecracker()?.firecracker;
            verify_manifest(manifest, context.root, firecracker)?;
            quota::reserve(context.root, manifest.stored_bytes())?;
            context
                .worker
                .admit_restart(&instance, &context.store.all_instances()?)?;
        }

        let checkpoint = context.store.restore_checkpoint(&target, request)?;
        if instance.worker.is_none() {
            let current = context.store.find_instance(instance.id)?;
            context.reserve_committed(&current);
        }

        let operation = context
            .store
            .get_operation_for_request(request, instance.id, OperationKind::Start)?
            .ok_or_else(|| Error::internal("accepted restore is missing its lifecycle receipt"))?;
        Ok(RestoreReply {
            checkpoint,
            operation,
        })
    }
}

pub(crate) struct Fork {
    pub target: String,

    pub request: ForkRequest,
}

impl Request for Fork {
    type Reply = Creation;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, mut context: Context<'_>) -> Result<Creation> {
        let record = context.store.find_checkpoint(&self.target)?;
        let manifest = record
            .manifest
            .as_ref()
            .ok_or_else(|| Error::conflict("checkpoint has no complete manifest"))?;
        let mut spec = manifest.spec.clone();
        spec.name = self.request.name;
        if let Some(creation) = context
            .store
            .replay_create_instance(self.request.request_id, &spec)?
        {
            return Ok(creation);
        }

        if !matches!(record.state, State::Ready) {
            return Err(Error::conflict("checkpoint is not ready to fork"));
        }

        if record.in_place {
            return Err(Error::conflict(
                "an idle checkpoint restores only into its own sandbox",
            ));
        }

        let source = context.store.find_instance(record.instance)?;
        let Some(source_worker) = source.worker else {
            if self.request.node.is_some() || self.request.labels.is_some() {
                return Err(Error::conflict(
                    "a checkpoint captured on the controller host is restored only there",
                ));
            }

            context.worker.validate(&spec)?;
            let new = NewInstance::new(self.request.request_id, spec).fork(record.id);
            let creation = context.store.create_instance(new)?;
            context.reserve_committed(&creation.instance);
            return Ok(creation);
        };

        context.worker.validate_image(&spec)?;
        let new = NewInstance::new(self.request.request_id, spec).fork(record.id);
        let creation = match (self.request.node, &self.request.labels) {
            // Without a placement the fork starts beside its source, which
            // holds the checkpoint's files.
            (None, None) => {
                require_worker(
                    context.store,
                    context.root,
                    source_worker,
                    &[Capability::Execution],
                )?;
                context.store.create_instance(NewInstance {
                    placement: Placement::Worker(source_worker),
                    ..new
                })?
            }
            (Some(node), _) => {
                let candidates =
                    restore_candidates(context.store, context.root, &Labels::default(), manifest)?;
                if !candidates.iter().any(|candidate| candidate.node == node) {
                    return Err(Error::conflict(format!(
                        "worker {node} is not an online worker that can restore this checkpoint"
                    )));
                }
                context
                    .store
                    .create_instance(new.targeted(node, &candidates))?
            }
            (None, Some(labels)) => {
                let candidates = restore_candidates(context.store, context.root, labels, manifest)?;
                if candidates.is_empty() {
                    return Err(Error::busy(
                        "no online worker with these labels can restore this checkpoint",
                    ));
                }
                context.store.create_instance(new.scheduled(&candidates))?
            }
        };
        Ok(creation)
    }
}

pub(crate) struct Export {
    pub target: String,
}

impl Request for Export {
    type Reply = Checkpoint;

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        Ok(context.store.export_checkpoint(&self.target)?)
    }
}

pub(crate) struct Remove {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for Remove {
    type Reply = Checkpoint;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        let record = context
            .store
            .checkpoint_remove_target(&self.target, self.request.request_id)?;
        // A restore or fork clones the checkpoint's files while it starts; once
        // its VMM runs from the clones, the checkpoint can go.
        if !matches!(record.state, State::Deleted) {
            for instance in context.store.all_instances()? {
                if record.restores.contains(&instance.attempt)
                    && matches!(instance.observed, ObservedState::Pending { .. })
                    && !context.instance_terminated(&instance)?
                {
                    return Err(Error::conflict(
                        "a restore is still starting from this checkpoint",
                    ));
                }
            }
        }
        Ok(context
            .store
            .remove_checkpoint(&self.target, self.request.request_id)?)
    }
}
