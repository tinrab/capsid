use capsid_controller::{Context, Request};
use capsid_database::records::Page;
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, ObservedState, OperationKind, RequestId,
    checkpoint::{self, Checkpoint, RestoreReply, State},
};
use capsid_store::PoolAccess;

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
        if store.management_busy(instance.id)? {
            return Err(Error::conflict(
                "instance is owned by a file-management operation",
            ));
        }
        Ok(store.create_checkpoint(&self.request, context.wall)?)
    }
}

pub(crate) struct List {
    pub after: Option<String>,
}

impl Request for List {
    type Reply = Page<Checkpoint>;

    fn run(self, context: Context<'_>) -> Result<Page<Checkpoint>> {
        Ok(context.store.page_checkpoints(self.after.as_deref())?)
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

    fn run(self, context: Context<'_>) -> Result<RestoreReply> {
        let (target, request) = (self.target, self.request.request_id);
        let checkpoint = context.store.checkpoint_restore_target(&target, request)?;
        let instance = checkpoint.instance;
        let accepted =
            context
                .store
                .get_operation_for_request(request, instance, OperationKind::Start)?;
        if accepted.is_none()
            && (context.store.management_busy(instance)?
                || context.store.checkpoint_busy(instance)?)
        {
            return Err(Error::conflict(
                "instance is owned by another lifecycle operation",
            ));
        }

        let checkpoint = context
            .store
            .restore_checkpoint(&target, request, context.wall)?;
        let operation = context
            .store
            .get_operation_for_request(request, instance, OperationKind::Start)?
            .ok_or_else(|| Error::internal("accepted restore is missing its lifecycle receipt"))?;
        Ok(RestoreReply {
            checkpoint,
            operation,
        })
    }
}

pub(crate) struct Share {
    pub target: String,

    pub request: checkpoint::ShareRequest,
}

impl Request for Share {
    type Reply = Checkpoint;

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        Ok(context
            .store
            .share_checkpoint(&self.target, self.request.shared)?)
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
            for instance in context.store.list_all_instances()? {
                if record.restores.contains(&instance.attempt)
                    && matches!(instance.observed, ObservedState::Pending { .. })
                    && !context.store.restart_ready(&instance)?
                {
                    return Err(Error::conflict(
                        "a restore is still starting from this checkpoint",
                    ));
                }
            }
        }
        Ok(context
            .store
            .remove_checkpoint(&self.target, self.request.request_id, context.wall)?)
    }
}
