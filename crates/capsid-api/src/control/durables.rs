use capsid_attachment::Target;
use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::{Context, Request};
use capsid_database::target;
use capsid_error::Result;
use capsid_model::{
    DurableClassId, InstanceSpec, RequestId, Valid,
    durable::{ClassRequest, ClassSpec, Durable, DurableClass, Inspection, Shard},
};

// Resolves the image an image class names into the instance spec its
// sandboxes run; a script class runs none.
fn sandbox(context: &mut Context<'_>, spec: &ClassSpec) -> Result<Option<InstanceSpec>> {
    if spec.is_script() {
        return Ok(None);
    }

    let run = spec.run(spec.name.clone(), None)?;
    Ok(Some(context.resolve_stored(&run)?))
}

pub(crate) struct CreateClass {
    pub request: ClassRequest,
}

impl Request for CreateClass {
    type Reply = DurableClass;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, mut context: Context<'_>) -> Result<DurableClass> {
        let mut request = self.request;
        context.store.resolve_egress(
            &mut request.spec.egress,
            Some(&mut request.spec.environment),
        )?;
        if let Some(class) =
            context
                .store
                .replay_durable_class(request.request_id, None, &request.spec)?
        {
            return Ok(class);
        }

        let spec = Valid::create(request.spec)?;
        let sandbox = sandbox(&mut context, &spec)?;
        Ok(context
            .store
            .create_durable_class(request.request_id, spec, sandbox, context.wall)?)
    }
}

pub(crate) struct ListClasses;

impl Request for ListClasses {
    type Reply = Vec<DurableClass>;

    fn run(self, context: Context<'_>) -> Result<Vec<DurableClass>> {
        Ok(context.store.list_durable_classes()?)
    }
}

pub(crate) struct GetClass {
    pub target: String,
}

impl Request for GetClass {
    type Reply = DurableClass;

    fn run(self, context: Context<'_>) -> Result<DurableClass> {
        Ok(context.store.find_durable_class(self.target.as_str())?)
    }
}

pub(crate) struct UpdateClass {
    pub target: String,

    pub request: ClassRequest,
}

impl Request for UpdateClass {
    type Reply = DurableClass;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, mut context: Context<'_>) -> Result<DurableClass> {
        let mut request = self.request;
        context.store.resolve_egress(
            &mut request.spec.egress,
            Some(&mut request.spec.environment),
        )?;
        let target = target::Target::from(&self.target);
        if let Some(class) =
            context
                .store
                .replay_durable_class(request.request_id, Some(&target), &request.spec)?
        {
            return Ok(class);
        }

        let spec = Valid::create(request.spec)?;
        let sandbox = sandbox(&mut context, &spec)?;
        Ok(context.store.update_durable_class(
            target,
            request.request_id,
            spec,
            sandbox,
            context.wall,
        )?)
    }
}

pub(crate) struct RemoveClass {
    pub target: String,
}

impl Request for RemoveClass {
    type Reply = DurableClass;

    fn run(self, context: Context<'_>) -> Result<DurableClass> {
        Ok(context.store.remove_durable_class(&self.target)?)
    }
}

pub(crate) struct ListShards {
    pub target: String,
}

impl Request for ListShards {
    type Reply = Vec<Shard>;

    fn run(self, context: Context<'_>) -> Result<Vec<Shard>> {
        Ok(context.store.list_durable_shards(&self.target)?)
    }
}

pub(crate) struct List {
    pub class: String,
}

impl Request for List {
    type Reply = Vec<Durable>;

    fn run(self, context: Context<'_>) -> Result<Vec<Durable>> {
        Ok(context.store.list_durables(&self.class)?)
    }
}

pub(crate) struct Get {
    pub class: String,

    pub key: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_durable(&self.class, &self.key)?)
    }
}

pub(crate) struct Activate {
    pub class: String,

    pub key: String,
}

// Starts the sandbox, or keeps it up; one that is up for a while yet is
// left as it is, without a write, since its worker reports the requests
// that reach it.
impl Request for Activate {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        context.store.find_durable_class(self.class.as_str())?;
        let candidates = placement_candidates(context.root, context.store)?;
        Ok(context
            .store
            .reach_durable(&self.class, &self.key, context.wall, &candidates)?)
    }
}

pub(crate) struct Restart {
    pub class: String,

    pub key: String,
}

impl Request for Restart {
    type Reply = Durable;

    fn run(self, context: Context<'_>) -> Result<Durable> {
        Ok(context
            .store
            .restart_durable(&self.class, &self.key, context.wall)?)
    }
}

pub(crate) struct Remove {
    pub class: String,

    pub key: String,
}

impl Request for Remove {
    type Reply = Durable;

    fn run(self, context: Context<'_>) -> Result<Durable> {
        Ok(context
            .store
            .remove_durable(&self.class, &self.key, context.wall)?)
    }
}

pub(crate) struct ScriptOwner {
    pub class: String,

    pub key: String,
}

pub(crate) struct Owned {
    pub class: DurableClassId,

    // The host attempt that owns the shard of the key now, as an attachment
    // reaches it; none while the shard has no owner.
    pub owner: Option<Target>,
}

impl Request for ScriptOwner {
    type Reply = Owned;

    fn run(self, context: Context<'_>) -> Result<Owned> {
        let (class, shard) = context.store.find_durable_shard(&self.class, &self.key)?;
        let owner = shard.owner.map(|owner| Target {
            project: class.project,
            node: owner.node,
            instance: owner.instance,
            attempt: owner.attempt,
        });
        Ok(Owned {
            class: class.id,
            owner,
        })
    }
}
