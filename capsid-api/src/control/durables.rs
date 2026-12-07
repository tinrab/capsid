use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId, Valid,
    durable::{ClassRequest, ClassSpec, Durable, DurableClass, Inspection},
};
use capsid_store::ClassSource;
use capsid_template::files;

// Resolves the template a class names into the instance spec its sandboxes run.
fn source(context: &mut Context<'_>, spec: &ClassSpec) -> Result<ClassSource> {
    let run = spec.run(spec.name.clone(), None);
    let template = context.store.find_template(&spec.template)?;
    let (manifest, sandbox) = files::select(context.root, &template, &run)?;
    context.worker.validate(&sandbox)?;
    Ok(ClassSource {
        template: template.id,
        manifest,
        sandbox,
    })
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
        let request = self.request;
        if let Some(class) =
            context
                .store
                .replay_durable_class(request.request_id, None, &request.spec)?
        {
            return Ok(class);
        }

        let spec = Valid::create(request.spec)?;
        let source = source(&mut context, &spec)?;
        Ok(context
            .store
            .create_durable_class(request.request_id, spec, source, context.wall)?)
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
        let request = self.request;
        if let Some(class) = context.store.replay_durable_class(
            request.request_id,
            Some(&self.target),
            &request.spec,
        )? {
            return Ok(class);
        }

        let spec = Valid::create(request.spec)?;
        let source = source(&mut context, &spec)?;
        Ok(context
            .store
            .update_durable_class(&self.target, request.request_id, spec, source)?)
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

pub(crate) struct RemoveClass {
    pub target: String,
}

impl Request for RemoveClass {
    type Reply = DurableClass;

    fn run(self, context: Context<'_>) -> Result<DurableClass> {
        Ok(context.store.remove_durable_class(&self.target)?)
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

impl Request for Activate {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let worker = &context.worker;
        Ok(context
            .store
            .activate_durable(&self.class, &self.key, context.wall, &|instance| {
                worker.restart_ready(instance).unwrap_or(false)
            })?)
    }
}

pub(crate) struct Restart {
    pub class: String,

    pub key: String,
}

impl Request for Restart {
    type Reply = Durable;

    fn run(self, context: Context<'_>) -> Result<Durable> {
        Ok(context.store.restart_durable(&self.class, &self.key)?)
    }
}

pub(crate) struct Remove {
    pub class: String,

    pub key: String,
}

impl Request for Remove {
    type Reply = Durable;

    fn run(self, context: Context<'_>) -> Result<Durable> {
        Ok(context.store.remove_durable(&self.class, &self.key)?)
    }
}

pub(crate) fn not_ready(inspection: &Inspection) -> Error {
    let reason = inspection
        .durable
        .blocked
        .as_deref()
        .unwrap_or("it is still starting");
    Error::timed_out(format!(
        "durable sandbox {} is not ready: {reason}",
        inspection.durable.key
    ))
}
