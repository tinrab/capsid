use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_job::builds::{self, Sandbox};
use capsid_model::{
    RequestId,
    access::{Action, ObjectKind, Verb},
    image::build::{Build, BuildRequest},
};

use crate::{control::secrets::require_no_restart, tokens::Caller};

// What a build starts, which admission hooks look at before it does.
pub(crate) enum Composed {
    Accepted(Box<Build>),

    New(Box<Sandbox>),
}

pub(crate) struct Compose {
    pub caller: Caller,

    pub request: BuildRequest,
}

impl Request for Compose {
    type Reply = Composed;

    fn run(self, context: Context<'_>) -> Result<Composed> {
        if let Some(build) = context.store.replay_image_build(&self.request)? {
            return Ok(Composed::Accepted(Box::new(build)));
        }

        let write = Action::new(ObjectKind::Instance, Verb::Write);
        if !self.caller.holds_here(context.store, write, context.wall)? {
            return Err(Error::denied(
                "building an image needs permission to write instances",
            ));
        }

        let sandbox = Sandbox::compose(context.store, &self.request)?;
        Ok(Composed::New(Box::new(sandbox)))
    }
}

pub(crate) struct Accept {
    pub request: BuildRequest,

    pub sandbox: Sandbox,
}

impl Request for Accept {
    type Reply = Build;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, mut context: Context<'_>) -> Result<Build> {
        require_no_restart(&self.sandbox.run.launch.secrets)?;
        builds::accept(&mut context, self.request, self.sandbox)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Build>;

    fn run(self, context: Context<'_>) -> Result<Vec<Build>> {
        Ok(context.store.list_image_builds()?)
    }
}

pub(crate) struct Get {
    pub id: RequestId,
}

impl Request for Get {
    type Reply = Build;

    fn run(self, context: Context<'_>) -> Result<Build> {
        Ok(context.store.find_image_build(self.id)?)
    }
}

pub(crate) struct Cancel {
    pub id: RequestId,
}

impl Request for Cancel {
    type Reply = Build;

    fn run(self, mut context: Context<'_>) -> Result<Build> {
        builds::cancel(&mut context, self.id)
    }
}
