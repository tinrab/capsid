use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId,
    access::{Action, Object, ObjectKind, Verb, Whoami},
    project::{CreateRequest, Inspection, Project, UpdateRequest},
};

use crate::tokens::Caller;

const READ: Action = Action::new(ObjectKind::Project, Verb::Read);

// What a missing project's lookup says, so a project the caller may not read
// looks the same.
pub(crate) fn hidden(target: &str) -> Error {
    Error::not_found(format!("project not found: {target}"))
}

pub(crate) struct List {
    pub caller: Caller,
}

impl Request for List {
    type Reply = Vec<Project>;

    // The projects the caller may read.
    fn run(self, context: Context<'_>) -> Result<Vec<Project>> {
        let mut visible = Vec::new();
        for project in context.store.list_projects()? {
            if self.caller.holds(
                context.store,
                READ,
                &Object::project(project.id),
                Some(project.id),
                context.wall,
            )? {
                visible.push(project);
            }
        }
        Ok(visible)
    }
}

pub(crate) struct Get {
    pub caller: Caller,

    pub target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let project = context.store.find_project(&self.target)?;
        if !self.caller.holds(
            context.store,
            READ,
            &Object::project(project.id),
            Some(project.id),
            context.wall,
        )? {
            return Err(hidden(&self.target));
        }

        Ok(Inspection {
            usage: context.store.project_usage(project.id)?,
            project,
        })
    }
}

pub(crate) struct Create {
    pub request: CreateRequest,
}

impl Request for Create {
    type Reply = Project;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Project> {
        Ok(context.store.create_project(&self.request, context.wall)?)
    }
}

pub(crate) struct Update {
    pub target: String,

    pub update: UpdateRequest,
}

impl Request for Update {
    type Reply = Project;

    fn run(self, context: Context<'_>) -> Result<Project> {
        Ok(context.store.update_project(&self.target, &self.update)?)
    }
}

pub(crate) struct Remove {
    pub target: String,
}

impl Request for Remove {
    type Reply = Project;

    fn run(self, context: Context<'_>) -> Result<Project> {
        Ok(context.store.remove_project(&self.target)?)
    }
}

pub(crate) struct Identify {
    pub caller: Caller,
}

impl Request for Identify {
    type Reply = Whoami;

    fn run(self, context: Context<'_>) -> Result<Whoami> {
        let Caller {
            principal,
            subject,
            project,
            expires_at,
        } = self.caller;
        let roles = match &subject {
            Some(subject) => context.store.relationships_of(subject, context.wall)?,
            None => Vec::new(),
        };
        Ok(Whoami {
            principal,
            project: project.map(|project| project.name),
            roles,
            expires_at,
            controller: None,
            api_endpoints: Vec::new(),
        })
    }
}
