use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    access::{Grant, Permission, Whoami},
    project::{CreateRequest, Inspection, Project, UpdateRequest},
};

use crate::tokens::Caller;

// A project token sees only its own project.
pub(crate) fn visible(caller: &Caller, project: &Project) -> bool {
    match caller.grant {
        Grant::Project { project: owned, .. } => owned == project.id,
        Grant::Cluster => true,
    }
}

// What a missing project's lookup says, so another project reads the same.
pub(crate) fn hidden(target: &str) -> Error {
    Error::not_found(format!("project not found: {target}"))
}

pub(crate) struct List {
    pub caller: Caller,
}

impl Request for List {
    type Reply = Vec<Project>;

    fn run(self, context: Context<'_>) -> Result<Vec<Project>> {
        let mut projects = context.store.list_projects()?;
        projects.retain(|project| visible(&self.caller, project));
        Ok(projects)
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
        if !visible(&self.caller, &project) {
            return Err(hidden(&self.target));
        }

        Ok(Inspection {
            usage: context.store.project_usage(project.id)?,
            tokens: context.store.count_tokens(project.id)?,
            project,
        })
    }
}

pub(crate) struct Create {
    pub request: CreateRequest,
}

impl Request for Create {
    type Reply = Project;

    fn request_id(&self) -> Option<capsid_model::RequestId> {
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

    fn run(self, _context: Context<'_>) -> Result<Whoami> {
        let Caller {
            principal,
            grant,
            project,
            expires_at,
        } = self.caller;
        let role = match grant {
            Grant::Project { role, .. } => Some(role),
            Grant::Cluster => None,
        };
        Ok(Whoami {
            principal,
            project: project.map(|project| project.name),
            role,
            cluster_admin: grant.allows(Permission::ClusterAdmin),
            expires_at,
            controller: None,
            api_endpoints: Vec::new(),
        })
    }
}
