use capsid_model::{
    access::{Grant, Permission, Whoami},
    project::{CreateRequest, Inspection, Project, UpdateRequest},
};

use crate::access::Caller;
use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};

// A project token sees only its own project.
fn visible(caller: &Caller, project: &Project) -> Result<()> {
    match caller.grant {
        Grant::Project { project: owned, .. } if owned != project.id => Err(Error::not_found(
            format!("project {} not found", project.name),
        )),
        _ => Ok(()),
    }
}

pub(crate) struct List {
    pub(crate) caller: Caller,
}

impl Request for List {
    type Reply = Vec<Project>;

    fn run(self, context: Context<'_>) -> Result<Vec<Project>> {
        let mut projects = context.store.list_projects()?;
        projects.retain(|project| visible(&self.caller, project).is_ok());
        Ok(projects)
    }
}

pub(crate) struct Inspect {
    pub(crate) caller: Caller,

    pub(crate) target: String,
}

impl Request for Inspect {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let project = context.store.find_project(&self.target)?;
        visible(&self.caller, &project)?;
        Ok(Inspection {
            usage: context.store.project_usage(project.id)?,
            tokens: context.store.count_tokens(project.id)?,
            project,
        })
    }
}

pub(crate) struct Create {
    pub(crate) request: CreateRequest,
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
    pub(crate) target: String,

    pub(crate) update: UpdateRequest,
}

impl Request for Update {
    type Reply = Project;

    fn run(self, context: Context<'_>) -> Result<Project> {
        Ok(context.store.update_project(&self.target, &self.update)?)
    }
}

pub(crate) struct Remove {
    pub(crate) target: String,
}

impl Request for Remove {
    type Reply = Project;

    fn run(self, context: Context<'_>) -> Result<Project> {
        Ok(context.store.remove_project(&self.target)?)
    }
}

pub(crate) struct Identify {
    pub(crate) caller: Caller,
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
