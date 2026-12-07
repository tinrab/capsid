use capsid_controller::{Context, Request};
use capsid_database::StoreError;
use capsid_error::{Error, Result};
use capsid_model::{
    DesiredState, RequestId,
    access::{Action, Object, ObjectKind, Verb, Whoami},
    api::InstanceRequest,
    cluster::Labels,
    profile::{LimitsUpdate, Terms},
    project::{
        CreateRequest, Inspection, Project, RemoveRequest, Skipped, Transition, UpdateRequest,
    },
};

use crate::{
    control::instances::{self, StartReply},
    tokens::Caller,
};

const READ: Action = Action::new(ObjectKind::Project, Verb::Read);

// What a missing project's lookup says, so a project the caller may not read
// looks the same.
pub(crate) fn hidden(target: &str) -> Error {
    Error::not_found(format!("project not found: {target}"))
}

fn readable(context: &Context<'_>, caller: &Caller, project: &Project) -> Result<bool> {
    let object = Object::project(project.id);
    caller.holds(context.store, READ, &object, Some(project.id), context.wall)
}

pub(crate) struct List {
    pub caller: Caller,

    pub selector: Labels,
}

impl Request for List {
    type Reply = Vec<Project>;

    // The projects the caller may read that carry the selected labels.
    fn run(self, context: Context<'_>) -> Result<Vec<Project>> {
        let mut visible = Vec::new();
        for project in context.store.list_projects()? {
            if project.labels.contains(&self.selector)
                && readable(&context, &self.caller, &project)?
            {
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
        if !readable(&context, &self.caller, &project)? {
            return Err(hidden(&self.target));
        }

        Ok(Inspection {
            usage: context.store.project_usage(project.id)?,
            terms: context.store.project_terms(project.id)?,
            project,
        })
    }
}

// What applies in the selected project: its profile and its restriction.
pub(crate) struct Limits;

impl Request for Limits {
    type Reply = Terms;

    fn run(self, context: Context<'_>) -> Result<Terms> {
        let project = context.store.project();
        Ok(context.store.project_terms(project)?)
    }
}

pub(crate) struct Restrict {
    pub update: LimitsUpdate,
}

impl Request for Restrict {
    type Reply = Terms;

    fn run(self, context: Context<'_>) -> Result<Terms> {
        let project = context.store.restrict_project(&self.update)?;
        Ok(context.store.project_terms(project.id)?)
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

// Removes an empty project, or, with `purge`, starts removing everything in
// it; the controller leader removes the project once it is empty.
pub(crate) struct Remove {
    pub target: String,

    pub request: RemoveRequest,
}

impl Request for Remove {
    type Reply = Project;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Project> {
        if self.request.purge {
            return Ok(context.store.begin_project_removal(
                &self.target,
                self.request.request_id,
                context.wall,
            )?);
        }

        Ok(context.store.remove_project(&self.target)?)
    }
}

pub(crate) struct Suspend {
    pub target: String,
}

impl Request for Suspend {
    type Reply = Transition;

    fn run(self, context: Context<'_>) -> Result<Transition> {
        Ok(context
            .store
            .suspend_project(&self.target, context.wall, None)?)
    }
}

// Admits compute in the project again and starts the instances suspension
// stopped, unless someone changed them since.
pub(crate) struct Resume {
    pub target: String,
}

impl Request for Resume {
    type Reply = Transition;

    fn run(self, mut context: Context<'_>) -> Result<Transition> {
        let project = context.store.find_project(&self.target)?;
        let Some(suspension) = project.suspension.clone() else {
            return Ok(Transition::unchanged(project));
        };

        context.store.set_suspension(project.id, None)?;
        context.store.set_scope(Some(project.id));
        let (mut changed, mut skipped) = (Vec::new(), Vec::new());
        for id in suspension.stopped {
            // An instance removed since needs nothing.
            let instance = match context.store.find_instance(id) {
                Ok(instance) => instance,
                Err(StoreError::NotFound { .. }) => continue,
                Err(error) => return Err(error.into()),
            };
            if instance.desired != DesiredState::Stopped {
                continue;
            }

            let name = instance.spec.name.to_string();
            let request = InstanceRequest {
                request_id: RequestId::new(),
                expected_attempt: None,
            };
            let reason = match instances::start(&mut context, &instance.id.to_string(), &request) {
                Ok(StartReply::Accepted { .. }) => {
                    changed.push(name);
                    continue;
                }
                Ok(StartReply::Waiting { .. }) => {
                    "its previous attempt has not stopped yet; start it again".to_owned()
                }
                Err(error) => error.to_string(),
            };
            skipped.push(Skipped {
                instance: name,
                reason,
            });
        }
        Ok(Transition {
            project: context.store.find_project(project.id)?,
            changed,
            skipped,
        })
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
            ..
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
