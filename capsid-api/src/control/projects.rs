use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    DesiredState, Instance, OperationKind, RequestId,
    access::{Action, Object, ObjectKind, Verb, Whoami},
    api::InstanceRequest,
    cluster::Labels,
    project::{
        CreateRequest, Inspection, Project, Skipped, Suspension, Transition, UpdateRequest,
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
                && self.caller.holds(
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

// Refuses new compute in the project and stops its running instances,
// remembering them for resume.
pub(crate) struct Suspend {
    pub target: String,
}

impl Request for Suspend {
    type Reply = Transition;

    fn run(self, mut context: Context<'_>) -> Result<Transition> {
        let project = context.store.find_project(&self.target)?;
        if project.suspension.is_some() {
            return Ok(unchanged(project));
        }

        let at = context.wall;
        let suspension = |stopped| Suspension { at, stopped };
        context
            .store
            .set_suspension(project.id, Some(suspension(Vec::new())))?;
        context.store.set_scope(Some(project.id));
        let running: Vec<Instance> = context
            .store
            .list_instances()?
            .into_iter()
            .filter(|instance| instance.desired == DesiredState::Running)
            .collect();
        let (mut stopped, mut changed, mut skipped) = (Vec::new(), Vec::new(), Vec::new());
        for instance in running {
            let target = instance.id.to_string();
            match instances::mutate(&mut context, &target, &operator(), OperationKind::Stop) {
                Ok(_) => {
                    stopped.push(instance.id);
                    changed.push(label(&instance));
                }
                Err(error) => skipped.push(Skipped {
                    instance: label(&instance),
                    reason: error.to_string(),
                }),
            }
        }
        context
            .store
            .set_suspension(project.id, Some(suspension(stopped)))?;
        Ok(Transition {
            project: context.store.get_project(project.id)?,
            changed,
            skipped,
        })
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
            return Ok(unchanged(project));
        };

        context.store.set_suspension(project.id, None)?;
        context.store.set_scope(Some(project.id));
        let (mut changed, mut skipped) = (Vec::new(), Vec::new());
        for id in suspension.stopped {
            let Ok(instance) = context.store.find_instance(id) else {
                continue;
            };
            if instance.desired != DesiredState::Stopped {
                continue;
            }

            let target = instance.id.to_string();
            let reason = match instances::start(&mut context, &target, &operator()) {
                Ok(StartReply::Accepted { .. }) => {
                    changed.push(label(&instance));
                    continue;
                }
                Ok(StartReply::Waiting { .. }) => {
                    "its previous attempt has not stopped yet; start it again".to_owned()
                }
                Err(error) => error.to_string(),
            };
            skipped.push(Skipped {
                instance: label(&instance),
                reason,
            });
        }
        Ok(Transition {
            project: context.store.get_project(project.id)?,
            changed,
            skipped,
        })
    }
}

fn unchanged(project: Project) -> Transition {
    Transition {
        project,
        changed: Vec::new(),
        skipped: Vec::new(),
    }
}

fn operator() -> InstanceRequest {
    InstanceRequest {
        request_id: RequestId::new(),
        expected_attempt: None,
    }
}

fn label(instance: &Instance) -> String {
    instance.spec.name.to_string()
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
