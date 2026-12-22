use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    DesiredState, ProjectId, RequestId,
    access::{Action, Object, ObjectKind, Verb, Whoami},
    api::InstanceRequest,
    cluster::Labels,
    keyring::ProjectKey,
    profile::{LimitsUpdate, Terms},
    project::{
        CreateRequest, Inspection, Project, RemoveRequest, Skipped, Transition, UpdateRequest,
    },
};
use capsid_protocol::reason;
use capsid_store::Scope;

use crate::{
    control::instances::{self, StartReply},
    tokens::Caller,
};

const READ: Action = Action::new(ObjectKind::Project, Verb::Read);

const WRITE: Action = Action::new(ObjectKind::Project, Verb::Write);

const ACT: Action = Action::new(ObjectKind::Project, Verb::Act);

// A project is changed from its parent, or for a top-level project from the
// cluster: a project cannot raise its own terms.
pub(crate) fn require_parent(
    context: &Context<'_>,
    caller: &Caller,
    parent: Option<ProjectId>,
) -> Result<()> {
    caller.require(
        context.store,
        WRITE,
        &Object::scope(parent),
        parent,
        context.wall,
    )
}

fn writes_parent(
    context: &Context<'_>,
    caller: &Caller,
    parent: Option<ProjectId>,
) -> Result<bool> {
    caller.holds(
        context.store,
        WRITE,
        &Object::scope(parent),
        parent,
        context.wall,
    )
}

fn acts_on_parent(
    context: &Context<'_>,
    caller: &Caller,
    parent: Option<ProjectId>,
) -> Result<bool> {
    caller.holds(
        context.store,
        ACT,
        &Object::scope(parent),
        parent,
        context.wall,
    )
}

// The project `target` names and its parent, if the caller may see it. A
// caller's own project shows no parent, but still has one.
fn visible(
    context: &Context<'_>,
    caller: &Caller,
    target: &str,
) -> Result<(Project, Option<ProjectId>)> {
    let project = context.store.find_project(target)?;
    if !readable(context, caller, &project)? {
        return Err(hidden(target));
    }

    let parent = context.store.parent_of(project.id)?;
    Ok((project, parent))
}

// The project a request changes, after checking the caller may change it.
pub(crate) fn changed(context: &Context<'_>, caller: &Caller, target: &str) -> Result<Project> {
    let (project, parent) = visible(context, caller, target)?;
    require_parent(context, caller, parent)?;
    Ok(project)
}

// The project a removal takes, after checking the caller may remove it: from
// its parent, or as its creator, which holds `project.act` on the parent and
// `project.write` on the project its grant gave it.
fn removed(context: &Context<'_>, caller: &Caller, target: &str) -> Result<Project> {
    let (project, parent) = visible(context, caller, target)?;
    let own = Some(project.id);
    if writes_parent(context, caller, parent)?
        || acts_on_parent(context, caller, parent)?
            && caller.holds(context.store, WRITE, &Object::scope(own), own, context.wall)?
    {
        return Ok(project);
    }

    Err(caller.denied(WRITE, &Object::scope(parent)))
}

// The project that owns the profiles or roles a request names: a named
// project, else the caller's own, else the cluster.
pub(crate) fn owner(
    context: &Context<'_>,
    caller: &Caller,
    owner: Option<&str>,
) -> Result<Option<ProjectId>> {
    Ok(match owner {
        Some(path) => Some(context.store.find_project(path)?.id),
        None => caller.home,
    })
}

// The owner, after checking the caller holds `action` there.
pub(crate) fn owner_for(
    context: &Context<'_>,
    caller: &Caller,
    owner: Option<&str>,
    action: Action,
) -> Result<Option<ProjectId>> {
    let owner = self::owner(context, caller, owner)?;
    caller.require(
        context.store,
        action,
        &Object::scope(owner),
        owner,
        context.wall,
    )?;
    Ok(owner)
}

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
    pub caller: Caller,

    pub request: CreateRequest,
}

impl Request for Create {
    type Reply = Project;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Project> {
        let parent = match self.request.path.rsplit_once('/') {
            Some((parent, _)) => Some(context.store.find_project(parent)?.id),
            None => None,
        };
        if writes_parent(&context, &self.caller, parent)? {
            return Ok(context.store.create_project_by(
                &self.request,
                context.wall,
                &self.caller.principal,
                None,
            )?);
        }

        // With `project.act`, the creator administers what it creates, under
        // its parent's terms.
        let subject = match &self.caller.subject {
            Some(subject) if acts_on_parent(&context, &self.caller, parent)? => subject,
            _ => return Err(self.caller.denied(WRITE, &Object::scope(parent))),
        };
        if self.request.profile.is_some() {
            return Err(Error::denied(
                "a project created with project.act takes its parent's terms; leave out the profile",
            ));
        }

        Ok(context.store.create_project_by(
            &self.request,
            context.wall,
            &self.caller.principal,
            Some(subject),
        )?)
    }
}

pub(crate) struct Update {
    pub caller: Caller,

    pub target: String,

    pub update: UpdateRequest,
}

impl Request for Update {
    type Reply = Project;

    fn run(self, context: Context<'_>) -> Result<Project> {
        let project = changed(&context, &self.caller, &self.target)?;
        Ok(context
            .store
            .update_project(project.id, &self.update, context.wall)?)
    }
}

// Removes an empty project, or, with `purge`, starts removing everything in
// it; the controller leader removes the project once it is empty.
pub(crate) struct Remove {
    pub caller: Caller,

    pub target: String,

    pub request: RemoveRequest,
}

impl Request for Remove {
    type Reply = Project;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Project> {
        let project = removed(&context, &self.caller, &self.target)?;
        if self.request.purge {
            return Ok(context.store.begin_project_removal(
                project.id,
                self.request.request_id,
                context.wall,
            )?);
        }

        Ok(context.store.remove_project(project.id)?)
    }
}

pub(crate) struct Suspend {
    pub caller: Caller,

    pub target: String,
}

impl Request for Suspend {
    type Reply = Transition;

    fn run(self, context: Context<'_>) -> Result<Transition> {
        let project = changed(&context, &self.caller, &self.target)?;
        Ok(context
            .store
            .suspend_project(project.id, context.wall, None)?)
    }
}

// Gives the project a new data key; the leader reseals its secret values under
// it in the background.
pub(crate) struct RotateKey {
    pub caller: Caller,

    pub target: String,
}

impl Request for RotateKey {
    type Reply = ProjectKey;

    fn run(self, context: Context<'_>) -> Result<ProjectKey> {
        let project = changed(&context, &self.caller, &self.target)?;
        let generation = context
            .store
            .rotate_project_key(&context.keyring.root()?, project.id)?;
        Ok(ProjectKey {
            project: project.id,
            generation,
        })
    }
}

pub(crate) struct Resume {
    pub caller: Caller,

    pub target: String,
}

impl Request for Resume {
    type Reply = Transition;

    fn run(self, mut context: Context<'_>) -> Result<Transition> {
        let project = changed(&context, &self.caller, &self.target)?;
        resume(&mut context, project)
    }
}

// Admits compute in the project again and starts the instances suspension
// stopped, unless someone changed them since.
pub fn resume(context: &mut Context<'_>, project: Project) -> Result<Transition> {
    let Some(suspension) = project.suspension.clone() else {
        return Ok(Transition::unchanged(project));
    };

    context.store.set_suspension(project.id, None)?;
    context.store.set_scope(Scope::Subtree(project.id));
    let (mut changed, mut skipped) = (Vec::new(), Vec::new());
    for id in suspension.stopped {
        // An instance removed since needs nothing.
        let instance = match context.store.find_instance(id) {
            Ok(instance) => instance,
            Err(error) if error.is_not_found() => continue,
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
        let reason = match instances::start(context, &instance.id.to_string(), &request) {
            Ok(StartReply::Accepted { .. }) => {
                changed.push(name);
                continue;
            }
            Ok(StartReply::Waiting { .. }) => {
                "its previous attempt has not stopped yet; start it again".to_owned()
            }
            Err(error) => reason::of(&error),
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

pub(crate) struct Identify {
    pub caller: Caller,
}

impl Request for Identify {
    type Reply = Whoami;

    fn run(self, context: Context<'_>) -> Result<Whoami> {
        let Caller {
            principal,
            subject,
            groups,
            project,
            expires_at,
            ..
        } = self.caller;
        let mut roles = Vec::new();
        for subject in subject.iter().chain(&groups) {
            roles.extend(context.store.list_relationships_of(subject, context.wall)?);
        }
        Ok(Whoami {
            principal,
            project: project.map(|project| project.path),
            roles,
            groups,
            expires_at,
            controller: None,
            api_endpoints: Vec::new(),
        })
    }
}
