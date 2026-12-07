use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    ProjectId, RequestId, Validate,
    access::{
        AccessQuery, Action, GrantRequest, Object, ObjectKind, ObjectTarget, PutRoleRequest,
        Relationship, RevokeRequest, Role, SubjectTarget, Verb,
    },
    time::UnixMillis,
};
use capsid_store::{ControllerStore, Resolved, Scope};

use crate::{control::projects::hidden, tokens::Caller};

const READ: Action = Action::new(ObjectKind::Access, Verb::Read);

// Refuses unless the caller may grant `role` on the object: it needs
// `access.write` there and every action of the role, or `access.write` on the
// cluster.
pub(crate) fn granted(
    store: &ControllerStore,
    caller: &Caller,
    resolved: &Resolved,
    role: &str,
    now: UnixMillis,
) -> Result<()> {
    if store.may_grant(caller.subject.as_ref(), role, resolved, now)? {
        return Ok(());
    }

    Err(Error::denied(format!(
        "{} may not grant {role} on {}; granting needs access.write there and every action the role grants",
        caller.principal, resolved.object
    )))
}

// The object a caller names. Records resolve within the selected project; a
// project the caller holds no role in reads as missing, as such records do.
pub(crate) fn resolve(
    store: &ControllerStore,
    caller: &Caller,
    target: &ObjectTarget,
    now: UnixMillis,
) -> Result<Resolved> {
    let resolved = store.resolve_object(target)?;
    let reached = store.reached_projects(caller.subject.as_ref(), now)?;
    if let (Some(reached), Some(project)) = (reached, resolved.project)
        && !reached.contains(&project)
    {
        return Err(hidden(target.name.as_deref().unwrap_or_default()));
    }
    Ok(resolved)
}

pub(crate) struct Grant {
    pub caller: Caller,

    pub request: GrantRequest,
}

impl Request for Grant {
    type Reply = Relationship;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Relationship> {
        let Self { caller, request } = self;
        request.validate()?;
        let store = context.store;
        let now = context.wall;
        let resolved = resolve(store, &caller, &request.object, now)?;
        let (subject, subject_name) = store.resolve_subject(&request.subject)?;
        granted(store, &caller, &resolved, &request.role, now)?;
        let relationship = Relationship {
            object: resolved.object,
            project: resolved.project,
            object_name: Some(resolved.name),
            role: request.role,
            subject,
            subject_name: Some(subject_name),
            created_at: now,
            created_by: caller.principal.clone(),
            expires_at: request.ttl_ms.map(|ttl| now.after(ttl)),
        };
        Ok(store.grant(request.request_id, &relationship)?)
    }
}

pub(crate) struct Revoke {
    pub caller: Caller,

    pub request: RevokeRequest,
}

impl Request for Revoke {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        let Self { caller, request } = self;
        let store = context.store;
        let now = context.wall;
        let resolved = resolve(store, &caller, &request.object, now)?;
        let (subject, _) = store.resolve_subject(&request.subject)?;
        granted(store, &caller, &resolved, &request.role, now)?;
        Ok(store.revoke(&resolved.object, &request.role, &subject, now)?)
    }
}

pub(crate) struct List {
    pub caller: Caller,

    pub query: AccessQuery,
}

impl Request for List {
    type Reply = Vec<Relationship>;

    // One object's relationships need `access.read` on it. A subject's need
    // `access.read` where the caller acts, unless the subject is the caller.
    // Without either, the relationships where the caller acts.
    fn run(self, context: Context<'_>) -> Result<Vec<Relationship>> {
        let Self { caller, query } = self;
        let store = context.store;
        let now = context.wall;
        if let Some(target) = &query.object {
            let target: ObjectTarget = target.parse()?;
            let resolved = resolve(store, &caller, &target, now)?;
            caller.require(store, READ, &resolved.object, resolved.project, now)?;
            return Ok(store.relationships_on(&resolved.object, now)?);
        }

        if let Some(target) = &query.subject {
            let target: SubjectTarget = target.parse()?;
            let (subject, _) = store.resolve_subject(&target)?;
            if caller.subject.as_ref() != Some(&subject) && !caller.holds_here(store, READ, now)? {
                return Err(caller.denied(READ, &Object::scope(caller.acting())));
            }

            let mut held = store.relationships_of(&subject, now)?;
            if caller.subject.as_ref() != Some(&subject) {
                let mut visible = Vec::with_capacity(held.len());
                for relationship in held {
                    let shown = match relationship.project {
                        Some(project) => store.sees(project)?,
                        None => caller.scope == Scope::All,
                    };
                    if shown {
                        visible.push(relationship);
                    }
                }
                held = visible;
            }
            return Ok(held);
        }

        if !caller.holds_here(store, READ, now)? {
            return Err(caller.denied(READ, &Object::scope(caller.acting())));
        }
        Ok(store.relationships(caller.scope, now)?)
    }
}

const ROLE_WRITE: Action = Action::new(ObjectKind::Role, Verb::Write);

// The project whose roles a request names: a named project, else the
// caller's own, else the cluster.
fn role_owner(
    context: &Context<'_>,
    caller: &Caller,
    owner: Option<&str>,
) -> Result<Option<ProjectId>> {
    Ok(match owner {
        Some(path) => Some(context.store.find_project(path)?.id),
        None => caller.home,
    })
}

// The roles grants in the owner may name: its own, those of the projects
// above it, the cluster's, and the built-in ones.
pub(crate) struct Roles {
    pub caller: Caller,

    pub owner: Option<String>,
}

impl Request for Roles {
    type Reply = Vec<Role>;

    fn run(self, context: Context<'_>) -> Result<Vec<Role>> {
        let owner = role_owner(&context, &self.caller, self.owner.as_deref())?;
        Ok(context.store.roles(owner)?)
    }
}

pub(crate) struct GetRole {
    pub caller: Caller,

    pub owner: Option<String>,

    pub name: String,
}

impl Request for GetRole {
    type Reply = Role;

    fn run(self, context: Context<'_>) -> Result<Role> {
        let owner = role_owner(&context, &self.caller, self.owner.as_deref())?;
        Ok(context.store.find_role(owner, &self.name)?)
    }
}

pub(crate) struct PutRole {
    pub caller: Caller,

    pub owner: Option<String>,

    pub request: PutRoleRequest,
}

impl Request for PutRole {
    type Reply = Role;

    fn run(self, context: Context<'_>) -> Result<Role> {
        self.request.validate()?;
        let owner = role_owner(&context, &self.caller, self.owner.as_deref())?;
        self.caller.require(
            context.store,
            ROLE_WRITE,
            &Object::scope(owner),
            owner,
            context.wall,
        )?;
        let role = Role {
            name: self.request.name,
            owner,
            actions: self.request.actions,
            built_in: false,
        };
        Ok(context.store.put_role(owner, &role)?)
    }
}

pub(crate) struct RemoveRole {
    pub caller: Caller,

    pub owner: Option<String>,

    pub name: String,
}

impl Request for RemoveRole {
    type Reply = Role;

    fn run(self, context: Context<'_>) -> Result<Role> {
        let owner = role_owner(&context, &self.caller, self.owner.as_deref())?;
        self.caller.require(
            context.store,
            ROLE_WRITE,
            &Object::scope(owner),
            owner,
            context.wall,
        )?;
        Ok(context.store.remove_role(owner, &self.name)?)
    }
}
