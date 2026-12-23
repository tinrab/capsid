use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    Name, RequestId, Valid,
    access::{
        AccessQuery, Action, GrantRequest, Object, ObjectKind, ObjectTarget, PutRoleRequest,
        Relationship, RevokeRequest, Role, SubjectTarget, Verb,
    },
    time::UnixMillis,
};
use capsid_store::{ControllerStore, Resolved, Scope};

use crate::{
    control::projects::{hidden, owner, owner_for},
    tokens::Caller,
};

const READ: Action = Action::new(ObjectKind::Access, Verb::Read);

// Refuses unless the caller may grant `role` on the object: it needs
// `access.write` there and every action of the role. `access.write` on the
// cluster is enough for a project and what is in it.
pub(crate) fn granted(
    store: &ControllerStore,
    caller: &Caller,
    resolved: &Resolved,
    role: &str,
    now: UnixMillis,
) -> Result<()> {
    if store.may_grant(caller.holder(), role, resolved, now)? {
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
    if let Some(project) = resolved.project
        && !store.reaches_project(caller.holder(), project, now)?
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
        let request = Valid::create(request)?.into_inner();
        let store = context.store;
        let now = context.wall;
        let resolved = resolve(store, &caller, &request.object, now)?;
        let (subject, subject_name) = store.resolve_subject(&request.subject)?;
        granted(store, &caller, &resolved, request.role.as_str(), now)?;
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
        granted(store, &caller, &resolved, request.role.as_str(), now)?;
        Ok(store.revoke(&resolved.object, request.role.as_str(), &subject, now)?)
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
            return Ok(store.list_relationships_on(&resolved.object, now)?);
        }

        if let Some(target) = &query.subject {
            let target: SubjectTarget = target.parse()?;
            let (subject, _) = store.resolve_subject(&target)?;
            if caller.subject.as_ref() != Some(&subject) && !caller.holds_here(store, READ, now)? {
                return Err(caller.denied(READ, &Object::scope(caller.acting())));
            }

            let mut held = store.list_relationships_of(&subject, now)?;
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
        Ok(store.list_relationships(caller.scope, now)?)
    }
}

const ROLE_WRITE: Action = Action::new(ObjectKind::Role, Verb::Write);

// The roles grants in the owner may name: its own, those of the projects
// above it, the cluster's, and the built-in ones.
pub(crate) struct ListRoles {
    pub caller: Caller,

    pub owner: Option<String>,
}

impl Request for ListRoles {
    type Reply = Vec<Role>;

    fn run(self, context: Context<'_>) -> Result<Vec<Role>> {
        let owner = owner(&context, &self.caller, self.owner.as_deref())?;
        Ok(context.store.list_roles(owner)?)
    }
}

pub(crate) struct GetRole {
    pub caller: Caller,

    pub owner: Option<String>,

    pub name: Name,
}

impl Request for GetRole {
    type Reply = Role;

    fn run(self, context: Context<'_>) -> Result<Role> {
        let owner = owner(&context, &self.caller, self.owner.as_deref())?;
        Ok(context.store.find_role(owner, self.name.as_str())?)
    }
}

pub(crate) struct PutRole {
    pub caller: Caller,

    pub owner: Option<String>,

    pub name: Name,

    pub request: PutRoleRequest,
}

impl Request for PutRole {
    type Reply = Role;

    fn run(self, context: Context<'_>) -> Result<Role> {
        let request = Valid::create(self.request)?.into_inner();
        let owner = owner_for(&context, &self.caller, self.owner.as_deref(), ROLE_WRITE)?;
        let role = Role {
            name: self.name,
            owner,
            actions: request.actions,
            built_in: false,
        };
        let refused =
            context
                .store
                .refused_role_change(self.caller.holder(), &role, context.wall)?;
        if let Some(object) = refused {
            return Err(Error::denied(format!(
                "{} may not change {}, which is granted on {object}; changing it needs access.write there and every action the role grants",
                self.caller.principal, role.name
            )));
        }

        Ok(context.store.put_role(owner, &role)?)
    }
}

pub(crate) struct RemoveRole {
    pub caller: Caller,

    pub owner: Option<String>,

    pub name: Name,
}

impl Request for RemoveRole {
    type Reply = Role;

    fn run(self, context: Context<'_>) -> Result<Role> {
        let owner = owner_for(&context, &self.caller, self.owner.as_deref(), ROLE_WRITE)?;
        Ok(context.store.remove_role(owner, self.name.as_str())?)
    }
}
