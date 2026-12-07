use std::collections::BTreeSet;

use capsid_controller::{Context, Request};
use capsid_database::StoreError;
use capsid_error::{Error, Result};
use capsid_model::{
    ProjectId,
    access::{Action, Bearer, Object, ObjectTarget, Principal, Subject, TOKEN_SECRET_BYTES, Verb},
    api::ALL_PROJECTS,
    profile::Terms,
    project::Project,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_store::{ControllerStore, Reach};

use crate::access::{Check, Param, Rule};

// Who sent a request and the project it acts in; `project` is `None` when the
// caller selected every project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Caller {
    pub principal: Principal,

    // `None` for root, the owner of the daemon's Unix socket, which may do
    // everything.
    pub subject: Option<Subject>,

    pub project: Option<Project>,

    // What applies in `project`, for the checks that run without the store.
    pub terms: Option<Terms>,

    pub expires_at: Option<UnixMillis>,
}

impl Caller {
    // The owner of the daemon's Unix socket, acting in the default project.
    #[cfg(test)]
    pub(crate) fn root() -> Self {
        use capsid_model::profile::Profile;

        let project = Project::default_project(UnixMillis::from_ms(0));
        Self {
            principal: Principal::Root,
            subject: None,
            terms: Some(project.terms(Profile::unrestricted())),
            project: Some(project),
            expires_at: None,
        }
    }

    pub(crate) fn scope(&self) -> Option<ProjectId> {
        self.project.as_ref().map(|project| project.id)
    }

    // Whether the caller holds `action` on `object` in `project`.
    pub(crate) fn holds(
        &self,
        store: &ControllerStore,
        action: Action,
        object: &Object,
        project: Option<ProjectId>,
        now: UnixMillis,
    ) -> Result<bool> {
        Ok(store.holds(self.subject.as_ref(), action, object, project, now)?)
    }

    // Whether the caller holds `action` on its selected project, or on the
    // cluster when it selected every project.
    pub(crate) fn holds_here(
        &self,
        store: &ControllerStore,
        action: Action,
        now: UnixMillis,
    ) -> Result<bool> {
        self.holds(
            store,
            action,
            &Object::scope(self.scope()),
            self.scope(),
            now,
        )
    }

    pub(crate) fn require(
        &self,
        store: &ControllerStore,
        action: Action,
        object: &Object,
        project: Option<ProjectId>,
        now: UnixMillis,
    ) -> Result<()> {
        if self.holds(store, action, object, project, now)? {
            return Ok(());
        }

        Err(self.denied(action, object))
    }

    pub(crate) fn denied(&self, action: Action, object: &Object) -> Error {
        Error::denied(format!("{} may not {action} on {object}", self.principal))
    }
}

pub(crate) fn secret_digest(secret: &str) -> String {
    ContentDigest::of(secret.as_bytes()).hex().to_owned()
}

pub(crate) fn new_secret() -> Result<String> {
    let mut bytes = [0_u8; TOKEN_SECRET_BYTES];
    aws_lc_rs::rand::fill(&mut bytes).map_err(|_| Error::internal("random source failed"))?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

// The caller a bearer names, acting in the project it selects: by default a
// token's own project, or `default`. A token selects only projects it holds a
// role in, unless it holds one on the cluster.
pub(crate) fn authenticate(
    store: &ControllerStore,
    bearer: Option<&Bearer>,
    selected: Option<&str>,
    now: UnixMillis,
) -> Result<Caller> {
    let (principal, subject, home, expires_at) = match bearer {
        None => (Principal::Root, None, None, None),
        Some(bearer) => {
            let token = store
                .authenticate_token(bearer.id, &secret_digest(&bearer.secret), now)?
                .ok_or_else(Error::unauthenticated)?;
            (
                Principal::Token {
                    id: token.id,
                    name: token.name,
                },
                Some(Subject::Token { id: token.id }),
                token.project,
                Some(token.expires_at),
            )
        }
    };
    let reached = store.reached_projects(subject.as_ref(), now)?;
    let project = match selected {
        Some(ALL_PROJECTS) => {
            if reached.is_some() {
                return Err(Error::denied(format!(
                    "{principal} holds no role on the cluster, so it cannot select every project"
                )));
            }
            None
        }
        Some(target) => {
            let project = store.find_project(target)?;
            if reached
                .as_ref()
                .is_some_and(|reached| !reached.contains(&project.id))
            {
                return Err(Error::denied(format!(
                    "{principal} holds no role in project {}",
                    project.name
                )));
            }
            Some(project)
        }
        None => Some(store.find_project(home.unwrap_or(ProjectId::DEFAULT))?),
    };
    let terms = project
        .as_ref()
        .map(|project| store.project_terms(project.id))
        .transpose()?;
    Ok(Caller {
        principal,
        subject,
        project,
        terms,
        expires_at,
    })
}

// An admitted caller, with the records of a listed kind it may see when it
// holds the route's action on some of them only.
#[derive(Debug, Clone)]
pub(crate) struct Authorized {
    pub caller: Caller,

    pub visible: Option<BTreeSet<String>>,
}

pub(crate) struct Authorize {
    pub bearer: Option<Bearer>,

    pub project: Option<String>,

    pub rule: Rule,

    pub target: Option<String>,

    // A GET of a collection, whose reply can be narrowed to some records.
    pub list: bool,
}

impl Request for Authorize {
    type Reply = Authorized;

    fn run(self, context: Context<'_>) -> Result<Authorized> {
        let store = context.store;
        let now = context.wall;
        let mut caller = authenticate(store, self.bearer.as_ref(), self.project.as_deref(), now)?;
        store.set_scope(caller.scope());
        let mut visible = None;
        if let Rule::Act(check) = &self.rule
            && let Some(project) = purging(&caller, *check)
        {
            return Err(Error::conflict(format!(
                "project {} is being purged",
                project.name
            )));
        }

        match self.rule {
            Rule::Open | Rule::Authenticated => {}
            Rule::Internal => {
                if caller.subject.is_some() {
                    return Err(Error::denied(format!(
                        "{} may not use an internal route",
                        caller.principal
                    )));
                }

                // Guests and the daemon's helpers name records by ID in any
                // project.
                caller.project = None;
                caller.terms = None;
            }
            Rule::Act(check) => match (check.object, &self.target) {
                (Some(param), Some(target)) if !creates(store, check, param, target) => {
                    let resolved = match param {
                        Param::Record(kind) => store.resolve_object(&ObjectTarget {
                            kind,
                            name: Some(target.clone()),
                        })?,
                        Param::Claim => store.resolve_claim(target)?,
                    };
                    caller.require(store, check.action, &resolved.object, resolved.project, now)?;
                }
                _ => {
                    let project = if check.cluster { None } else { caller.scope() };
                    match store.reach(caller.subject.as_ref(), check.action, project, now)? {
                        Reach::Everything => {}
                        Reach::Objects(objects) if self.list && check.object.is_none() => {
                            visible = Some(objects);
                        }
                        Reach::Objects(_) | Reach::Nothing => {
                            return Err(caller.denied(check.action, &Object::scope(project)));
                        }
                    }
                }
            },
        }
        Ok(Authorized { caller, visible })
    }
}

// The caller's project, when it is being purged and the check would write or
// run in it; a purged project only shrinks.
fn purging(caller: &Caller, check: Check) -> Option<&Project> {
    let changes = !check.cluster && matches!(check.action.verb, Verb::Write | Verb::Exec);
    caller
        .project
        .as_ref()
        .filter(|project| changes && project.removal.is_some())
}

// A write that names a record the project does not hold yet, such as `secret
// put` of a new name, creates it: the caller needs the action in the project,
// as on a collection.
fn creates(store: &ControllerStore, check: Check, param: Param, target: &str) -> bool {
    let Param::Record(kind) = param else {
        return false;
    };

    let target = ObjectTarget {
        kind,
        name: Some(target.to_owned()),
    };
    check.action.verb == Verb::Write
        && matches!(
            store.resolve_object(&target),
            Err(StoreError::NotFound { .. })
        )
}

#[cfg(test)]
mod tests;
