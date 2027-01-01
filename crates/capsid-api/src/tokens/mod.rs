use std::collections::BTreeSet;

use capsid_cluster::project_api::ApiCaller;
use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_host::secret::random_hex;
use capsid_model::{
    InstanceId, ProjectId, ScriptId, SessionId, WorkloadId,
    access::{
        Action, Bearer, Object, ObjectKind, ObjectTarget, Principal, Subject, TOKEN_SECRET_BYTES,
        Verb,
    },
    api::ALL_PROJECTS,
    oauth,
    oidc::Session,
    profile::Terms,
    project::Project,
    script::ScriptState,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_store::{ControllerStore, Holder, Opener, Reach, Requester, Scope};

use crate::access::{Check, Param, Rule};

// Who sent a request and the project it acts in; `project` is `None` when the
// caller selected every project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Caller {
    pub principal: Principal,

    // `None` for root, the owner of the daemon's Unix socket, which may do
    // everything.
    pub subject: Option<Subject>,

    // The groups a person signed in with; a role any of them holds counts.
    pub groups: Vec<Subject>,

    // The project of the caller's token: it sees that project and those below,
    // and nothing above. `None` for root and tokens of the cluster.
    pub home: Option<ProjectId>,

    pub scope: Scope,

    pub project: Option<Project>,

    // What applies in `project`, for the checks that run without the store.
    pub terms: Option<Terms>,

    pub expires_at: Option<UnixMillis>,
}

impl From<Caller> for Opener {
    fn from(caller: Caller) -> Self {
        Self {
            principal: caller.principal,
            subject: caller.subject,
            groups: caller.groups,
            expires_at: caller.expires_at,
        }
    }
}

impl Caller {
    // The project the request acts in, or `None` when it selected every project.
    pub(crate) fn acting(&self) -> Option<ProjectId> {
        self.project.as_ref().map(|project| project.id)
    }

    pub(crate) fn holder(&self) -> Option<Holder<'_>> {
        self.subject.as_ref().map(|subject| Holder {
            subject,
            groups: &self.groups,
        })
    }

    pub(crate) fn requester(&self) -> Requester {
        Requester {
            scope: self.scope,
            home: self.home,
            actor: Some(self.principal.clone()),
        }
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
        Ok(store.holds(self.holder(), action, object, project, now)?)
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
            &Object::scope(self.acting()),
            self.acting(),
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
    Ok(random_hex(TOKEN_SECRET_BYTES)?)
}

// The caller a bearer names, acting in the project it selects: by default a
// token's own project, or `default`. A token selects only projects it holds a
// role in or below, unless it holds one on the cluster. A token of a project
// names projects by path from its own and selects its subtree with `*`.
// A session that a person granted an OAuth client works only at the origin
// of the resource it was granted for, when the request came through an edge.
pub(crate) fn authenticate(
    store: &mut ControllerStore,
    bearer: Option<&Bearer>,
    selected: Option<&str>,
    origin: Option<&str>,
    now: UnixMillis,
) -> Result<Caller> {
    let identity = match bearer {
        None => Identity {
            principal: Principal::Root,
            subject: None,
            groups: Vec::new(),
            home: None,
            expires_at: None,
        },
        Some(Bearer::Token { id, secret }) => {
            let token = store
                .authenticate_token(*id, &secret_digest(secret), now)?
                .ok_or_else(Error::invalid_token)?;
            Identity {
                principal: Principal::Token {
                    id: token.id,
                    name: token.name.to_string(),
                },
                subject: Some(Subject::Token { id: token.id }),
                groups: Vec::new(),
                home: token.project,
                expires_at: Some(token.expires_at),
            }
        }
        Some(Bearer::Session { id, secret }) => {
            let session = store
                .authenticate_session(*id, &secret_digest(secret), now)?
                .filter(|session| granted_at(session, origin))
                .ok_or_else(Error::invalid_token)?;
            session_identity(session)
        }
    };
    select(store, identity, selected, now)
}

// The caller a script's forwarded request acts as: the script, at home in its
// own project.
pub(crate) fn authenticate_script(
    store: &mut ControllerStore,
    script: ScriptId,
    selected: Option<&str>,
    now: UnixMillis,
) -> Result<Caller> {
    store.set_scope(Scope::All);
    let script = store.find_script(script)?;
    if script.state == ScriptState::Removed {
        return Err(Error::invalid_token());
    }

    let identity = Identity {
        principal: Principal::Script {
            id: script.id,
            name: script.name.to_string(),
        },
        subject: Some(Subject::Script { id: script.id }),
        groups: Vec::new(),
        home: Some(script.project),
        expires_at: None,
    };
    select(store, identity, selected, now)
}

// The caller a sandbox's forwarded request acts as: its workload, at home in
// the workload's project, while the workload is one that may hold roles.
pub(crate) fn authenticate_workload(
    store: &mut ControllerStore,
    workload: WorkloadId,
    instance: InstanceId,
    selected: Option<&str>,
    now: UnixMillis,
) -> Result<Caller> {
    store.set_scope(Scope::All);
    let found = store.find_instance(instance)?;
    if store.acting_workload(&found)?.id != workload {
        return Err(Error::invalid_token());
    }

    let identity = Identity {
        principal: Principal::Guest {
            instance,
            name: found.spec.name.to_string(),
            workload: Some(workload),
        },
        subject: Some(Subject::Workload { id: workload }),
        groups: Vec::new(),
        home: Some(found.project),
        expires_at: None,
    };
    select(store, identity, selected, now)
}

// A session of the SSH gateway: the caller that the certificate signs in,
// and the sandbox the login names. A certificate of a project's SSH
// authority acts as one of its principals, in the authority's project; one
// of the sign-in authority acts as the person whose session its key ID
// names, in the project the login names before a `/`, or at home.
pub(crate) struct AuthorizeSsh {
    // The certificate's signing key, as an OpenSSH public key line.
    pub signing_key: String,

    pub principals: Vec<String>,

    pub key_id: String,

    pub login: String,
}

#[derive(Debug, Clone)]
pub(crate) struct SshSession {
    pub caller: Caller,

    pub instance: String,
}

const EXEC: Action = Action::new(ObjectKind::Instance, Verb::Exec);

impl Request for AuthorizeSsh {
    type Reply = SshSession;

    fn run(self, context: Context<'_>) -> Result<SshSession> {
        let store = context.store;
        let now = context.wall;
        store.set_scope(Scope::All);
        if store.is_sign_in_ssh_key(&self.signing_key)? {
            return self.person(store, now);
        }

        let authority = store
            .get_ssh_authority(&self.signing_key, now)?
            .ok_or_else(|| {
                Error::unauthenticated("no SSH authority of the cluster signed the certificate")
            })?;
        for principal in &self.principals {
            let identity = Identity {
                principal: Principal::Ssh {
                    authority: authority.id,
                    name: authority.name.to_string(),
                    principal: principal.clone(),
                },
                subject: Some(Subject::Ssh {
                    authority: authority.id,
                    principal: principal.clone(),
                }),
                groups: Vec::new(),
                home: Some(authority.project),
                expires_at: None,
            };
            let caller = select(store, identity, None, now)?;
            if let Some(session) = admit(store, caller, &self.login, now)? {
                return Ok(session);
            }
        }

        Err(Error::denied(format!(
            "no principal of the certificate ({}) of {} may {EXEC} on instance {}",
            self.principals.join(", "),
            authority.name,
            self.login
        )))
    }
}

impl AuthorizeSsh {
    fn person(self, store: &mut ControllerStore, now: UnixMillis) -> Result<SshSession> {
        let session = self
            .key_id
            .parse::<SessionId>()
            .ok()
            .map(|id| store.live_session(id, now))
            .transpose()?
            .flatten()
            .filter(|session| self.principals.contains(&session.person))
            .ok_or_else(|| {
                Error::unauthenticated(
                    "the certificate's session has ended; run `capsid login` and `capsid ssh setup`",
                )
            })?;
        let (project, sandbox) = match self.login.rsplit_once('/') {
            Some((project, sandbox)) => (Some(project), sandbox),
            None => (None, self.login.as_str()),
        };
        let caller = select(store, session_identity(session), project, now)?;
        let principal = caller.principal.clone();
        admit(store, caller, sandbox, now)?.ok_or_else(|| {
            Error::denied(format!("{principal} may not {EXEC} on instance {sandbox}"))
        })
    }
}

// The session of `caller` in `sandbox`, when it may run commands there.
fn admit(
    store: &mut ControllerStore,
    caller: Caller,
    sandbox: &str,
    now: UnixMillis,
) -> Result<Option<SshSession>> {
    if let Some(project) = caller
        .project
        .as_ref()
        .filter(|project| project.removal.is_some())
    {
        return Err(Error::conflict(format!(
            "project {} is being purged",
            project.name
        )));
    }

    store.set_scope(caller.scope);
    let resolved = store.resolve_object(&ObjectTarget {
        kind: ObjectKind::Instance,
        name: Some(sandbox.to_owned()),
    })?;
    if !caller.holds(store, EXEC, &resolved.object, resolved.project, now)? {
        return Ok(None);
    }

    Ok(Some(SshSession {
        caller,
        instance: resolved.object.id,
    }))
}

// The caller of a session the API just opened.
pub(crate) fn session_caller(
    store: &mut ControllerStore,
    session: Session,
    now: UnixMillis,
) -> Result<Caller> {
    select(store, session_identity(session), None, now)
}

// Who made a link, acting in the link's project and no other.
pub(crate) fn opener_caller(
    store: &mut ControllerStore,
    opener: Opener,
    project: ProjectId,
    now: UnixMillis,
) -> Result<Caller> {
    let identity = Identity {
        principal: opener.principal,
        subject: opener.subject,
        groups: opener.groups,
        home: Some(project),
        expires_at: opener.expires_at,
    };
    select(store, identity, None, now)
}

// A session of a grant works only at the origin of the API it was granted for.
fn granted_at(session: &Session, origin: Option<&str>) -> bool {
    match (&session.grant, origin) {
        (Some(grant), Some(origin)) => oauth::serves(origin, &grant.resource),
        _ => true,
    }
}

// A person signed in through a provider, at home in the provider's project.
fn session_identity(session: Session) -> Identity {
    let groups = session
        .groups
        .into_iter()
        .map(|name| Subject::Group {
            provider: session.provider,
            name,
        })
        .collect();
    Identity {
        principal: Principal::Person {
            provider: session.provider,
            provider_name: session.provider_name,
            name: session.person.clone(),
            session: session.id,
        },
        subject: Some(Subject::Person {
            provider: session.provider,
            name: session.person,
        }),
        groups,
        home: session.project,
        expires_at: Some(session.expires_at),
    }
}

// Who a request comes from, before it selects a project.
struct Identity {
    principal: Principal,

    subject: Option<Subject>,

    groups: Vec<Subject>,

    home: Option<ProjectId>,

    expires_at: Option<UnixMillis>,
}

fn select(
    store: &mut ControllerStore,
    identity: Identity,
    selected: Option<&str>,
    now: UnixMillis,
) -> Result<Caller> {
    let Identity {
        principal,
        subject,
        groups,
        home,
        expires_at,
    } = identity;
    let holder = subject.as_ref().map(|subject| Holder {
        subject,
        groups: &groups,
    });
    store.set_home(home);
    let reaches = |project: &Project| -> Result<()> {
        if store.reaches_project(holder, project.id, now)? {
            return Ok(());
        }

        Err(Error::denied(format!(
            "{principal} holds no role in project {}",
            project.path
        )))
    };
    let (scope, project) = match (selected, home) {
        (Some(ALL_PROJECTS), Some(home)) => {
            let project = store.find_project(home)?;
            reaches(&project)?;
            (Scope::Subtree(home), Some(project))
        }
        (Some(ALL_PROJECTS), None) => {
            if store.reached_projects(holder, now)?.is_some() {
                return Err(Error::denied(format!(
                    "{principal} holds no role on the cluster, so it cannot select every project"
                )));
            }
            (Scope::All, None)
        }
        (Some(target), _) => {
            let project = store.find_project(target)?;
            reaches(&project)?;
            (Scope::Project(project.id), Some(project))
        }
        (None, home) => {
            let project = store.find_project(home.unwrap_or(ProjectId::DEFAULT))?;
            (Scope::Project(project.id), Some(project))
        }
    };
    let terms = project
        .as_ref()
        .map(|project| store.project_terms(project.id))
        .transpose()?;
    Ok(Caller {
        principal,
        subject,
        groups,
        home,
        scope,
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

    // The script or the workload a forwarded request acts as, in place of a
    // bearer.
    pub forwarded: Option<ApiCaller>,

    pub project: Option<String>,

    pub rule: Rule,

    pub target: Option<String>,

    // Where the client reached the API through an edge.
    pub origin: Option<String>,

    // A GET of a collection, whose reply can be narrowed to some records.
    pub list: bool,
}

impl Request for Authorize {
    type Reply = Authorized;

    fn run(self, context: Context<'_>) -> Result<Authorized> {
        let store = context.store;
        let now = context.wall;
        let selected = self.project.as_deref();
        let mut caller = match self.forwarded {
            Some(ApiCaller::Script(script)) => authenticate_script(store, script, selected, now)?,
            Some(ApiCaller::Workload { workload, instance }) => {
                authenticate_workload(store, workload, instance, selected, now)?
            }
            None => authenticate(
                store,
                self.bearer.as_ref(),
                selected,
                self.origin.as_deref(),
                now,
            )?,
        };
        store.set_scope(caller.scope);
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
                caller.scope = Scope::All;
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
                        Param::Call => {
                            require_call(store, &caller, check.action, target, now)?;
                            return Ok(Authorized { caller, visible });
                        }
                        Param::Callable => store.resolve_callable(target)?,
                        Param::Forkable => store.resolve_forkable(target)?,
                        Param::CustomObject => store.resolve_custom_object(target)?,
                        Param::KindObjects => store.resolve_object(&ObjectTarget {
                            kind: ObjectKind::Kind,
                            name: Some(target.clone()),
                        })?,
                    };
                    caller.require(store, check.action, &resolved.object, resolved.project, now)?;
                }
                _ => {
                    let project = if check.cluster { None } else { caller.acting() };
                    match store.reach(caller.holder(), check.action, project, now)? {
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

// A call needs the action on its function, or `function.act` from the caller
// that sent it.
fn require_call(
    store: &ControllerStore,
    caller: &Caller,
    action: Action,
    target: &str,
    now: UnixMillis,
) -> Result<()> {
    let (resolved, call) = store.resolve_call(target)?;
    let (object, project) = (&resolved.object, resolved.project);
    let act = Action::new(ObjectKind::Function, Verb::Act);
    if call.caller.as_ref() == Some(&caller.principal)
        && caller.holds(store, act, object, project, now)?
    {
        return Ok(());
    }

    caller.require(store, action, object, project, now)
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
            Err(ref error) if error.is_not_found()
        )
}

#[cfg(test)]
mod tests;
