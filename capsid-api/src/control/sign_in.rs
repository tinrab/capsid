use std::iter;

use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_host::secret::{Keyring, Value};
use capsid_model::{
    ProjectId, SessionId,
    access::{Action, Bearer, Object, ObjectKind, Principal, Subject, Verb},
    activity::Entry,
    api::route,
    ca::Signed,
    oauth::{ACCESS_TTL_MS, Grant},
    oidc::{CURRENT_SESSION, Provider, Session, SignInRequest, SshCertificateRequest},
    time::UnixMillis,
};
use capsid_oidc::Person;
use capsid_store::ControllerStore;
use zeroize::Zeroizing;

use crate::tokens::{Caller, new_secret, secret_digest};

const READ: Action = Action::new(ObjectKind::Session, Verb::Read);

const WRITE: Action = Action::new(ObjectKind::Session, Verb::Write);

// The provider a sign-in names, with its client secret.
pub(crate) struct Find {
    pub request: SignInRequest,
}

pub(crate) struct Found {
    pub provider: Provider,

    pub secret: Option<Zeroizing<String>>,
}

impl Request for Find {
    type Reply = Found;

    fn run(self, context: Context<'_>) -> Result<Found> {
        let store = context.store;
        let project = self
            .request
            .project
            .as_deref()
            .map(|path| store.find_project(path))
            .transpose()?
            .map(|project| project.id);
        found(store, context.keyring, project, &self.request.provider)
    }
}

// A provider by its name or ID, with its client secret, which the store keeps
// as bytes.
pub(crate) fn found(
    store: &ControllerStore,
    keyring: &Keyring,
    project: Option<ProjectId>,
    name: &str,
) -> Result<Found> {
    let (provider, secret) = store.find_sign_in_provider(keyring, project, name)?;
    Ok(Found {
        provider,
        secret: secret.map(text).transpose()?,
    })
}

fn text(secret: Value) -> Result<Zeroizing<String>> {
    String::from_utf8(secret.expose().to_vec())
        .map(Zeroizing::new)
        .map_err(|error| {
            Error::internal("an OIDC provider's client secret is not text").with_source(error)
        })
}

// Opens a session for a person the provider vouched for, once they hold a
// role themselves or through a group.
pub(crate) struct Open {
    pub provider: Provider,

    pub person: Person,

    pub peer: Option<String>,
}

pub(crate) struct Opened {
    pub session: Session,

    pub bearer: String,
}

impl Request for Open {
    type Reply = Opened;

    fn run(self, context: Context<'_>) -> Result<Opened> {
        let Self {
            provider,
            person,
            peer,
        } = self;
        open(context.store, &provider, person, peer, None, context.wall)
    }
}

// A client's grant, which a session of an OAuth client records, with the
// digest of its first refresh token.
pub(crate) struct Granted {
    pub grant: Grant,

    pub refresh_sha256: String,
}

pub(crate) fn require_a_role(
    store: &ControllerStore,
    provider: &Provider,
    person: &Person,
    now: UnixMillis,
) -> Result<()> {
    let subject = Subject::Person {
        provider: provider.id,
        name: person.name.clone(),
    };
    let groups = person
        .groups
        .iter()
        .map(|name| Subject::Group {
            provider: provider.id,
            name: name.clone(),
        })
        .collect::<Vec<_>>();
    if !holds_a_role(store, iter::once(&subject).chain(&groups), now)? {
        return Err(Error::denied(format!(
            "{} holds no role through {}",
            person.name, provider.name
        )));
    }
    Ok(())
}

// Opens a session for a person who holds a role; a session of a grant has
// an access token that lasts an hour, and a refresh token for the next.
pub(crate) fn open(
    store: &mut ControllerStore,
    provider: &Provider,
    person: Person,
    peer: Option<String>,
    granted: Option<Granted>,
    now: UnixMillis,
) -> Result<Opened> {
    require_a_role(store, provider, &person, now)?;
    let expires_at = now.after(provider.session_ttl_ms);
    let (grant, refresh) = granted
        .map(|granted| (granted.grant, granted.refresh_sha256))
        .unzip();
    let session = Session {
        id: SessionId::new(),
        provider: provider.id,
        provider_name: provider.name.to_string(),
        project: provider.project,
        person: person.name,
        groups: person.groups,
        created_at: now,
        expires_at,
        revoked_at: None,
        peer,
        access_expires_at: grant
            .is_some()
            .then(|| now.after(ACCESS_TTL_MS).min(expires_at)),
        grant,
    };
    let secret = new_secret()?;
    store.open_session(&session, &secret_digest(&secret), refresh.as_deref())?;
    store.record_activity(&entry(&session))?;
    let bearer = Bearer::Session {
        id: session.id,
        secret,
    }
    .encode();
    Ok(Opened { session, bearer })
}

fn holds_a_role<'a>(
    store: &ControllerStore,
    subjects: impl IntoIterator<Item = &'a Subject>,
    now: UnixMillis,
) -> Result<bool> {
    for subject in subjects {
        if !store.list_relationships_of(subject, now)?.is_empty() {
            return Ok(true);
        }
    }
    Ok(false)
}

// A sign-in has no caller until it ends, so the activity log records it here,
// under the person it signed in.
fn entry(session: &Session) -> Entry {
    Entry {
        sequence: 0,
        at: session.created_at,
        principal: Principal::Person {
            provider: session.provider,
            provider_name: session.provider_name.clone(),
            name: session.person.clone(),
            session: session.id,
        },
        project: session.project,
        project_name: None,
        method: "POST".to_owned(),
        route: route::SIGN_IN.to_owned(),
        path: route::SIGN_IN.to_owned(),
        request_id: None,
        status: 200,
        category: None,
        peer: session.peer.clone(),
    }
}

// Everyone's sessions where the caller holds `session.read`; otherwise a
// person's own.
pub(crate) struct List {
    pub caller: Caller,
}

impl Request for List {
    type Reply = Vec<Session>;

    fn run(self, context: Context<'_>) -> Result<Vec<Session>> {
        let Self { caller } = self;
        let store = context.store;
        if caller.holds_here(store, READ, context.wall)? {
            return Ok(store.list_sessions()?);
        }

        match &caller.principal {
            Principal::Person { provider, name, .. } => Ok(store.person_sessions(*provider, name)?),
            _ => Err(caller.denied(READ, &Object::scope(caller.acting()))),
        }
    }
}

// Ends a session: the caller's own, by its ID or as `current`, or another
// where the caller holds `session.write`.
pub(crate) struct Revoke {
    pub caller: Caller,

    pub target: String,
}

impl Request for Revoke {
    type Reply = Session;

    fn run(self, context: Context<'_>) -> Result<Session> {
        let Self { caller, target } = self;
        let store = context.store;
        let now = context.wall;
        let id = match (target.as_str(), &caller.principal) {
            (CURRENT_SESSION, Principal::Person { session, .. }) => *session,
            (CURRENT_SESSION, _) => {
                return Err(Error::invalid(format!(
                    "{} has no session of its own",
                    caller.principal
                )));
            }
            (id, _) => id.parse::<SessionId>()?,
        };
        let session = store.find_session(id)?;
        let own = matches!(
            &caller.principal,
            Principal::Person { provider, name, .. }
                if *provider == session.provider && *name == session.person
        );
        if !own {
            caller.require(
                store,
                WRITE,
                &Object::scope(session.project),
                session.project,
                now,
            )?;
        }

        Ok(store.revoke_session(id, now)?)
    }
}

// An SSH certificate for the caller's own session, which the gateway takes
// as the person until the session ends.
pub(crate) struct Certify {
    pub caller: Caller,

    pub request: SshCertificateRequest,
}

impl Request for Certify {
    type Reply = Signed;

    fn run(self, context: Context<'_>) -> Result<Signed> {
        let Principal::Person { session, .. } = &self.caller.principal else {
            return Err(Error::invalid(format!(
                "{} has no session to certify; only a person who signed in has one",
                self.caller.principal
            )));
        };
        let store = context.store;
        let session = store
            .live_session(*session, context.wall)?
            .ok_or_else(Error::invalid_token)?;
        Ok(store.sign_session_ssh_certificate(
            context.keyring,
            &session,
            &self.request.public_key,
            context.wall,
        )?)
    }
}
