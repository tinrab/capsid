use std::iter;

use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    SessionId,
    access::{Bearer, Principal, Subject},
    activity::Entry,
    api::route,
    oidc::{Provider, Session, SignInRequest},
    time::UnixMillis,
};
use capsid_oidc::Person;
use capsid_store::ControllerStore;
use zeroize::Zeroizing;

use crate::tokens::{new_secret, secret_digest};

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
        let (provider, secret) =
            store.sign_in_provider(context.keyring, project, &self.request.provider)?;
        let secret = secret
            .map(|secret| String::from_utf8(secret.expose().to_vec()).map(Zeroizing::new))
            .transpose()
            .map_err(|error| {
                Error::internal("an OIDC provider's client secret is not text").with_source(error)
            })?;
        Ok(Found { provider, secret })
    }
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
        let store = context.store;
        let now = context.wall;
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

        let session = Session {
            id: SessionId::new(),
            provider: provider.id,
            provider_name: provider.name.to_string(),
            project: provider.project,
            person: person.name,
            groups: person.groups,
            created_at: now,
            expires_at: now.after(provider.session_ttl_ms),
            revoked_at: None,
            peer,
        };
        let secret = new_secret()?;
        store.open_session(&session, &secret_digest(&secret))?;
        store.record_activity(&entry(&session))?;
        let bearer = Bearer::Session {
            id: session.id,
            secret,
        }
        .encode();
        Ok(Opened { session, bearer })
    }
}

fn holds_a_role<'a>(
    store: &ControllerStore,
    subjects: impl IntoIterator<Item = &'a Subject>,
    now: UnixMillis,
) -> Result<bool> {
    for subject in subjects {
        if !store.relationships_of(subject, now)?.is_empty() {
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
