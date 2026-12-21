use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    OidcId, ProjectId, SessionId,
    access::Bearer,
    edge::{Access, passes::Address},
    oauth::{Approved, Authorization, Client, Grant},
    oidc::Provider,
    private_network::normalize_path,
    time::UnixMillis,
};
use capsid_oidc::Person;
use capsid_store::{ControllerStore, PendingSignIn, Refreshed, Rotation, SignInKey, SignInStep};
use zeroize::Zeroizing;

use crate::{
    control::{
        edge::{self, Ticket},
        sign_in::{self, Granted, Opened},
    },
    tokens,
};

// The providers a person may sign in through in a browser: the cluster's,
// and those of the project the resource names.
pub(crate) struct Providers {
    pub project: Option<ProjectId>,
}

impl Request for Providers {
    type Reply = Vec<Provider>;

    fn run(self, context: Context<'_>) -> Result<Vec<Provider>> {
        Ok(context.store.browser_providers(self.project)?)
    }
}

// The project a resource names by its path or ID.
pub(crate) struct ResourceProject {
    pub name: String,
}

impl Request for ResourceProject {
    type Reply = ProjectId;

    fn run(self, context: Context<'_>) -> Result<ProjectId> {
        Ok(context.store.find_project(self.name.as_str())?.id)
    }
}

// One of those providers, with its client secret.
pub(crate) struct Upstream {
    pub project: Option<ProjectId>,

    pub provider: OidcId,
}

impl Request for Upstream {
    type Reply = sign_in::Found;

    fn run(self, context: Context<'_>) -> Result<sign_in::Found> {
        let store = context.store;
        let provider = store
            .browser_providers(self.project)?
            .into_iter()
            .find(|provider| provider.id == self.provider)
            .ok_or_else(|| Error::not_found("no such provider takes sign-in in a browser here"))?;
        let (provider, secret) =
            store.sign_in_provider(context.keyring, provider.project, &provider.id.to_string())?;
        let secret = secret
            .map(|secret| String::from_utf8(secret.expose().to_vec()).map(Zeroizing::new))
            .transpose()
            .map_err(|error| {
                Error::internal("an OIDC provider's client secret is not text").with_source(error)
            })?;
        Ok(sign_in::Found { provider, secret })
    }
}

pub(crate) struct Begin {
    pub id: String,

    pub authorization: Authorization,
}

impl Request for Begin {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        Ok(context
            .store
            .open_authorization(&self.id, &self.authorization, context.wall)?)
    }
}

pub(crate) struct Find {
    pub key: SignInKey,

    pub digest: String,
}

impl Request for Find {
    type Reply = Option<PendingSignIn>;

    fn run(self, context: Context<'_>) -> Result<Option<PendingSignIn>> {
        Ok(context
            .store
            .find_authorization(self.key, &self.digest, context.wall)?)
    }
}

pub(crate) struct Update {
    pub pending: PendingSignIn,

    pub state_sha256: Option<String>,

    pub code_sha256: Option<String>,
}

impl Request for Update {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        let step = SignInStep {
            state_sha256: self.state_sha256.as_deref(),
            code_sha256: self.code_sha256.as_deref(),
        };
        Ok(context.store.update_authorization(&self.pending, &step)?)
    }
}

pub(crate) struct Remove {
    pub id: String,
}

impl Request for Remove {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        Ok(context.store.remove_authorization(&self.id)?)
    }
}

// The sign-in a code belongs to, which the code ends.
pub(crate) struct RedeemCode {
    pub code_sha256: String,
}

impl Request for RedeemCode {
    type Reply = Option<Authorization>;

    fn run(self, context: Context<'_>) -> Result<Option<Authorization>> {
        Ok(context.store.redeem_code(&self.code_sha256, context.wall)?)
    }
}

// Whether the person the provider vouched for holds a role, themselves or
// through a group, before they are asked to allow a client.
pub(crate) struct Approve {
    pub provider: Provider,

    pub person: Person,
}

impl Request for Approve {
    type Reply = Approved;

    fn run(self, context: Context<'_>) -> Result<Approved> {
        let Self { provider, person } = self;
        sign_in::require_a_role(context.store, &provider, &person, context.wall)?;
        Ok(Approved {
            provider: provider.id,
            name: person.name,
            groups: person.groups,
        })
    }
}

// Opens the session of a code the client redeemed; the person must still
// hold a role.
pub(crate) struct Redeem {
    pub authorization: Authorization,

    pub granted: Option<Granted>,
}

impl Request for Redeem {
    type Reply = Opened;

    fn run(self, context: Context<'_>) -> Result<Opened> {
        open(
            context.store,
            self.authorization,
            self.granted,
            context.wall,
        )
    }
}

// Opens the session of the person a sign-in approved.
fn open(
    store: &mut ControllerStore,
    authorization: Authorization,
    granted: Option<Granted>,
    now: UnixMillis,
) -> Result<Opened> {
    let approved = authorization
        .person
        .ok_or_else(|| Error::invalid("the sign-in has no person yet"))?;
    let provider = store
        .browser_providers(authorization.project)?
        .into_iter()
        .find(|provider| provider.id == approved.provider)
        .ok_or_else(|| Error::denied("the provider no longer takes sign-in in a browser"))?;
    let person = Person {
        name: approved.name,
        groups: approved.groups,
    };
    sign_in::open(store, &provider, person, authorization.peer, granted, now)
}

// Whether `url` is on a route for people, which the edge client may send a
// browser back to.
pub(crate) struct PeopleRoute {
    pub url: String,
}

impl Request for PeopleRoute {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        let missing = || Error::not_found(format!("{} is not on a route for people", self.url));
        if !self.url.starts_with("https://") {
            return Err(missing());
        }

        let address: Address = self.url.parse()?;
        let path = normalize_path(address.without_query())?;
        match context.store.route_at(&address.host, &path)? {
            Some(route) if route.spec.access == Access::People => Ok(()),
            _ => Err(missing()),
        }
    }
}

// Opens a session for the person the edge client's sign-in approved, and a
// ticket to the page on a route for people that they asked for.
pub(crate) struct EnterRoute {
    pub authorization: Authorization,
}

impl Request for EnterRoute {
    type Reply = Ticket;

    fn run(self, context: Context<'_>) -> Result<Ticket> {
        let now = context.wall;
        let address: Address = self.authorization.redirect_uri.parse()?;
        let opened = open(context.store, self.authorization, None, now)?;
        let bearer = Bearer::parse(&opened.bearer)?;
        let caller = tokens::authenticate(context.store, Some(&bearer), None, None, now)?;
        edge::Open { caller, address }.run(context)
    }
}

pub(crate) struct Refresh {
    pub refresh_sha256: String,

    pub client: String,

    pub secret_sha256: String,

    pub next_sha256: String,

    pub access_expires_at: UnixMillis,
}

impl Request for Refresh {
    type Reply = Refreshed;

    fn run(self, context: Context<'_>) -> Result<Refreshed> {
        let rotation = Rotation {
            client: &self.client,
            secret_sha256: &self.secret_sha256,
            refresh_sha256: &self.next_sha256,
            access_expires_at: self.access_expires_at,
        };
        Ok(context
            .store
            .refresh_session(&self.refresh_sha256, rotation, context.wall)?)
    }
}

// Ends the session a refresh token belongs to; an unknown token ends nothing.
pub(crate) struct RevokeRefresh {
    pub refresh_sha256: String,
}

impl Request for RevokeRefresh {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        let store = context.store;
        if let Some(session) = store.refresh_token_session(&self.refresh_sha256)? {
            store.revoke_session(session, context.wall)?;
        }
        Ok(())
    }
}

// Ends the session of an access token.
pub(crate) struct RevokeSession {
    pub id: SessionId,

    pub secret_sha256: String,
}

impl Request for RevokeSession {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        let store = context.store;
        let now = context.wall;
        if store
            .authenticate_session(self.id, &self.secret_sha256, now)?
            .is_some()
        {
            store.revoke_session(self.id, now)?;
        }
        Ok(())
    }
}

pub(crate) struct Register {
    pub client: Client,
}

impl Request for Register {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        Ok(context.store.register_client(&self.client, context.wall)?)
    }
}

pub(crate) struct Registered {
    pub id: String,
}

impl Request for Registered {
    type Reply = Option<Client>;

    fn run(self, context: Context<'_>) -> Result<Option<Client>> {
        Ok(context.store.registered_client(&self.id, context.wall)?)
    }
}

// What a session of a grant records, and its first refresh token.
pub(crate) fn granted(authorization: &Authorization, refresh_sha256: String) -> Granted {
    Granted {
        grant: Grant {
            client: authorization.client.id.clone(),
            client_name: authorization.client.name.clone(),
            resource: authorization.resource.clone(),
        },
        refresh_sha256,
    }
}
