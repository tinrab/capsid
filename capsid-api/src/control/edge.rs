use capsid_cluster_registry::placement::edge_tls;
use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    ApiKeyId, LinkId, Name, RequestId, Valid,
    access::{Action, Object, ObjectKind, Verb},
    certificate::{AcmeAccount, AcmeSpec, Certificate},
    edge::{
        self, Access, ApiKey, CreatedKey, KEY_PREFIX, PutRouteRequest, Route, Target, links,
        passes::Address,
    },
    private_network::normalize_path,
    time::UnixMillis,
};
use capsid_store::{ControllerStore, MadeLink, OPEN_ROUTE};

use crate::tokens::{Caller, new_secret, secret_digest};

pub(crate) struct Put {
    pub caller: Caller,

    pub name: Name,

    pub request: PutRouteRequest,
}

impl Request for Put {
    type Reply = Route;

    // A route hands on what its author may do: reading a durable class's
    // objects, or controlling a sandbox. The author needs it on what the route
    // names, or on the project before that exists.
    fn run(self, context: Context<'_>) -> Result<Route> {
        // A route to the API puts the cluster's API on the internet, which only
        // a cluster administrator decides.
        let spec = &self.request.spec;
        if spec.target == Target::Api {
            let write = Action::new(ObjectKind::Cluster, Verb::Write);
            self.caller
                .require(context.store, write, &Object::cluster(), None, context.wall)?;
        }

        let store = &*context.store;
        let handed_on = match &spec.target {
            Target::Durable { durable, .. } => {
                let class = store.find_durable_class(durable.as_str());
                let named = class.map(|class| Some((class.id.to_string(), class.project)));
                Some((Action::new(ObjectKind::Durable, Verb::Read), named))
            }
            Target::Sandbox { sandbox, .. } => {
                let instance = store.find_instance(sandbox.as_str());
                let named = instance.map(|found| Some((found.id.to_string(), found.project)));
                Some((Action::new(ObjectKind::Instance, Verb::Exec), named))
            }
            Target::Screens => Some((Action::new(ObjectKind::Instance, Verb::Exec), Ok(None))),
            Target::Service { .. }
            | Target::Function { .. }
            | Target::Script { .. }
            | Target::Api => None,
        };
        if let Some((action, named)) = handed_on {
            match named.or_else(|error| error.is_not_found().then_some(None).ok_or(error))? {
                Some((id, project)) => {
                    let object = Object {
                        kind: action.kind,
                        id,
                    };
                    self.caller
                        .require(store, action, &object, Some(project), context.wall)?;
                }
                None if !self.caller.holds_here(store, action, context.wall)? => {
                    let here = Object::scope(self.caller.acting());
                    return Err(self.caller.denied(action, &here));
                }
                None => {}
            }
        }

        let spec = Valid::create(self.request.spec)?;
        Ok(context.store.put_route(&self.name, spec, context.wall)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Route>;

    fn run(self, context: Context<'_>) -> Result<Vec<Route>> {
        let mut routes = context.store.list_routes()?;
        for route in &mut routes {
            certified(context.store, route)?;
        }
        Ok(routes)
    }
}

// A project sees the state of its own hosts' certificates, not of others'.
fn certified(store: &ControllerStore, route: &mut Route) -> Result<()> {
    route.certificate = store.get_certificate_state(&route.host)?;
    Ok(())
}

pub(crate) struct Get {
    pub name: String,
}

impl Request for Get {
    type Reply = Route;

    fn run(self, context: Context<'_>) -> Result<Route> {
        let mut route = context.store.find_route(&self.name)?;
        certified(context.store, &mut route)?;
        Ok(route)
    }
}

pub(crate) struct Remove {
    pub name: String,
}

impl Request for Remove {
    type Reply = Route;

    fn run(self, context: Context<'_>) -> Result<Route> {
        Ok(context.store.remove_route(&self.name, context.wall)?)
    }
}

// Makes a ticket for the route at an address, in whatever project it is.
pub(crate) struct Open {
    pub caller: Caller,

    pub address: Address,
}

pub(crate) struct Ticket {
    pub secret: String,

    pub expires_at: UnixMillis,
}

impl Request for Open {
    type Reply = Ticket;

    // A host without a route and a route of someone else's get one answer, so
    // that asking tells nothing about other projects.
    fn run(self, context: Context<'_>) -> Result<Ticket> {
        let Self { caller, address } = self;
        let (store, now) = (context.store, context.wall);
        let path = normalize_path(address.without_query())?;
        let found = store.route_at(&address.host, &path)?;
        let route = match found {
            Some(route) => {
                let project = Object::project(route.project);
                let opens = caller.holds(store, OPEN_ROUTE, &project, Some(route.project), now)?;
                opens.then_some(route)
            }
            None => None,
        }
        .ok_or_else(|| {
            Error::not_found(format!(
                "there is no route that you may open at {}{path}",
                address.host
            ))
        })?;
        if route.spec.access != Access::People {
            return Err(Error::conflict(format!(
                "route {} has {} access; only one for people opens with a link",
                route.name, route.spec.access
            )));
        }

        // The edge's question would fail without the key that signs passes.
        context.keyring.root()?;
        let secret = new_secret()?;
        let digest = secret_digest(&secret);
        let expires_at = store.create_pass(route.project, address, caller.into(), &digest, now)?;
        Ok(Ticket { secret, expires_at })
    }
}

pub(crate) struct CreateLink {
    pub caller: Caller,

    pub target: String,

    pub create: Valid<links::CreateLink>,
}

impl Request for CreateLink {
    type Reply = MadeLink;

    fn run(self, context: Context<'_>) -> Result<MadeLink> {
        let root = context.keyring.root()?;
        let instance = context.store.find_instance(&self.target)?;
        Ok(context.store.create_link(
            &root,
            &instance,
            self.create,
            self.caller.into(),
            context.wall,
        )?)
    }
}

pub(crate) struct ListLinks {
    pub target: String,
}

impl Request for ListLinks {
    type Reply = Vec<links::LiveLink>;

    fn run(self, context: Context<'_>) -> Result<Vec<links::LiveLink>> {
        let instance = context.store.find_instance(&self.target)?;
        Ok(context.store.list_links(instance.id, context.wall)?)
    }
}

pub(crate) struct RemoveLink {
    pub target: String,

    pub id: LinkId,
}

impl Request for RemoveLink {
    type Reply = links::LiveLink;

    fn run(self, context: Context<'_>) -> Result<links::LiveLink> {
        let instance = context.store.find_instance(&self.target)?;
        Ok(context
            .store
            .remove_link(instance.id, self.id, context.wall)?)
    }
}

pub(crate) struct ListKeys;

impl Request for ListKeys {
    type Reply = Vec<ApiKey>;

    fn run(self, context: Context<'_>) -> Result<Vec<ApiKey>> {
        Ok(context.store.list_api_keys()?)
    }
}

pub(crate) struct CreateKey {
    pub request: edge::CreateKeyRequest,
}

impl Request for CreateKey {
    type Reply = CreatedKey;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<CreatedKey> {
        let edge::CreateKeyRequest {
            request_id,
            name,
            grant,
        } = self.request;
        let grant = Valid::create(grant)?.into_inner();
        let secret = format!("{KEY_PREFIX}{}", new_secret()?);
        let key = ApiKey {
            id: ApiKeyId::new(),
            project: context.store.project(),
            name,
            grant,
            created_at: context.wall,
        };
        context
            .store
            .create_api_key(request_id, &key, &secret_digest(&secret))?;
        Ok(CreatedKey { key, secret })
    }
}

pub(crate) struct RemoveKey {
    pub name: String,
}

impl Request for RemoveKey {
    type Reply = ApiKey;

    fn run(self, context: Context<'_>) -> Result<ApiKey> {
        Ok(context.store.remove_api_key(&self.name)?)
    }
}

pub(crate) struct PutAcme {
    pub spec: AcmeSpec,
}

impl Request for PutAcme {
    type Reply = AcmeAccount;

    fn run(self, context: Context<'_>) -> Result<AcmeAccount> {
        let spec = Valid::create(self.spec)?;
        Ok(context
            .store
            .put_acme_account(context.keyring, spec, context.wall)?)
    }
}

pub(crate) struct GetAcme;

impl Request for GetAcme {
    type Reply = AcmeAccount;

    fn run(self, context: Context<'_>) -> Result<AcmeAccount> {
        let edges = edge_tls(context.root, context.store)?;
        context
            .store
            .get_acme_account(context.keyring, &edges)?
            .ok_or_else(|| {
                Error::not_found(
                    "no ACME account is set; set one with `capsid certificate acme put`",
                )
            })
    }
}

pub(crate) struct RemoveAcme;

impl Request for RemoveAcme {
    type Reply = AcmeAccount;

    fn run(self, context: Context<'_>) -> Result<AcmeAccount> {
        Ok(context.store.remove_acme_account()?)
    }
}

pub(crate) struct ListCertificates;

impl Request for ListCertificates {
    type Reply = Vec<Certificate>;

    fn run(self, context: Context<'_>) -> Result<Vec<Certificate>> {
        Ok(context.store.list_certificates()?)
    }
}

pub(crate) struct GetCertificate {
    pub host: String,
}

impl Request for GetCertificate {
    type Reply = Certificate;

    fn run(self, context: Context<'_>) -> Result<Certificate> {
        Ok(context.store.find_certificate(&self.host)?)
    }
}
