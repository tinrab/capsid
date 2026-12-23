use std::{
    collections::{BTreeSet, HashMap},
    future,
    sync::Arc,
};

use axum::{
    Router, body,
    extract::{ConnectInfo, FromRequestParts, MatchedPath, RawPathParams, Request},
    http::{HeaderMap, Method, StatusCode, header, request::Parts},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::MethodRouter,
};
use capsid_cluster::project_api::ApiCaller;
use capsid_core::units::{MIB, bytes_usize};
use capsid_error::{Error, Result};
use capsid_host::net::{self, read_body};
use capsid_model::{
    access::{Action, Bearer, ObjectKind, Verb},
    api::PROJECT_HEADER,
};

use crate::{
    ApiState, PeerSocket, oauth,
    tokens::{Authorize, Authorized, Caller},
};

// How a request reached the daemon: the owner of the Unix socket is root,
// the network listener admits only tokens, and a sandbox's request forwarded
// by its worker acts as the script or the workload that the request's
// extensions name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transport {
    Unix,

    Network,

    Forwarded,
}

// How a route's action is chosen from its method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    // `read` for GET, `write` otherwise.
    Plain,

    // Application output, which often carries secrets.
    Output,

    // Interactive access into a guest, whatever the method: exec, files,
    // and forwarded TCP opened with an upgraded GET.
    Exec,

    // A command the record's manifest declares, and its outcome.
    Act,
}

// The record a route's `{target}` or `{name}` parameter names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Param {
    Record(ObjectKind),

    // A pool claim, reached through its pool.
    Claim,

    // A function call, reached through its function.
    Call,

    // A function of the project, or one that a project above shares with it.
    Callable,

    // A checkpoint of the project, or one that a project above shares with it.
    Forkable,

    // An object of a kind, named `KIND/NAME`, checked on its kind when the
    // write creates it.
    CustomObject,

    // A kind's objects, reached through the kind the project may use.
    KindObjects,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Check {
    pub action: Action,

    // Checked on the cluster, whatever project the request selects.
    pub cluster: bool,

    // Served only by the leading controller.
    pub leader: bool,

    pub object: Option<Param>,
}

// What a request needs, from its route's access and its method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rule {
    Open,

    // Daemons on this host only; never served on the network.
    Internal,

    // Any caller with a credential; the handler decides what it shows.
    Authenticated,

    Act(Check),
}

// The action a route needs on a kind of object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Entry {
    kind: ObjectKind,

    class: Class,

    object: Option<Param>,

    cluster: bool,

    leader: bool,
}

const fn on(kind: ObjectKind, object: Option<Param>) -> Entry {
    Entry {
        kind,
        class: Class::Plain,
        object,
        cluster: false,
        leader: false,
    }
}

pub(crate) const fn record(kind: ObjectKind) -> Entry {
    on(kind, Some(Param::Record(kind)))
}

pub(crate) const fn collection(kind: ObjectKind) -> Entry {
    on(kind, None)
}

// A route checked on the cluster, whatever project the request selects.
pub(crate) const fn on_cluster(kind: ObjectKind) -> Entry {
    Entry {
        cluster: true,
        ..collection(kind)
    }
}

pub(crate) const CLUSTER_WIDE: Entry = on_cluster(ObjectKind::Cluster);

// A pool claim, checked on its pool.
pub(crate) const fn pool_claim() -> Entry {
    on(ObjectKind::Pool, Some(Param::Claim))
}

// A function to call. One that a project above shares is checked on the project
// that the request acts in.
pub(crate) const fn callable_function() -> Entry {
    on(ObjectKind::Function, Some(Param::Callable))
}

// A checkpoint to fork. One that a project above shares is checked on the
// project that the request acts in, unless the caller can see its own.
pub(crate) const fn forkable_checkpoint() -> Entry {
    on(ObjectKind::Checkpoint, Some(Param::Forkable))
}

pub(crate) const fn custom_object() -> Entry {
    on(ObjectKind::Object, Some(Param::CustomObject))
}

pub(crate) const fn kind_objects() -> Entry {
    on(ObjectKind::Object, Some(Param::KindObjects))
}

// A function call, checked on its function.
pub(crate) const fn function_call() -> Entry {
    on(ObjectKind::Function, Some(Param::Call))
}

impl Entry {
    pub(crate) const fn output(self) -> Self {
        Self {
            class: Class::Output,
            ..self
        }
    }

    pub(crate) const fn exec(self) -> Self {
        Self {
            class: Class::Exec,
            ..self
        }
    }

    pub(crate) const fn act(self) -> Self {
        Self {
            class: Class::Act,
            ..self
        }
    }

    // A route to what only the leader has: the image catalog with its builds,
    // pulls, and archives, and the queue of what waits for room.
    pub(crate) const fn on_leader(self) -> Self {
        Self {
            leader: true,
            ..self
        }
    }

    fn rule(self, read: bool) -> Rule {
        let verb = match (self.class, read) {
            (Class::Plain, true) => Verb::Read,
            (Class::Plain, false) => Verb::Write,
            (Class::Output, _) => Verb::Output,
            (Class::Exec, _) => Verb::Exec,
            (Class::Act, _) => Verb::Act,
        };
        Rule::Act(Check {
            action: Action::new(self.kind, verb),
            cluster: self.cluster,
            leader: self.leader,
            object: self.object,
        })
    }
}

// What a route needs, mounted with its handler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    Open,

    Internal,

    Authenticated,

    // Any caller with a credential reads; a write needs the entry's action.
    AuthenticatedRead(Entry),

    Entry(Entry),
}

impl From<Entry> for Access {
    fn from(entry: Entry) -> Self {
        Self::Entry(entry)
    }
}

impl Access {
    fn rule(self, method: &Method) -> Rule {
        let read = method == Method::GET || method == Method::HEAD;
        match self {
            Self::Open => Rule::Open,
            Self::Internal => Rule::Internal,
            Self::Authenticated => Rule::Authenticated,
            Self::AuthenticatedRead(_) if read => Rule::Authenticated,
            Self::AuthenticatedRead(entry) | Self::Entry(entry) => entry.rule(read),
        }
    }
}

// The access of every mounted route, by its pattern.
#[derive(Debug, Clone, Default)]
pub(crate) struct Rules(HashMap<&'static str, Access>);

impl Rules {
    // Routes missing from the table are refused.
    pub(crate) fn rule(&self, method: &Method, pattern: &str) -> Option<Rule> {
        self.0.get(pattern).map(|access| access.rule(method))
    }

    #[cfg(test)]
    pub(crate) fn patterns(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.0.keys().copied()
    }
}

// The router and its access table, built together so that no route is
// mounted without the access it needs.
pub(crate) struct Routes {
    router: Router<ApiState>,

    rules: Rules,

    // The handlers as they print themselves, which names their methods.
    #[cfg(test)]
    handlers: Vec<(&'static str, String)>,
}

impl Routes {
    pub(crate) fn new() -> Self {
        Self {
            router: Router::new(),
            rules: Rules::default(),
            #[cfg(test)]
            handlers: Vec::new(),
        }
    }

    pub(crate) fn route(
        mut self,
        pattern: &'static str,
        access: impl Into<Access>,
        handler: MethodRouter<ApiState>,
    ) -> Self {
        #[cfg(test)]
        self.handlers.push((pattern, format!("{handler:?}")));
        self.rules.0.insert(pattern, access.into());
        self.router = self.router.route(pattern, handler);
        self
    }

    pub(crate) fn merge(mut self, other: Self) -> Self {
        #[cfg(test)]
        self.handlers.extend(other.handlers);
        self.rules.0.extend(other.rules.0);
        self.router = self.router.merge(other.router);
        self
    }

    pub(crate) fn into_parts(self) -> (Router<ApiState>, Rules) {
        (self.router, self.rules)
    }
}

pub(crate) fn bearer(headers: &HeaderMap) -> Result<Option<Bearer>> {
    let Some(value) = headers.get(header::AUTHORIZATION) else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .ok()
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or_else(Error::invalid_token)?;
    // no-slop-allow: no-discarded-error -- the answer never says what is wrong with a bearer
    Bearer::parse(value.trim())
        .map(Some)
        .map_err(|_| Error::invalid_token())
}

// The record a route names: its `{target}` or `{name}` parameter, after its
// `{kind}` for an object of a kind.
fn target(params: &RawPathParams) -> Option<String> {
    let value = |names: &[&str]| {
        params
            .iter()
            .find(|(name, _)| names.contains(name))
            .map(|(_, value)| value.to_owned())
    };
    match (value(&["kind"]), value(&["target", "name"])) {
        (Some(kind), Some(name)) => Some(format!("{kind}/{name}")),
        (kind, name) => name.or(kind),
    }
}

// What a request shows to be admitted: its headers, the caller a worker
// forwarded it for, and the origin an edge reached the API at.
struct Presented<'a> {
    headers: &'a HeaderMap,

    forwarded: Option<ApiCaller>,

    origin: Option<String>,
}

async fn authorize(
    state: &ApiState,
    transport: Transport,
    presented: Presented<'_>,
    rule: Rule,
    target: Option<String>,
    list: bool,
) -> Result<Authorized> {
    let Presented {
        headers,
        forwarded,
        origin,
    } = presented;
    let project = net::header(headers, PROJECT_HEADER, "project header")?;
    let forwarded = match transport {
        Transport::Forwarded => {
            Some(forwarded.ok_or_else(|| Error::denied("a forwarded request names no caller"))?)
        }
        Transport::Unix | Transport::Network => None,
    };
    // A sandbox acts with its own roles, never a bearer it was handed.
    let bearer = match forwarded {
        Some(_) => None,
        None => bearer(headers)?,
    };
    if transport == Transport::Network && bearer.is_none() {
        return Err(Error::invalid_token());
    }

    // A follower may not have applied a revocation the leader committed yet;
    // the token is checked only once it has.
    if bearer.is_some() {
        state.leadership.read_index().await?;
    }

    state
        .controller
        .call(Authorize {
            bearer,
            forwarded,
            project,
            rule,
            target,
            origin,
            list,
        })
        .await
}

// What the authentication middleware of one listener checks against.
#[derive(Clone)]
pub(crate) struct Gate {
    pub transport: Transport,

    pub rules: Arc<Rules>,
}

// Admits a request by its route's rule, which it leaves in the request's
// extensions for the layers inside it.
pub(crate) async fn authenticate(
    state: ApiState,
    gate: Gate,
    request: Request,
    next: Next,
) -> Response {
    let Gate { transport, rules } = gate;
    let (mut parts, body) = request.into_parts();
    let matched = parts
        .extensions
        .get::<MatchedPath>()
        .map(|path| path.as_str().to_owned());
    let rule = matched
        .as_deref()
        .ok_or_else(|| Error::not_found("no route matches this path"))
        .and_then(|path| {
            rules
                .rule(&parts.method, path)
                .ok_or_else(|| Error::denied("this route has no access rule"))
        });
    if let Ok(rule) = rule {
        parts.extensions.insert(rule);
    }

    let target = RawPathParams::from_request_parts(&mut parts, &state)
        .await
        .ok()
        .and_then(|params| target(&params));
    let list = parts.method == Method::GET;
    let headers = parts.headers.clone();
    let forwarded = parts.extensions.get::<ApiCaller>().copied();
    let origin = parts
        .extensions
        .get::<ConnectInfo<PeerSocket>>()
        .and_then(|ConnectInfo(peer)| peer.origin())
        .map(str::to_owned);
    let challenge = oauth::challenge(origin.as_deref(), parts.uri.path());
    let admitted = async {
        let rule = rule?;
        // The daemon's internal routes exist only on the Unix socket; the
        // network listener answers them as it answers any unknown path.
        if transport != Transport::Unix && rule == Rule::Internal {
            return Err(Error::not_found("no route matches this path"));
        }

        if rule == Rule::Open {
            return Ok(None);
        }

        let presented = Presented {
            headers: &headers,
            forwarded,
            origin,
        };
        let authorized = authorize(&state, transport, presented, rule, target, list).await?;
        state.rates.admit(&authorized.caller)?;
        if matches!(rule, Rule::Act(check) if check.leader) && state.leadership.follows() {
            return Err(Error::not_leader(state.leadership.leader_address()));
        }

        Ok(Some(authorized))
    };
    let response = match admitted.await {
        Ok(None) => next.run(Request::from_parts(parts, body)).await,
        Ok(Some(Authorized { caller, visible })) => {
            parts.extensions.insert(Arc::new(caller));
            let response = next.run(Request::from_parts(parts, body)).await;
            match visible {
                None => response,
                Some(visible) => only_visible(response, &visible)
                    .await
                    .unwrap_or_else(IntoResponse::into_response),
            }
        }
        Err(error) => {
            let mut response = error.into_response();
            if response.status() == StatusCode::UNAUTHORIZED
                && let Some(challenge) = challenge
            {
                response
                    .headers_mut()
                    .insert(header::WWW_AUTHENTICATE, challenge);
            }
            response
        }
    };
    if let Some(path) = &matched {
        state.requests.count(path, response.status().as_u16());
    }
    response
}

// The largest list a caller with access to some records of a kind reads.
const MAX_FILTERED_BYTES: usize = bytes_usize(64 * MIB);

// Keeps the items of a listed kind that the caller holds the action on, by
// their ID, which a secret has inside its reference. A reply that is not a
// list is refused.
async fn only_visible(response: Response, visible: &BTreeSet<String>) -> Result<Response> {
    if !response.status().is_success() {
        return Ok(response);
    }

    let (parts, body) = response.into_parts();
    let bytes = read_body(
        body,
        MAX_FILTERED_BYTES,
        "a list for a caller of some records",
    )
    .await?;
    let items: Vec<serde_json::Value> = serde_json::from_slice(&bytes).map_err(|error| {
        Error::denied("this route needs its action on the whole project, not on some records")
            .with_source(error)
    })?;
    let kept: Vec<serde_json::Value> = items
        .into_iter()
        .filter(|item| {
            ["/id", "/reference/id"].iter().any(|field| {
                item.pointer(field)
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|value| visible.contains(value))
            })
        })
        .collect();
    let body = serde_json::to_vec(&kept)?;
    let mut response = Response::from_parts(parts, body::Body::from(body));
    response.headers_mut().remove(header::CONTENT_LENGTH);
    Ok(response)
}

impl FromRequestParts<Self> for ApiState {
    type Rejection = Error;

    // Open routes have no caller; a handler that needs one gets an error
    // from `ApiState::caller`.
    fn from_request_parts(
        parts: &mut Parts,
        state: &Self,
    ) -> impl Future<Output = Result<Self>> + Send {
        future::ready(Ok(Self {
            caller: parts.extensions.get::<Arc<Caller>>().cloned(),
            ..state.clone()
        }))
    }
}

#[cfg(test)]
mod tests;
