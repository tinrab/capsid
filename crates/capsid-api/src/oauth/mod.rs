mod page;

use std::net::IpAddr;

use axum::{
    Extension, Json,
    extract::{ConnectInfo, Form, Path, Query, rejection::FormRejection},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use capsid_attempt::network;
use capsid_core::{ErrorReport as _, units::SECOND_MS};
use capsid_error::{Error, Result};
use capsid_model::{
    OidcId, ProjectId,
    access::Bearer,
    api::route,
    edge::passes::{ENTER_PATH, TICKET_PARAMETER},
    oauth::{
        self, AUTHORIZATION_CODE, Authorization, CLI_CLIENT, CLI_REDIRECT, CODE, CODE_TTL_MS,
        Client, EDGE_CLIENT, PUBLIC_CLIENT, REFRESH_TOKEN, REQUEST_TTL_MS, Registered,
        Registration, ResourceMetadata, S256, SCOPE, ServerMetadata, TokenReply, Upstream,
    },
    oidc::Session,
    time::UnixMillis,
};
use capsid_oidc::Browser;
use capsid_store::{PendingSignIn, Refreshed, SignInKey};
use percent_encoding::percent_decode_str;
use serde::Deserialize;
use url::Url;
use zeroize::Zeroizing;

use crate::{
    ApiState, Connection,
    access::{Access, Routes},
    control::oauth as control,
    sign_in::{mapping, settings},
    tokens::{new_secret, secret_digest},
};

// Ties a sign-in to the browser that began it; `__Host-` keeps it to this
// host over HTTPS, and `Lax` sends it back from the provider.
const COOKIE: &str = "__Host-capsid-sign-in";

const NAMELESS_CLIENT: &str = "An unnamed client";

const CLI_NAME: &str = "The Capsid CLI";

const EDGE_NAME: &str = "A page for people";

// What a registration may hold.
const MAX_REDIRECT_URIS: usize = 8;

const MAX_CLIENT_NAME_BYTES: usize = 128;

// The titles of pages that end a sign-in which can't go back to its client.
const REFUSED: &str = "This app can't sign you in";

const STOPPED: &str = "This sign-in can't go on";

// Where the client reached the API through an edge; OAuth runs only there,
// since its URLs must be ones that browsers and clients on the internet trust.
fn issuer(connection: &Connection) -> Result<String> {
    connection
        .as_ref()
        .and_then(|Extension(ConnectInfo(peer))| peer.origin())
        .filter(|origin| origin.starts_with("https://"))
        .map(str::to_owned)
        .ok_or_else(|| {
            Error::not_found("OAuth runs on the cluster's route to the API, through an HTTPS edge")
        })
}

fn address(connection: &Connection) -> Option<IpAddr> {
    connection
        .as_ref()
        .and_then(|Extension(ConnectInfo(peer))| peer.address())
}

fn peer(connection: &Connection) -> Option<String> {
    address(connection).map(|address| address.to_string())
}

// The challenge to a request at the route to the API without a valid
// bearer, which names the metadata of the resource it asked for (RFC 9728,
// section 5.1).
pub(crate) fn challenge(origin: Option<&str>, path: &str) -> Option<HeaderValue> {
    let origin = origin.filter(|origin| origin.starts_with("https://"))?;
    let path = if path == "/" || path.contains(['"', '\\']) {
        ""
    } else {
        path
    };
    let metadata = format!("{origin}{}{path}", route::OAUTH_RESOURCE_METADATA);
    HeaderValue::from_str(&format!("Bearer resource_metadata=\"{metadata}\"")).ok()
}

async fn server_metadata(connection: Connection) -> Result<Json<ServerMetadata>> {
    Ok(Json(ServerMetadata::of(&issuer(&connection)?)))
}

async fn resource_metadata(connection: Connection) -> Result<Json<ResourceMetadata>> {
    resource(&connection, "")
}

async fn path_metadata(
    connection: Connection,
    Path(path): Path<String>,
) -> Result<Json<ResourceMetadata>> {
    resource(&connection, &format!("/{path}"))
}

fn resource(connection: &Connection, path: &str) -> Result<Json<ResourceMetadata>> {
    let issuer = issuer(connection)?;
    Ok(Json(ResourceMetadata {
        resource: format!("{issuer}{path}"),
        authorization_servers: vec![issuer],
        scopes_supported: vec![SCOPE.to_owned()],
        bearer_methods_supported: vec!["header".to_owned()],
    }))
}

// no-slop-allow: require-deny-unknown-fields -- RFC 6749 has a server ignore the parameters it doesn't know
#[derive(Deserialize)]
struct AuthorizeQuery {
    #[serde(default)]
    response_type: String,

    #[serde(default)]
    client_id: String,

    redirect_uri: Option<String>,

    state: Option<String>,

    code_challenge: Option<String>,

    code_challenge_method: Option<String>,

    resource: Option<String>,
}

// Where a client's request goes back to, once its redirect URI is one the
// client named.
struct Return<'a> {
    redirect_uri: &'a str,

    state: Option<&'a str>,

    issuer: &'a str,
}

impl<'a> Return<'a> {
    fn of(authorization: &'a Authorization) -> Self {
        Self {
            redirect_uri: &authorization.redirect_uri,
            state: authorization.state.as_deref(),
            issuer: &authorization.issuer,
        }
    }

    fn with(&self, pairs: &[(&str, &str)]) -> Response {
        let Ok(mut url) = Url::parse(self.redirect_uri) else {
            return page::refusal("The client's address is not a URL", self.redirect_uri);
        };
        url.query_pairs_mut()
            .extend_pairs(pairs)
            .extend_pairs(self.state.map(|state| ("state", state)))
            .append_pair("iss", self.issuer);

        see_other(url.as_str())
    }

    fn error(&self, error: &str, description: &str) -> Response {
        self.with(&[("error", error), ("error_description", description)])
    }
}

// The first step of a client's request: who the client is, where it goes
// back to, and the providers the person may sign in through.
async fn authorize(
    state: ApiState,
    connection: Connection,
    Query(query): Query<AuthorizeQuery>,
) -> Response {
    let issuer = match state.lead().and_then(|()| issuer(&connection)) {
        Ok(issuer) => issuer,
        Err(error) => return error.into_response(),
    };
    let client = match find_client(&state, &connection, &issuer, &query.client_id).await {
        Ok(client) => client,
        Err(error) => return page::refusal(REFUSED, &error.report().to_string()),
    };
    let redirect_uri = match redirect_uri(&state, &client, query.redirect_uri.as_deref()).await {
        Ok(uri) => uri,
        Err(error) => return page::refusal(REFUSED, &error.report().to_string()),
    };
    let back = Return {
        redirect_uri: &redirect_uri,
        state: query.state.as_deref(),
        issuer: &issuer,
    };
    if query.response_type != CODE {
        return back.error("unsupported_response_type", "the server issues codes only");
    }

    // The edge's sign-in ends in a ticket, never a code.
    let challenge = match (
        &query.code_challenge,
        query.code_challenge_method.as_deref(),
    ) {
        (Some(challenge), Some(S256)) if !challenge.is_empty() => challenge.clone(),
        _ if client.id == EDGE_CLIENT => String::new(),
        _ => return back.error("invalid_request", "PKCE with S256 is required"),
    };
    let resource = query.resource.clone().unwrap_or_else(|| issuer.clone());
    if !oauth::serves(&issuer, &resource) {
        return back.error("invalid_target", "the resource is not this API");
    }

    let project = match resource_project(&state, &issuer, &resource).await {
        Ok(project) => project,
        Err(error) => return back.error("invalid_target", &error.report().to_string()),
    };

    let requested = Authorization {
        client,
        redirect_uri: redirect_uri.clone(),
        state: query.state.clone(),
        code_challenge: challenge,
        resource,
        issuer: issuer.clone(),
        project,
        browser: String::new(),
        upstream: None,
        person: None,
        peer: peer(&connection),
        expires_at: UnixMillis::now().after(REQUEST_TTL_MS),
    };
    match begin(&state, requested).await {
        Ok(response) => response,
        Err(error) => back.error("temporarily_unavailable", &error.report().to_string()),
    }
}

// The project of a resource such as https://capsid.example/v1/mcp/web, with
// or without the settings of its tools in a query, whose providers the person
// may sign in through besides the cluster's.
async fn resource_project(
    state: &ApiState,
    issuer: &str,
    resource: &str,
) -> Result<Option<ProjectId>> {
    let named = resource
        .strip_prefix(issuer)
        .and_then(|path| path.strip_prefix(route::MCP))
        .and_then(|rest| rest.strip_prefix('/'))
        .and_then(|rest| rest.split('?').next());
    let Some(named) = named else {
        return Ok(None);
    };

    let name = percent_decode_str(named).decode_utf8().map_err(|error| {
        Error::invalid("the resource's project is not UTF-8").with_source(error)
    })?;
    let project = state
        .controller
        .call(control::ResourceProject {
            name: name.into_owned(),
        })
        .await?;
    Ok(Some(project))
}

// Keeps the request, tied to this browser by a cookie, and lets the person
// pick a provider.
async fn begin(state: &ApiState, mut authorization: Authorization) -> Result<Response> {
    let providers = state
        .controller
        .call(control::Providers {
            project: authorization.project,
        })
        .await?;
    if providers.is_empty() {
        return Err(Error::not_found(
            "no identity provider here takes sign-in in a browser",
        ));
    }

    let handle = new_secret()?;
    let cookie = new_secret()?;
    authorization.browser = secret_digest(&cookie);
    let id = secret_digest(&handle);
    state
        .controller
        .call(control::Begin {
            id: id.clone(),
            authorization: authorization.clone(),
        })
        .await?;
    let mut response = match providers.as_slice() {
        [only] => {
            let pending = PendingSignIn { id, authorization };
            to_provider(state, pending, only.id).await?
        }
        _ => page::providers(&authorization, &handle, &providers),
    };
    let cookie = format!(
        "{COOKIE}={cookie}; Path=/; Max-Age={}; Secure; HttpOnly; SameSite=Lax",
        REQUEST_TTL_MS / SECOND_MS
    );
    let cookie = HeaderValue::from_str(&cookie)
        .map_err(|error| Error::internal("a cookie is not a header value").with_source(error))?;
    response.headers_mut().insert(header::SET_COOKIE, cookie);
    Ok(response)
}

// Where a request goes back to: one of the client's redirect URIs, or for
// the edge a page on a route for people.
async fn redirect_uri(state: &ApiState, client: &Client, asked: Option<&str>) -> Result<String> {
    if client.id == EDGE_CLIENT {
        let url = asked.ok_or_else(|| Error::invalid("the edge names the page to go back to"))?;
        state
            .controller
            .call(control::PeopleRoute {
                url: url.to_owned(),
            })
            .await?;
        return Ok(url.to_owned());
    }

    match (asked, client.redirect_uris.as_slice()) {
        (Some(uri), registered) if oauth::redirects_to(registered, uri) => Ok(uri.to_owned()),
        (None, [only]) => Ok(only.clone()),
        _ => Err(Error::denied(
            "it asked to be sent back to an address it didn't register",
        )),
    }
}

// The client of a request: the CLI, the edge, a client whose ID is the URL
// of its metadata document, or one that registered.
async fn find_client(
    state: &ApiState,
    connection: &Connection,
    issuer: &str,
    id: &str,
) -> Result<Client> {
    if id == CLI_CLIENT {
        return Ok(Client {
            id: CLI_CLIENT.to_owned(),
            name: CLI_NAME.to_owned(),
            redirect_uris: vec![CLI_REDIRECT.to_owned()],
        });
    }

    if id == EDGE_CLIENT {
        return Ok(Client {
            id: EDGE_CLIENT.to_owned(),
            name: EDGE_NAME.to_owned(),
            redirect_uris: Vec::new(),
        });
    }

    if !capsid_oidc::is_document_url(id) {
        return state
            .controller
            .call(control::RegisteredClient { id: id.to_owned() })
            .await?
            .ok_or_else(|| Error::not_found(format!("no client {id} is registered")));
    }

    // A document at Capsid's own address would let a client stand in for it.
    if oauth::serves(issuer, id) {
        return Err(Error::denied("a client can't be this server"));
    }

    let _slot = state.sign_ins.admit(address(connection))?;
    let document =
        capsid_oidc::fetch_document(id, |address| network::is_public(address).unwrap_or(false))
            .await?;
    if !public_client(document.token_endpoint_auth_method.as_deref()) {
        return Err(Error::unsupported(
            "a client signs in to the token endpoint without credentials of its own here",
        ));
    }

    check_redirects(&document.redirect_uris)?;
    Ok(Client {
        id: id.to_owned(),
        name: client_name(document.client_name),
        redirect_uris: document.redirect_uris,
    })
}

// Whether a client authenticates to the token endpoint the only way this
// server takes: without a secret.
fn public_client(method: Option<&str>) -> bool {
    method.is_none_or(|method| method == PUBLIC_CLIENT)
}

// The name a client claims, which consent pages show.
fn client_name(claimed: Option<String>) -> String {
    claimed
        .filter(|name| !name.is_empty() && name.len() <= MAX_CLIENT_NAME_BYTES)
        .unwrap_or_else(|| NAMELESS_CLIENT.to_owned())
}

// A client's redirects are HTTPS, or HTTP on a loopback address.
fn check_redirects(uris: &[String]) -> Result<()> {
    if uris.is_empty() || uris.len() > MAX_REDIRECT_URIS {
        return Err(Error::invalid(format!(
            "a client has 1 to {MAX_REDIRECT_URIS} redirect URIs"
        )));
    }

    for uri in uris {
        let usable = Url::parse(uri).is_ok_and(|url| {
            url.fragment().is_none() && (url.scheme() == "https" || oauth::is_loopback(uri))
        });
        if !usable {
            return Err(Error::invalid(format!(
                "{uri} is neither HTTPS nor a loopback address"
            )));
        }
    }
    Ok(())
}

// Sends the browser to the provider the person picked.
async fn to_provider(
    state: &ApiState,
    mut pending: PendingSignIn,
    provider: OidcId,
) -> Result<Response> {
    let found = state
        .controller
        .call(control::BrowserProvider {
            project: pending.authorization.project,
            provider,
        })
        .await?;
    let relying = state
        .sign_ins
        .provider(found.provider.id, settings(&found.provider, found.secret))
        .await?;
    let browser = Browser::create()?;
    let callback = format!("{}{}", pending.authorization.issuer, route::OAUTH_CALLBACK);
    let location = relying.authorize(&callback, &browser)?;
    pending.authorization.upstream = Some(Upstream {
        provider,
        nonce: browser.nonce.clone(),
        verifier: browser.verifier.to_string(),
    });
    state
        .controller
        .call(control::Update {
            pending,
            state_sha256: Some(secret_digest(&browser.state)),
            code_sha256: None,
        })
        .await?;
    Ok(see_other(&location))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderForm {
    request: String,

    provider: OidcId,
}

async fn pick_provider(
    state: ApiState,
    headers: HeaderMap,
    Form(form): Form<ProviderForm>,
) -> Result<Response> {
    let pending = pending(&state, &headers, SignInKey::Handle, &form.request).await?;
    to_provider(&state, pending, form.provider).await
}

// The sign-in that a step names, in the browser that began it.
async fn pending(
    state: &ApiState,
    headers: &HeaderMap,
    key: SignInKey,
    value: &str,
) -> Result<PendingSignIn> {
    state.lead()?;
    let expired = || Error::not_found("this sign-in has ended; start it again from the app");
    let pending = state
        .controller
        .call(control::FindSignIn {
            key,
            digest: secret_digest(value),
        })
        .await?
        .ok_or_else(expired)?;
    let cookie = cookie(headers).ok_or_else(expired)?;
    if secret_digest(&cookie) != pending.authorization.browser {
        return Err(expired());
    }
    Ok(pending)
}

// Ends a sign-in that is done; one the store fails to remove expires on its
// own.
async fn forget(state: &ApiState, id: String) {
    let _ = state.controller.call(control::Remove { id }).await;
}

fn cookie(headers: &HeaderMap) -> Option<String> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(name, _)| *name == COOKIE)
        .map(|(_, value)| value.to_owned())
}

// no-slop-allow: require-deny-unknown-fields -- a provider may add parameters of its own
#[derive(Deserialize)]
struct CallbackQuery {
    #[serde(default)]
    state: String,

    code: Option<String>,

    error: Option<String>,
}

// The provider sends the person back: the code becomes the person's claims,
// and a person who holds a role is asked whether to allow the client.
async fn callback(
    state: ApiState,
    connection: Connection,
    headers: HeaderMap,
    Query(query): Query<CallbackQuery>,
) -> Response {
    let mut pending = match pending(&state, &headers, SignInKey::State, &query.state).await {
        Ok(pending) => pending,
        Err(error) => return page::refusal(STOPPED, &error.report().to_string()),
    };
    let authorization = &pending.authorization;
    let approved = match (&query.code, &query.error) {
        (Some(code), None) => approve(&state, &connection, authorization, &query.state, code).await,
        _ => Err(Error::denied("the provider did not sign the person in")),
    };
    let approved = match approved {
        Ok(approved) => approved,
        Err(error) => {
            forget(&state, pending.id.clone()).await;
            return Return::of(authorization).error("access_denied", &error.report().to_string());
        }
    };
    pending.authorization.person = Some(approved);
    match pending.authorization.client.id.as_str() {
        CLI_CLIENT => return issue(&state, pending).await,
        EDGE_CLIENT => return enter_route(&state, pending).await,
        _ => {}
    }

    let shown = page::consent(&pending.authorization, &query.state);
    match state
        .controller
        .call(control::Update {
            pending,
            state_sha256: None,
            code_sha256: None,
        })
        .await
    {
        Ok(()) => shown,
        Err(error) => page::refusal(STOPPED, &error.report().to_string()),
    }
}

async fn approve(
    state: &ApiState,
    connection: &Connection,
    authorization: &Authorization,
    returned_state: &str,
    code: &str,
) -> Result<oauth::Approved> {
    let upstream = authorization
        .upstream
        .as_ref()
        .ok_or_else(|| Error::invalid("the sign-in never went to a provider"))?;
    let _slot = state.sign_ins.admit(address(connection))?;
    let found = state
        .controller
        .call(control::BrowserProvider {
            project: authorization.project,
            provider: upstream.provider,
        })
        .await?;
    let provider = found.provider;
    let relying = state
        .sign_ins
        .provider(provider.id, settings(&provider, found.secret))
        .await?;
    let browser = Browser {
        state: returned_state.to_owned(),
        nonce: upstream.nonce.clone(),
        verifier: Zeroizing::new(upstream.verifier.clone()),
    };
    let callback = format!("{}{}", authorization.issuer, route::OAUTH_CALLBACK);
    let claims = relying
        .redeem(code, &callback, &browser, UnixMillis::now())
        .await?;
    let person = claims.person(&mapping(&provider))?;
    state
        .controller
        .call(control::Approve { provider, person })
        .await
}

// Sends the browser back to the page on a route for people with a ticket,
// which the edge changes for a pass.
async fn enter_route(state: &ApiState, pending: PendingSignIn) -> Response {
    let PendingSignIn { id, authorization } = pending;
    forget(state, id).await;
    let page = authorization.redirect_uri.clone();
    let entered = async {
        let ticket = state
            .controller
            .call(control::EnterRoute { authorization })
            .await?;
        let mut url = Url::parse(&page)
            .map_err(|error| Error::invalid("the page is not a URL").with_source(error))?;
        url.set_path(ENTER_PATH);
        url.set_query(None);
        url.query_pairs_mut()
            .append_pair(TICKET_PARAMETER, &ticket.secret);
        Ok::<_, Error>(url)
    };
    match entered.await {
        Ok(url) => see_other(url.as_str()),
        Err(error) => page::refusal("This page can't open", &error.report().to_string()),
    }
}

// Gives the client its code.
async fn issue(state: &ApiState, mut pending: PendingSignIn) -> Response {
    let authorization = pending.authorization.clone();
    let back = Return::of(&authorization);
    let issued = async {
        let code = new_secret()?;
        pending.authorization.expires_at = UnixMillis::now().after(CODE_TTL_MS);
        state
            .controller
            .call(control::Update {
                pending,
                state_sha256: None,
                code_sha256: Some(secret_digest(&code)),
            })
            .await?;
        Ok::<_, Error>(code)
    };
    match issued.await {
        Ok(code) => back.with(&[(CODE, &code)]),
        Err(error) => back.error("server_error", &error.report().to_string()),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsentForm {
    state: String,

    decision: String,
}

async fn consent(state: ApiState, headers: HeaderMap, Form(form): Form<ConsentForm>) -> Response {
    let pending = match pending(&state, &headers, SignInKey::State, &form.state).await {
        Ok(pending) if pending.authorization.person.is_some() => pending,
        Ok(_) => return page::refusal(STOPPED, "Nobody has signed in yet."),
        Err(error) => return page::refusal(STOPPED, &error.report().to_string()),
    };
    if form.decision == "allow" {
        return issue(&state, pending).await;
    }

    forget(&state, pending.id).await;
    Return::of(&pending.authorization).error("access_denied", "the person did not allow the client")
}

// no-slop-allow: require-deny-unknown-fields -- RFC 6749 has a server ignore the parameters it doesn't know
#[derive(Deserialize)]
struct TokenForm {
    #[serde(default)]
    grant_type: String,

    code: Option<String>,

    redirect_uri: Option<String>,

    code_verifier: Option<String>,

    client_id: Option<String>,

    refresh_token: Option<String>,
}

// An OAuth error of the token, revocation, and registration endpoints.
fn refuse(error: &str, description: &str) -> Response {
    let refusal = oauth::Refusal {
        error: error.to_owned(),
        error_description: Some(description.to_owned()),
    };
    let status = if error == "invalid_client" {
        StatusCode::UNAUTHORIZED
    } else {
        StatusCode::BAD_REQUEST
    };
    (status, [(header::CACHE_CONTROL, "no-store")], Json(refusal)).into_response()
}

async fn token(state: ApiState, form: Result<Form<TokenForm>, FormRejection>) -> Result<Response> {
    state.lead()?;
    let Ok(Form(form)) = form else {
        return Ok(refuse("invalid_request", "the request is not a form"));
    };
    match form.grant_type.as_str() {
        AUTHORIZATION_CODE => redeem(&state, form).await,
        REFRESH_TOKEN => refresh(&state, form).await,
        _ => Ok(refuse(
            "unsupported_grant_type",
            "the server takes codes and refresh tokens",
        )),
    }
}

async fn redeem(state: &ApiState, form: TokenForm) -> Result<Response> {
    let invalid = |description: &str| Ok(refuse("invalid_grant", description));
    let (Some(code), Some(verifier)) = (&form.code, &form.code_verifier) else {
        return Ok(refuse(
            "invalid_request",
            "a code and its verifier are required",
        ));
    };
    let Some(authorization) = state
        .controller
        .call(control::RedeemCode {
            code_sha256: secret_digest(code),
        })
        .await?
    else {
        return invalid("the code is unknown, used, or expired");
    };
    if form.client_id.as_deref() != Some(&authorization.client.id) {
        return invalid("the code belongs to another client");
    }

    if form.redirect_uri.as_deref() != Some(&authorization.redirect_uri) {
        return invalid("the redirect URI differs from the request's");
    }

    if capsid_oidc::challenge(verifier) != authorization.code_challenge {
        return invalid("the verifier does not match the challenge");
    }

    // The CLI keeps its session as a sign-in through the device grant does.
    let refresh = (authorization.client.id != CLI_CLIENT)
        .then(new_secret)
        .transpose()?;
    let granted = refresh
        .as_ref()
        .map(|refresh| control::granted(&authorization, secret_digest(refresh)));
    let opened = match state
        .controller
        .call(control::Redeem {
            authorization,
            granted,
        })
        .await
    {
        Ok(opened) => opened,
        Err(error) => return invalid(&error.report().to_string()),
    };
    Ok(reply(&opened.session, opened.bearer, refresh))
}

async fn refresh(state: &ApiState, form: TokenForm) -> Result<Response> {
    let (Some(refresh), Some(client)) = (&form.refresh_token, &form.client_id) else {
        return Ok(refuse(
            "invalid_request",
            "a refresh token and the client's ID are required",
        ));
    };
    let secret = new_secret()?;
    let next = new_secret()?;
    let refreshed = state
        .controller
        .call(control::Refresh {
            refresh_sha256: secret_digest(refresh),
            client: client.clone(),
            secret_sha256: secret_digest(&secret),
            next_sha256: secret_digest(&next),
            access_expires_at: UnixMillis::now().after(oauth::ACCESS_TTL_MS),
        })
        .await?;
    let refused = match refreshed {
        Refreshed::Renewed(session) => {
            let bearer = Bearer::Session {
                id: session.id,
                secret,
            }
            .encode();
            return Ok(reply(&session, bearer, Some(next)));
        }
        Refreshed::Reused => "the refresh token was used before, so its session has ended",
        Refreshed::Unknown => "the refresh token is unknown or its session has ended",
    };
    Ok(refuse("invalid_grant", refused))
}

fn reply(session: &Session, access_token: String, refresh_token: Option<String>) -> Response {
    let expires_at = session.access_expires_at.unwrap_or(session.expires_at);
    let reply = TokenReply {
        access_token,
        token_type: "Bearer".to_owned(),
        expires_in: expires_at.duration_since(UnixMillis::now()).as_secs(),
        refresh_token,
        scope: SCOPE.to_owned(),
    };
    ([(header::CACHE_CONTROL, "no-store")], Json(reply)).into_response()
}

// no-slop-allow: require-deny-unknown-fields -- RFC 7009 lets a client send more, such as a hint of the token's type
#[derive(Deserialize)]
struct RevokeForm {
    #[serde(default)]
    token: String,
}

// RFC 7009: ends the session of an access or refresh token, and answers the
// same whether the token was known or not.
async fn revoke(
    state: ApiState,
    form: Result<Form<RevokeForm>, FormRejection>,
) -> Result<Response> {
    state.lead()?;
    let Ok(Form(form)) = form else {
        return Ok(refuse("invalid_request", "the request is not a form"));
    };
    match Bearer::parse(&form.token) {
        Ok(Bearer::Session { id, secret }) => {
            state
                .controller
                .call(control::RevokeSession {
                    id,
                    secret_sha256: secret_digest(&secret),
                })
                .await?;
        }
        Ok(Bearer::Token { .. }) => {}
        Err(_) => {
            state
                .controller
                .call(control::RevokeRefresh {
                    refresh_sha256: secret_digest(&form.token),
                })
                .await?;
        }
    }
    Ok(StatusCode::OK.into_response())
}

// RFC 7591, for public clients only.
async fn register(state: ApiState, Json(registration): Json<Registration>) -> Result<Response> {
    state.lead()?;
    let refused = |description: &str| Ok(refuse("invalid_client_metadata", description));
    if !public_client(registration.token_endpoint_auth_method.as_deref()) {
        return refused("only public clients, with the method none, register here");
    }

    if registration
        .grant_types
        .iter()
        .any(|grant| grant != AUTHORIZATION_CODE && grant != REFRESH_TOKEN)
        || registration.response_types.iter().any(|kind| kind != CODE)
    {
        return refused("a client takes codes and refresh tokens only");
    }

    if let Err(error) = check_redirects(&registration.redirect_uris) {
        return Ok(refuse("invalid_redirect_uri", &error.report().to_string()));
    }

    let client = Client {
        id: new_secret()?,
        name: client_name(registration.client_name),
        redirect_uris: registration.redirect_uris,
    };
    state
        .controller
        .call(control::Register {
            client: client.clone(),
        })
        .await?;
    let registered = Registered {
        client_id: client.id,
        client_id_issued_at: UnixMillis::now().as_secs(),
        client_name: client.name,
        redirect_uris: client.redirect_uris,
        token_endpoint_auth_method: PUBLIC_CLIENT.to_owned(),
        grant_types: vec![AUTHORIZATION_CODE.to_owned(), REFRESH_TOKEN.to_owned()],
        response_types: vec![CODE.to_owned()],
    };
    Ok((StatusCode::CREATED, Json(registered)).into_response())
}

fn see_other(location: &str) -> Response {
    let Ok(location) = HeaderValue::from_str(location) else {
        return Error::internal("a redirect is not a header value").into_response();
    };
    (
        StatusCode::SEE_OTHER,
        [
            (header::LOCATION, location),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
        ],
    )
        .into_response()
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::OAUTH_SERVER_METADATA,
            Access::Open,
            get(server_metadata),
        )
        .route(
            route::OAUTH_RESOURCE_METADATA,
            Access::Open,
            get(resource_metadata),
        )
        .route(
            route::OAUTH_RESOURCE_PATH_METADATA,
            Access::Open,
            get(path_metadata),
        )
        .route(route::OAUTH_AUTHORIZE, Access::Open, get(authorize))
        .route(route::OAUTH_PROVIDER, Access::Open, post(pick_provider))
        .route(route::OAUTH_CALLBACK, Access::Open, get(callback))
        .route(route::OAUTH_CONSENT, Access::Open, post(consent))
        .route(route::OAUTH_TOKEN, Access::Open, post(token))
        .route(route::OAUTH_REVOKE, Access::Open, post(revoke))
        .route(route::OAUTH_REGISTER, Access::Open, post(register))
}
