use std::{collections::HashMap, sync::Arc};

use axum::{
    Extension, Json,
    body::{Body, Bytes},
    extract::{ConnectInfo, Path},
    http::header,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use capsid_core::{ErrorReport, millis, units::SECOND_MS};
use capsid_error::{Error, Result};
use capsid_model::{
    OidcId,
    api::route,
    ca::Signed,
    oidc::{Provider, Revoked, Session, SignInLine, SignInRequest, SshCertificateRequest},
    time::UnixMillis,
};
use capsid_oidc::{DeviceCode, Mapping, Poll, Settings};
use futures_util::stream;
use tokio::{
    sync::{Mutex as AsyncMutex, Semaphore, mpsc},
    time::{self, Instant},
};

use crate::{
    ApiState, PeerSocket,
    access::{Access, Routes},
    control::sign_in::{self as control, Found, Opened},
};

// Sign-ins a controller holds open at once; each waits up to the provider's
// code lifetime for a person to approve it.
const MAX_SIGN_INS: usize = 32;

const NDJSON: &str = "application/x-ndjson";

// The sign-ins in flight on this controller, and the providers it discovered,
// kept while their settings stay the same.
pub(crate) struct SignIns {
    permits: Arc<Semaphore>,

    providers: AsyncMutex<HashMap<OidcId, Arc<capsid_oidc::Provider>>>,
}

impl Default for SignIns {
    fn default() -> Self {
        Self {
            permits: Arc::new(Semaphore::new(MAX_SIGN_INS)),
            providers: AsyncMutex::default(),
        }
    }
}

impl SignIns {
    async fn provider(&self, id: OidcId, settings: Settings) -> Result<Arc<capsid_oidc::Provider>> {
        let mut providers = self.providers.lock().await;
        if let Some(provider) = providers
            .get(&id)
            .filter(|provider| *provider.settings() == settings)
        {
            return Ok(Arc::clone(provider));
        }

        let provider = Arc::new(capsid_oidc::Provider::discover(settings).await?);
        providers.insert(id, Arc::clone(&provider));
        Ok(provider)
    }
}

// Starts a device grant at the provider and streams its code, then the
// session once the person approves, or why the sign-in failed. Only the
// leader runs one, since it ends by opening a session.
async fn sign_in(
    state: ApiState,
    connection: Option<Extension<ConnectInfo<PeerSocket>>>,
    Json(request): Json<SignInRequest>,
) -> Result<Response> {
    if state.leadership.follows() {
        return Err(Error::not_leader(state.leadership.leader_address()));
    }

    let Ok(permit) = Arc::clone(&state.sign_ins.permits).try_acquire_owned() else {
        return Err(Error::busy(format!(
            "a controller runs at most {MAX_SIGN_INS} sign-ins at once"
        )));
    };
    let peer = connection
        .and_then(|Extension(ConnectInfo(peer))| peer.address())
        .map(|address| address.to_string());
    let Found { provider, secret } = state.controller.call(control::Find { request }).await?;
    let settings = Settings {
        issuer: provider.issuer.clone(),
        client_id: provider.client_id.clone(),
        client_secret: secret,
        scopes: provider.scopes.clone(),
        roots: provider.roots.clone(),
    };
    let relying = state.sign_ins.provider(provider.id, settings).await?;
    let code = relying.start().await?;
    let (sender, receiver) = mpsc::channel(2);
    sender
        .send(SignInLine::Code {
            user_code: code.user_code.clone(),
            verification_uri: code.verification_uri.clone(),
            verification_uri_complete: code.verification_uri_complete.clone(),
            expires_at: UnixMillis::now().after(millis(code.lifetime())),
        })
        .await
        .map_err(|error| Error::internal("the sign-in stream closed").with_source(error))?;
    tokio::spawn(async move {
        let _permit = permit;
        let finished = tokio::select! {
            finished = finish(&state, &relying, &code, provider, peer) => finished,
            () = sender.closed() => return,
        };
        let last = match finished {
            Ok(Opened { session, bearer }) => SignInLine::Session { session, bearer },
            Err(error) => SignInLine::Failed {
                failure: error.category(),
                reason: error.report().to_string(),
            },
        };
        let _ = sender.send(last).await;
    });
    let lines = stream::unfold(receiver, |mut receiver| async move {
        let line = receiver.recv().await?;
        let encoded = serde_json::to_vec(&line).map(|mut encoded| {
            encoded.push(b'\n');
            Bytes::from(encoded)
        });
        Some((encoded, receiver))
    });
    Ok(([(header::CONTENT_TYPE, NDJSON)], Body::from_stream(lines)).into_response())
}

// Polls the provider until the person approves the code or it expires, then
// verifies the ID token and opens a session for the person it names.
async fn finish(
    state: &ApiState,
    relying: &capsid_oidc::Provider,
    code: &DeviceCode,
    provider: Provider,
    peer: Option<String>,
) -> Result<Opened> {
    let deadline = Instant::now() + code.lifetime();
    let mut interval = code.interval();
    let id_token = loop {
        if Instant::now() + interval > deadline {
            return Err(Error::timed_out("the sign-in code expired before approval"));
        }

        time::sleep(interval).await;
        match relying.poll(code).await? {
            Poll::Pending { slow_down } => {
                if slow_down {
                    interval = capsid_oidc::slowed(interval);
                }
            }
            Poll::IdToken(token) => break token,
        }
    };
    let claims = relying
        .verify(&id_token, UnixMillis::now().as_ms() / SECOND_MS)
        .await?;
    let person = claims.person(&Mapping {
        name_claim: provider.name_claim.clone(),
        groups_claim: provider.groups_claim.clone(),
        domains: provider.domains.clone(),
    })?;
    state
        .controller
        .call(control::Open {
            provider,
            person,
            peer,
        })
        .await
}

async fn list(state: ApiState) -> Result<Json<Vec<Session>>> {
    let caller = state.caller()?.clone();
    state.reply(control::List { caller }).await
}

async fn revoke(state: ApiState, Path(id): Path<String>) -> Result<Json<Revoked>> {
    let caller = state.caller()?.clone();
    state.reply(control::Revoke { caller, id }).await
}

async fn certify(
    state: ApiState,
    Json(request): Json<SshCertificateRequest>,
) -> Result<Json<Signed>> {
    let caller = state.caller()?.clone();
    state.reply(control::Certify { caller, request }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::SIGN_IN, Access::Open, post(sign_in))
        .route(route::SESSIONS, Access::Authenticated, get(list))
        .route(route::SESSION_REVOKE, Access::Authenticated, post(revoke))
        .route(
            route::CURRENT_SESSION_SSH_CERTIFICATE,
            Access::Authenticated,
            post(certify),
        )
}
