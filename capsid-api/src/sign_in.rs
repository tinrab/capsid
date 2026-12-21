use std::{
    collections::HashMap,
    net::IpAddr,
    sync::{Arc, Mutex},
};

use axum::{
    Extension, Json,
    body::{Body, Bytes},
    extract::{ConnectInfo, Path},
    http::header,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use capsid_core::{ErrorReport, millis, sync::lock};
use capsid_error::{Error, Result};
use capsid_model::{
    OidcId,
    api::route,
    ca::Signed,
    oidc::{Provider, Session, SignInLine, SignInRequest, SshCertificateRequest},
    time::UnixMillis,
};
use capsid_oidc::{DeviceCode, Mapping, Poll, Settings};
use futures_util::{StreamExt as _, future, stream};
use tokio::{
    sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore, oneshot},
    time::{self, Instant},
};
use zeroize::Zeroizing;

use crate::{
    ApiState, PeerSocket,
    access::{Access, Routes},
    control::sign_in::{self as control, Found, Opened},
};

// Sign-ins a controller holds open at once; each waits up to the provider's
// code lifetime for a person to approve it.
const MAX_SIGN_INS: usize = 32;

// Sign-ins from one address at once, so one client can't take every slot.
const MAX_SIGN_INS_PER_ADDRESS: usize = 4;

const NDJSON: &str = "application/x-ndjson";

// How many sign-ins each address has in flight.
type Addresses = Arc<Mutex<HashMap<IpAddr, usize>>>;

// The sign-ins in flight on this controller, by the address they came from,
// and the providers it discovered, kept while their settings stay the same.
pub(crate) struct SignIns {
    permits: Arc<Semaphore>,

    addresses: Addresses,

    providers: AsyncMutex<HashMap<OidcId, Arc<capsid_oidc::Provider>>>,
}

impl Default for SignIns {
    fn default() -> Self {
        Self {
            permits: Arc::new(Semaphore::new(MAX_SIGN_INS)),
            addresses: Arc::default(),
            providers: AsyncMutex::default(),
        }
    }
}

// A sign-in's place among those in flight, given back when it ends.
pub(crate) struct Slot {
    _permit: OwnedSemaphorePermit,

    address: Option<(Addresses, IpAddr)>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        if let Some((addresses, address)) = &self.address {
            let mut addresses = lock(addresses);
            if let Some(count) = addresses.get_mut(address) {
                *count -= 1;
                if *count == 0 {
                    addresses.remove(address);
                }
            }
        }
    }
}

impl SignIns {
    pub(crate) fn admit(&self, address: Option<IpAddr>) -> Result<Slot> {
        let busy = || {
            Error::busy(format!(
                "a controller runs at most {MAX_SIGN_INS} sign-ins at once"
            ))
        };
        let permit = Arc::clone(&self.permits)
            .try_acquire_owned()
            .map_err(|error| busy().with_source(error))?;
        let Some(address) = address else {
            return Ok(Slot {
                _permit: permit,
                address: None,
            });
        };

        let mut addresses = lock(&self.addresses);
        let count = addresses.entry(address).or_default();
        if *count >= MAX_SIGN_INS_PER_ADDRESS {
            return Err(Error::busy(format!(
                "{address} has {MAX_SIGN_INS_PER_ADDRESS} sign-ins in flight already"
            )));
        }

        *count += 1;
        Ok(Slot {
            _permit: permit,
            address: Some((Arc::clone(&self.addresses), address)),
        })
    }

    // The discovered provider, discovering it again when its settings
    // changed; discovery runs outside the lock, so a slow issuer holds up
    // only its own sign-ins.
    pub(crate) async fn provider(
        &self,
        id: OidcId,
        settings: Settings,
    ) -> Result<Arc<capsid_oidc::Provider>> {
        if let Some(provider) = self
            .providers
            .lock()
            .await
            .get(&id)
            .filter(|provider| *provider.settings() == settings)
        {
            return Ok(Arc::clone(provider));
        }

        let provider = Arc::new(capsid_oidc::Provider::discover(settings).await?);
        self.providers
            .lock()
            .await
            .insert(id, Arc::clone(&provider));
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

    let peer = connection.and_then(|Extension(ConnectInfo(peer))| peer.address());
    let slot = state.sign_ins.admit(peer)?;
    let Found { provider, secret } = state.controller.call(control::Find { request }).await?;
    let relying = state
        .sign_ins
        .provider(provider.id, settings(&provider, secret))
        .await?;
    let code = relying.start().await?;
    let first = SignInLine::Code {
        user_code: code.user_code.clone(),
        verification_uri: code.verification_uri.clone(),
        verification_uri_complete: code.verification_uri_complete.clone(),
        expires_at: UnixMillis::now().after(millis(code.lifetime())),
    };
    let (mut sender, receiver) = oneshot::channel();
    tokio::spawn(async move {
        let _slot = slot;
        let peer = peer.map(|peer| peer.to_string());
        // A client that hung up abandons the sign-in.
        let finished = tokio::select! {
            finished = finish(&state, &relying, &code, provider, peer) => finished,
            () = sender.closed() => return,
        };
        let last = match finished {
            Ok(Opened { session, bearer }) => SignInLine::Session {
                session: Box::new(session),
                bearer,
            },
            Err(error) => SignInLine::Failed {
                failure: error.category(),
                reason: error.report().to_string(),
            },
        };
        let _ = sender.send(last);
    });
    let lines = stream::once(future::ready(first))
        .chain(stream::once(receiver).filter_map(|last| future::ready(last.ok())))
        .map(|line| ndjson(&line));
    Ok(([(header::CONTENT_TYPE, NDJSON)], Body::from_stream(lines)).into_response())
}

// What a controller needs of a provider to sign people in through it.
pub(crate) fn settings(provider: &Provider, secret: Option<Zeroizing<String>>) -> Settings {
    Settings {
        issuer: provider.issuer.clone(),
        client_id: provider.client_id.clone(),
        client_secret: secret,
        scopes: provider.scopes.clone(),
        roots: provider.roots.clone(),
    }
}

fn ndjson(line: &SignInLine) -> serde_json::Result<Bytes> {
    let mut encoded = serde_json::to_vec(line)?;
    encoded.push(b'\n');
    Ok(Bytes::from(encoded))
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
        .verify(&id_token, UnixMillis::now().as_secs())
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

async fn revoke(state: ApiState, Path(target): Path<String>) -> Result<Json<Session>> {
    let caller = state.caller()?.clone();
    state.reply(control::Revoke { caller, target }).await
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
