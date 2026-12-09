use std::{net::SocketAddr, sync::Arc, time::Duration};

use capsid_attempt::network;
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{
    HookId, RequestId,
    admission::{
        Admitted, Decision, Failure, HookAnswer, HookRequest, MAX_ANSWER_BYTES, Mode, Operation,
        Outcome, Target, bounded_reason, validate_url,
    },
    script::{CONTROL_PORT, SCRIPT_HEADER},
    workload::changed_paths,
};
use capsid_protocol::ContentDigest;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Request, StatusCode,
    body::Bytes,
    client::conn::http1,
    header::{CONTENT_TYPE, HOST},
};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    io::{self, AsyncRead, AsyncWrite},
    net::{TcpStream, lookup_host},
    time,
};
use tokio_rustls::TlsConnector;

use crate::{
    ApiState, GuestEndpoint,
    control::hooks::{Planned, Prepare, Prepared, Record},
};

const DUPLEX_BYTES: usize = 64 * 1024;

// What admission hooks decided for one request.
pub(crate) struct Admission<T> {
    pub spec: T,

    pub outcomes: Vec<Outcome>,
}

// What the hooks a request meets answered, in order, up to the first refusal.
struct Decided {
    spec: serde_json::Value,

    outcomes: Vec<(HookId, Outcome)>,

    refusal: Option<Outcome>,
}

// Runs the hooks a request meets, records their outcomes, and returns the
// spec they admitted, or the refusal of the first that refused. A request
// whose ID the hooks admitted before takes that spec without calling them
// again.
pub(crate) async fn admit<T: Serialize + DeserializeOwned>(
    state: &ApiState,
    operation: Operation,
    request_id: RequestId,
    name: String,
    spec: T,
) -> Result<T> {
    let Prepared {
        prior,
        project,
        hooks,
    } = state
        .call(Prepare {
            operation,
            request_id: Some(request_id),
        })
        .await?;
    let submitted = serde_json::to_value(&spec)?;
    let digest = ContentDigest::of(&serde_json::to_vec(&submitted)?);
    if let Some(prior) = prior {
        if prior.operation != operation || prior.submitted != digest {
            return Err(Error::conflict(
                "request ID was already used for a different admitted request",
            ));
        }

        return Ok(serde_json::from_value(prior.spec)?);
    }

    if hooks.is_empty() {
        return Ok(spec);
    }

    let decided = decide::<T>(state, operation, request_id, project, hooks, submitted).await?;
    let admitted = decided.refusal.is_none().then(|| Admitted {
        operation,
        submitted: digest,
        spec: decided.spec.clone(),
    });
    state
        .call(Record {
            request_id,
            name: Some(name),
            admitted,
            outcomes: decided.outcomes,
        })
        .await?;
    match decided.refusal {
        Some(refusal) => Err(refused(refusal)),
        None => Ok(serde_json::from_value(decided.spec)?),
    }
}

// Runs the hooks a request would meet and records nothing, as for a plan.
pub(crate) async fn preview<T: Serialize + DeserializeOwned>(
    state: &ApiState,
    operation: Operation,
    spec: T,
) -> Result<Admission<T>> {
    let Prepared { project, hooks, .. } = state
        .call(Prepare {
            operation,
            request_id: None,
        })
        .await?;
    if hooks.is_empty() {
        return Ok(Admission {
            spec,
            outcomes: Vec::new(),
        });
    }

    let submitted = serde_json::to_value(&spec)?;
    let decided = decide::<T>(
        state,
        operation,
        RequestId::new(),
        project,
        hooks,
        submitted,
    )
    .await?;
    if let Some(refusal) = decided.refusal {
        return Err(refused(refusal));
    }

    Ok(Admission {
        spec: serde_json::from_value(decided.spec)?,
        outcomes: decided
            .outcomes
            .into_iter()
            .map(|(_, outcome)| outcome)
            .collect(),
    })
}

async fn decide<T: DeserializeOwned>(
    state: &ApiState,
    operation: Operation,
    request_id: RequestId,
    project: String,
    hooks: Vec<Planned>,
    submitted: serde_json::Value,
) -> Result<Decided> {
    let principal = state.caller()?.principal.to_string();
    let mut current = submitted;
    let mut outcomes: Vec<(HookId, Outcome)> = Vec::with_capacity(hooks.len());
    for Planned { entry, host } in hooks {
        let hook = &entry.hook;
        let request = HookRequest {
            operation,
            project: project.clone(),
            principal: principal.clone(),
            request_id,
            spec: current.clone(),
        };
        let answer = time::timeout(
            Duration::from_millis(u64::from(hook.spec.timeout_ms)),
            call(&hook.spec.target, host, &request),
        )
        .await
        .map_err(|_| Error::timed_out("the hook did not answer within its timeout"))
        .and_then(|answer| answer);
        let decision = match answer {
            Ok(HookAnswer {
                allow: false,
                reason,
                ..
            }) => Decision::Refused {
                reason: bounded_reason(reason.as_deref().unwrap_or("refused")),
            },
            Ok(HookAnswer {
                spec: Some(changed),
                ..
            }) if hook.spec.mode == Mode::Mutate => {
                let paths = changed_paths(&current, &changed);
                if paths.is_empty() {
                    Decision::Allowed
                } else if let Err(error) = serde_json::from_value::<T>(changed.clone()) {
                    failed(
                        hook.spec.failure,
                        &format!("the hook answered an invalid spec: {error}"),
                    )
                } else {
                    current = changed;
                    Decision::Changed { paths }
                }
            }
            Ok(_) => Decision::Allowed,
            Err(error) => failed(hook.spec.failure, &error.to_string()),
        };
        let stop = matches!(
            decision,
            Decision::Refused { .. } | Decision::Failed { allowed: false, .. }
        );
        let outcome = Outcome {
            hook: hook.name.clone(),
            project: entry.project.clone(),
            decision,
        };
        outcomes.push((hook.id, outcome.clone()));
        if stop {
            return Ok(Decided {
                spec: current,
                outcomes,
                refusal: Some(outcome),
            });
        }
    }
    Ok(Decided {
        spec: current,
        outcomes,
        refusal: None,
    })
}

fn refused(refusal: Outcome) -> Error {
    let reason = match refusal.decision {
        Decision::Refused { reason } | Decision::Failed { reason, .. } => reason,
        Decision::Allowed | Decision::Changed { .. } => String::new(),
    };
    Error::denied(format!(
        "admission hook {} of project {} refused the request: {reason}",
        refusal.hook, refusal.project
    ))
}

fn failed(policy: Failure, reason: &str) -> Decision {
    Decision::Failed {
        reason: bounded_reason(reason),
        allowed: policy == Failure::Allow,
    }
}

async fn call(
    target: &Target,
    host: Option<GuestEndpoint>,
    request: &HookRequest,
) -> Result<HookAnswer> {
    let body = serde_json::to_vec(request)?;
    let answer = match target {
        Target::Script { script } => {
            let host = host.ok_or_else(|| {
                Error::busy("no ready script host of the hook's project runs on this host")
            })?;
            let mut guest = host
                .channel
                .connect_forwarding(host.attempt, CONTROL_PORT)
                .await?;
            // The guest's transport is framed; HTTP runs on the raw side.
            let (local, mut remote) = io::duplex(DUPLEX_BYTES);
            tokio::spawn(async move {
                let _ = net::relay_framed(&mut remote, &mut guest).await;
            });
            exchange(local, script, "/", Some(script), body).await?
        }
        Target::Url { url } => {
            let url = validate_url(url)?;
            let host = url
                .host_str()
                .ok_or_else(|| Error::invalid("a hook URL names a host"))?
                .to_owned();
            let port = url.port_or_known_default().unwrap_or(443);
            let address = public_address(&host, port).await?;
            let stream = TcpStream::connect(address).await?;
            let name = ServerName::try_from(host.clone())
                .map_err(|error| Error::invalid("invalid hook host").with_source(error))?;
            let connector = TlsConnector::from(Arc::new(capsid_identity::public_client()?));
            let stream = connector.connect(name, stream).await?;
            let path = match url.query() {
                Some(query) => format!("{}?{query}", url.path()),
                None => url.path().to_owned(),
            };
            exchange(stream, &host, &path, None, body).await?
        }
    };
    serde_json::from_slice(&answer).map_err(|error| {
        Error::invalid("the hook answered with unreadable JSON").with_source(error)
    })
}

// The first IPv4 address of `host` outside the cluster's blocked ranges.
// IPv6 is refused: 6to4 and Teredo addresses can embed a blocked IPv4 one.
async fn public_address(host: &str, port: u16) -> Result<SocketAddr> {
    for address in lookup_host((host, port)).await? {
        if address.is_ipv4() && network::is_public(address.ip())? {
            return Ok(address);
        }
    }
    Err(Error::denied(
        "the hook's host resolves only to blocked addresses",
    ))
}

// One POST of `body`; a status other than 200, including a redirect, is a
// failure.
async fn exchange<S>(
    stream: S,
    host: &str,
    path: &str,
    script: Option<&str>,
    body: Vec<u8>,
) -> Result<Vec<u8>>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let unanswered = |error| Error::busy("the hook's connection failed").with_source(error);
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(unanswered)?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let mut request = Request::post(path)
        .header(HOST, host)
        .header(CONTENT_TYPE, "application/json");
    if let Some(script) = script {
        request = request.header(SCRIPT_HEADER, script);
    }

    let request = request
        .body(Full::new(Bytes::from(body)))
        .map_err(|error| Error::invalid("invalid hook request").with_source(error))?;
    let response = sender.send_request(request).await.map_err(unanswered)?;
    if response.status() != StatusCode::OK {
        return Err(Error::conflict(format!(
            "the hook answered HTTP {}",
            response.status().as_u16()
        )));
    }

    let body = Limited::new(response.into_body(), MAX_ANSWER_BYTES)
        .collect()
        .await
        .map_err(|_| Error::invalid("the hook's answer is larger than 1 MiB"))?;
    Ok(body.to_bytes().to_vec())
}
