use std::{io::Write as _, process::ExitCode, sync::Arc, time::Duration};

use capsid_client::{Client, forward::Forwarder};
use capsid_core::units::{MIB, bytes_usize};
use capsid_error::{Error, Result};
use capsid_host::net::{self, hop::Switch};
use http_body_util::{BodyExt as _, Either, Full, LengthLimitError, Limited};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{self, AsyncReadExt as _},
    net::{UnixListener, UnixStream},
    time,
};

use crate::output;

const MAX_REQUEST_BYTES: usize = bytes_usize(8 * MIB);

const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

// Serves the selected daemon's API on a socket that only this user can reach,
// until standard input ends, so that an SDK needs no TLS, SSH, or contexts of
// its own.
pub(crate) async fn run(client: Client) -> Result<ExitCode> {
    let directory = tempfile::Builder::new().prefix("capsid-api-").tempdir()?;
    let path = directory.path().join("api.sock");
    let listener = UnixListener::bind(&path)?;
    let mut out = output::stdout();
    writeln!(out, "{}", path.display())?;
    out.flush()?;
    let forwarder = Arc::new(Forwarder::new(client));
    let serve = async {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    tokio::spawn(connection(stream, Arc::clone(&forwarder)));
                }
                Err(_) => time::sleep(ACCEPT_RETRY_DELAY).await,
            }
        }
    };
    tokio::select! {
        () = serve => {}
        () = closed() => {}
    }
    Ok(ExitCode::SUCCESS)
}

// Whoever started the command holds its standard input open.
async fn closed() {
    let mut input = io::stdin();
    let mut buffer = [0; 64];
    while input.read(&mut buffer).await.is_ok_and(|count| count > 0) {}
}

async fn connection(stream: UnixStream, forwarder: Arc<Forwarder>) {
    let service = service_fn(move |request| {
        let forwarder = Arc::clone(&forwarder);
        async move { Ok::<_, hyper::Error>(answer(request, &forwarder).await) }
    });
    // A client that leaves needs no answer.
    let _ = http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await;
}

async fn answer(
    mut request: Request<Incoming>,
    forwarder: &Forwarder,
) -> Response<Either<Incoming, Full<Bytes>>> {
    let answered = match Switch::take(&mut request) {
        Some(switch) => upgrade(request, switch, forwarder).await,
        None => pass(request, forwarder).await,
    };
    match answered {
        Ok(response) => response.map(Either::Left),
        Err(error) => {
            let body = serde_json::to_vec(&error).unwrap_or_default();
            let mut response = Response::new(Either::Right(Full::new(Bytes::from(body))));
            *response.status_mut() = error.status();
            response
        }
    }
}

async fn pass(request: Request<Incoming>, forwarder: &Forwarder) -> Result<Response<Incoming>> {
    let (parts, body) = request.into_parts();
    let bytes = Limited::new(body, MAX_REQUEST_BYTES)
        .collect()
        .await
        .map_err(|error| {
            let refusal = if error.is::<LengthLimitError>() {
                Error::quota_exceeded(format!(
                    "a request body holds at most {MAX_REQUEST_BYTES} bytes"
                ))
            } else {
                Error::invalid("the request body broke off")
            };
            refusal.with_source(error)
        })?
        .to_bytes();
    Ok(forwarder.forward(Request::from_parts(parts, bytes)).await?)
}

// Passes an upgrade on, and once the daemon switches protocols, joins the
// caller's connection to the daemon's.
async fn upgrade(
    request: Request<Incoming>,
    switch: Switch,
    forwarder: &Forwarder,
) -> Result<Response<Incoming>> {
    let (parts, _) = request.into_parts();
    let (response, switched) = forwarder
        .upgrade(&Request::from_parts(parts, Bytes::new()), switch)
        .await?;
    if let Some(switched) = switched {
        tokio::spawn(async move {
            if let Ok((mut caller, mut daemon)) = switched.streams().await {
                // An exec session may sit idle as long as its program does,
                // and either side may leave at any time.
                let _ = net::copy(&mut caller, &mut daemon).await;
            }
        });
    }
    Ok(response)
}
