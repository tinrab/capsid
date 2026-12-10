use std::{io::Write as _, process::ExitCode, sync::Arc, time::Duration};

use capsid_client::{Client, forward::Forwarder};
use capsid_core::ErrorReport as _;
use capsid_error::{Error, Result};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    Request, Response, StatusCode,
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

const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;

const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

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
                Err(_) => time::sleep(ACCEPT_PAUSE).await,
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
        .await;
}

async fn answer(request: Request<Incoming>, forwarder: &Forwarder) -> Response<Full<Bytes>> {
    match pass(request, forwarder).await {
        Ok(response) => response,
        Err(error) => {
            let body = serde_json::json!({ "error": error.report().to_string() });
            let mut response = Response::new(Full::new(Bytes::from(body.to_string())));
            *response.status_mut() = StatusCode::BAD_GATEWAY;
            response
        }
    }
}

async fn pass(request: Request<Incoming>, forwarder: &Forwarder) -> Result<Response<Full<Bytes>>> {
    let (parts, body) = request.into_parts();
    let bytes = Limited::new(body, MAX_REQUEST_BYTES)
        .collect()
        .await
        .map_err(|error| Error::invalid("request body exceeds its size limit").with_source(error))?
        .to_bytes();
    Ok(forwarder.forward(Request::from_parts(parts, bytes)).await?)
}
