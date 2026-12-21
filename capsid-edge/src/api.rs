use capsid_core::{ErrorReport as _, diagnostic};
use capsid_error::Error;
use capsid_host::net::{self, hop};
use capsid_model::api::DELEGATION_HEADER;
use http_body_util::BodyExt as _;
use hyper::{
    Request, Response, Version,
    body::Incoming,
    client::conn::http1,
    header::{self, HeaderValue},
    upgrade,
};
use hyper_util::rt::TokioIo;

use crate::{
    body::ResponseBody,
    refusal::Refusal,
    request::{self, Client, Context, MAX_HEADER_BYTES, empty, switched},
};

// Sends a request to the leader's API over a connection of its own, which the
// leader serves as a client at `address` would be. The API checks the bearer,
// so the edge passes the request on as the client wrote it, without the hops'
// headers.
pub(crate) async fn answer(
    context: &Context,
    client: Client,
    host: &str,
    origin: String,
    mut request: Request<Incoming>,
) -> Result<Response<ResponseBody>, Refusal> {
    let address = request::client_address(request.headers(), client);
    let protocol = hop::take_upgrade(request.headers_mut());
    let upgraded = protocol.is_some().then(|| upgrade::on(&mut request));
    let (mut parts, incoming) = request.into_parts();
    hop::strip(&mut parts.headers).map_err(|_| Refusal::Invalid)?;
    // A client on the internet can't reach a worker, so the API relays every
    // attachment itself.
    parts.headers.remove(DELEGATION_HEADER);
    parts.headers.remove(header::EXPECT);
    parts.version = Version::HTTP_11;
    parts.uri = parts
        .uri
        .path_and_query()
        .map_or("/", |path| path.as_str())
        .parse()
        .map_err(|_| Refusal::Invalid)?;
    let named = HeaderValue::from_str(host).map_err(|_| Refusal::Invalid)?;
    parts.headers.insert(header::HOST, named);
    if let Some(protocol) = &protocol {
        request::announce(&mut parts.headers, protocol);
    }

    let stream = context
        .upstream
        .open_api(host.to_owned(), address, origin)
        .await
        .map_err(|error| {
            diagnostic::warning!("the API through the edge: {}", error.report());
            Refusal::Unavailable
        })?;
    let (mut sender, connection) = http1::Builder::new()
        .max_buf_size(MAX_HEADER_BYTES)
        .handshake(TokioIo::new(stream))
        .await
        .map_err(|_| Refusal::Failed)?;
    tokio::spawn(async move {
        let _ = connection.with_upgrades().await;
    });
    let mut response = sender
        .send_request(Request::from_parts(parts, incoming))
        .await
        .map_err(|_| Refusal::Failed)?;
    if let Some((client, api)) = switched(&mut response, protocol, upgraded)? {
        tokio::spawn(async move {
            if let Ok((client, api)) = tokio::try_join!(client, api) {
                // An exec session may sit idle as long as its person does;
                // the API bounds it, so the edge only copies.
                let _ = net::copy(&mut TokioIo::new(client), &mut TokioIo::new(api)).await;
            }
        });
        return Ok(response.map(|_| empty()));
    }

    Ok(response.map(|incoming| {
        incoming
            .map_err(|error| Error::internal("the API's response broke off").with_source(error))
            .boxed()
    }))
}
