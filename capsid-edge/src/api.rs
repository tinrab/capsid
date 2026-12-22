use capsid_core::{ErrorReport as _, diagnostic};
use capsid_host::net::{self, body, hop};
use capsid_model::api::DELEGATION_HEADER;
use hyper::{
    Request, Response, Version,
    body::Incoming,
    header::{self, HeaderValue},
};

use crate::{
    body::ResponseBody,
    refusal::Refusal,
    request::{self, Client, Context},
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
    let switch = hop::Switch::take(&mut request);
    let (mut parts, incoming) = request.into_parts();
    hop::strip(&mut parts.headers).map_err(Refusal::invalid)?;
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
        .map_err(Refusal::invalid)?;
    let named = HeaderValue::from_str(host).map_err(Refusal::invalid)?;
    parts.headers.insert(header::HOST, named);
    let stream = context
        .upstream
        .open_api(host.to_owned(), address, origin)
        .await
        .map_err(|error| {
            diagnostic::warning!("the API through the edge: {}", error.report());
            Refusal::Unavailable
        })?;
    let mut sender = net::handshake(stream).await.map_err(Refusal::failed)?;
    let request = Request::from_parts(parts, body::passed(incoming));
    let (response, switched) = hop::forward_upgrade(request, switch, &mut sender)
        .await
        .map_err(Refusal::failed)?;
    let Some(switched) = switched else {
        return Ok(response.map(body::passed));
    };
    tokio::spawn(async move {
        if let Ok((mut client, mut api)) = switched.streams().await {
            // An exec session may sit idle as long as its person does; the API
            // bounds it, so the edge only copies.
            let _ = net::copy(&mut client, &mut api).await;
        }
    });
    Ok(response.map(|_| body::empty()))
}
