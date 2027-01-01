use hyper::{
    Request, Response, StatusCode,
    body::{Body, Incoming},
    client::conn::http1::SendRequest,
    header::{self, HeaderMap, HeaderName, HeaderValue},
    upgrade::{self, OnUpgrade, Upgraded},
};
use hyper_util::rt::TokioIo;

use crate::{
    error::{Error, Result},
    net,
};

const MAX_NOMINATED: usize = 64;

// `Trailer` announces trailer fields end to end, so it is not among them.
const HOP_BY_HOP: [&str; 6] = [
    "connection",
    "proxy-connection",
    "keep-alive",
    "te",
    "transfer-encoding",
    "upgrade",
];

// Fields that a `Connection` header may never nominate for removal, since
// removing them would change how the message is framed or routed.
const FRAMING: [&str; 5] = [
    "host",
    "content-length",
    "transfer-encoding",
    "trailer",
    "upgrade",
];

const RESERVED_PREFIXES: [&str; 2] = ["capsid-", "x-capsid-"];

pub fn requests_upgrade(headers: &HeaderMap, protocol: &str) -> bool {
    headers
        .get(header::UPGRADE)
        .is_some_and(|value| value == protocol)
        && nominations(headers).any(names_upgrade)
}

// Removes an upgrade from the headers and returns its protocol, so that `strip`
// accepts the rest and the next hop can ask for the upgrade itself.
pub fn take_upgrade(headers: &mut HeaderMap) -> Option<HeaderValue> {
    if !nominations(headers).any(names_upgrade) {
        return None;
    }

    let protocol = headers.remove(header::UPGRADE)?;
    let rest = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| {
            let Ok(text) = value.to_str() else {
                // For `strip` to reject.
                return Some(value.clone());
            };
            let others: Vec<_> = text
                .split(',')
                .filter(|name| !names_upgrade(name))
                .collect();
            (!others.is_empty())
                .then(|| HeaderValue::from_str(&others.join(",")).ok())
                .flatten()
        })
        .collect::<Vec<_>>();
    headers.remove(header::CONNECTION);
    for value in rest {
        headers.append(header::CONNECTION, value);
    }
    Some(protocol)
}

fn nominations(headers: &HeaderMap) -> impl Iterator<Item = &str> {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
}

fn names_upgrade(name: &str) -> bool {
    name.trim().eq_ignore_ascii_case("upgrade")
}

pub fn is_hop_by_hop(name: &str) -> bool {
    HOP_BY_HOP.contains(&name)
}

// Removes the headers that only Capsid writes, except those in `kept`: the ones
// that name a caller, and those that pick a script or a durable on a script
// host.
pub fn strip_reserved(headers: &mut HeaderMap, kept: &[&str]) {
    let reserved: Vec<HeaderName> = headers
        .keys()
        .filter(|name| {
            // Some servers read `capsid_caller` as `capsid-caller`.
            let read = name.as_str().replace('_', "-");
            RESERVED_PREFIXES
                .iter()
                .any(|prefix| read.starts_with(prefix))
                && !kept.contains(&name.as_str())
        })
        .cloned()
        .collect();
    for name in reserved {
        headers.remove(name);
    }
}

// Removes the hop-by-hop fields and every field that `Connection` nominates.
// A nomination that cannot be parsed or that names a framing field is
// ambiguous, so the message is rejected rather than forwarded.
pub fn strip(headers: &mut HeaderMap) -> Result<()> {
    let mut nominated = Vec::new();
    for value in headers.get_all(header::CONNECTION) {
        let names = value
            .to_str()
            .map_err(|error| Error::invalid("invalid Connection header").with_source(error))?;
        for name in names.split(',') {
            if nominated.len() >= MAX_NOMINATED {
                return Err(Error::invalid(
                    "the Connection header names too many fields",
                ));
            }

            let name: HeaderName = name.trim().parse().map_err(|error| {
                Error::invalid("the Connection header names an invalid field").with_source(error)
            })?;
            if FRAMING.contains(&name.as_str()) {
                return Err(Error::invalid(format!(
                    "the Connection header must not name {name}"
                )));
            }

            nominated.push(name);
        }
    }

    for name in nominated {
        headers.remove(name);
    }

    for name in HOP_BY_HOP {
        headers.remove(name);
    }
    Ok(())
}

// A switch of protocols that a request asks for, taken out of its headers, so
// that `strip` accepts the rest and the next hop can be asked for it.
pub struct Switch {
    protocol: HeaderValue,

    client: OnUpgrade,
}

impl Switch {
    pub fn take<B>(request: &mut Request<B>) -> Option<Self> {
        let protocol = take_upgrade(request.headers_mut())?;
        Some(Self {
            protocol,
            client: upgrade::on(request),
        })
    }

    pub fn protocol(&self) -> &HeaderValue {
        &self.protocol
    }
}

// The client's and the server's connection once both agreed to a switch, to be
// joined after the client has its response.
pub struct Switched {
    client: OnUpgrade,

    server: OnUpgrade,
}

impl Switched {
    pub async fn streams(self) -> Result<(TokioIo<Upgraded>, TokioIo<Upgraded>)> {
        let (client, server) = tokio::try_join!(self.client, self.server)
            .map_err(|error| Error::internal("HTTP upgrade failed").with_source(error))?;
        Ok((TokioIo::new(client), TokioIo::new(server)))
    }

    // Joins the connections as `net::relay` does.
    pub async fn relay(self) -> Result<()> {
        let (mut client, mut server) = self.streams().await?;
        Ok(net::relay(&mut client, &mut server).await?)
    }
}

// Sends a request whose headers `strip` cleaned on a connection of
// `net::handshake`, asking for the switch that was taken from it, and readies
// the response for the client. A broken request body is invalid input; a
// server that closes the connection is busy.
pub async fn forward_upgrade<B>(
    mut request: Request<B>,
    switch: Option<Switch>,
    sender: &mut SendRequest<B>,
) -> Result<(Response<Incoming>, Option<Switched>)>
where
    B: Body + 'static,
{
    if let Some(switch) = &switch {
        announce(request.headers_mut(), &switch.protocol);
    }

    let mut response = sender.send_request(request).await.map_err(|error| {
        if error.is_user() {
            Error::invalid("the request body broke off").with_source(error)
        } else {
            Error::busy("the server closed the request").with_source(error)
        }
    })?;
    let switched = switched(&mut response, switch)?;
    Ok((response, switched))
}

// Readies a server's response for the client whose request asked for `switch`.
// A server that switched names the protocol it chose; one that switches
// without being asked is refused.
pub fn switched(
    response: &mut Response<Incoming>,
    switch: Option<Switch>,
) -> Result<Option<Switched>> {
    let invalid = |error: Error| {
        Error::internal("the server's response has invalid headers").with_source(error)
    };
    // A server may advertise a protocol in an ordinary response.
    let chosen = take_upgrade(response.headers_mut());
    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        strip(response.headers_mut()).map_err(invalid)?;
        return Ok(None);
    }

    let Some(Switch { protocol, client }) = switch else {
        return Err(Error::internal(
            "the server switched protocols without being asked",
        ));
    };
    let server = upgrade::on(&mut *response);
    strip(response.headers_mut()).map_err(invalid)?;
    announce(response.headers_mut(), &chosen.unwrap_or(protocol));
    Ok(Some(Switched { client, server }))
}

// The fields belong to one hop, so each hop writes its own.
pub fn announce(headers: &mut HeaderMap, protocol: &HeaderValue) {
    headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert(header::UPGRADE, protocol.clone());
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_strip_removes_nominated_fields_and_rejects_framing_nominations() -> Result {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONNECTION,
            HeaderValue::from_static("x-trace, keep-alive"),
        );
        headers.insert("x-trace", HeaderValue::from_static("1"));
        headers.insert("keep-alive", HeaderValue::from_static("timeout=5"));
        headers.insert(header::ACCEPT, HeaderValue::from_static("*/*"));
        strip(&mut headers)?;
        assert_eq!(headers.len(), 1);
        assert!(headers.contains_key(header::ACCEPT));
        let mut framing = HeaderMap::new();
        framing.insert(
            header::CONNECTION,
            HeaderValue::from_static("content-length"),
        );
        assert!(strip(&mut framing).is_err());
        Ok(())
    }
}
