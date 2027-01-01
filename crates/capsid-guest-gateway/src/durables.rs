use std::{error::Error as StdError, future::Future, pin::Pin};

use axum::{
    body::{Body as AxumBody, Bytes},
    http::{HeaderMap, HeaderValue, Request, Response},
};
use capsid_client::Attachment;
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_host::net::{self, body, hop};
use capsid_model::{
    DurableClassId, NodeId,
    durable::{CLASS_HEADER, KEY_HEADER, METHOD_HEADER, ObjectCall, SandboxCall},
    private_network::{CALLER_HEADER, Endpoint},
};
use hyper::body::{Body, Incoming};

// As much as a durable takes in one request through a worker or the API.
pub const MAX_REQUEST_BYTES: u64 = 32 * MIB;

pub type Opening<'a> = Pin<Box<dyn Future<Output = Result<Attachment>> + Send + 'a>>;

// The way from a worker to the owners of durable shards: the control port of
// a script host on this worker, or the worker of one on another.
pub trait Owners: Send + Sync + 'static {
    // A stream that takes one HTTP/1 request for the object `call` names,
    // which `owner` holds. It fails when the owner's worker no longer has the
    // shard at the call's generation, before anything is sent.
    fn open(&self, owner: Endpoint, call: ObjectCall) -> Opening<'_>;

    // A stream that takes one HTTP/1 request for the sandbox of `call`'s
    // key, which runs on `node`. It fails when the sandbox no longer runs
    // there at the call's generation.
    fn open_sandbox(&self, node: NodeId, call: SandboxCall) -> Opening<'_>;
}

// Who sends a request to an object, which decides the headers it may set.
#[derive(Debug, Clone, Copy)]
pub enum Sender<'a> {
    // A client outside the cluster, whom the edge named: it reaches the
    // object's `fetch` only.
    Edge,

    // Another worker, which named the script or the sandbox there that calls.
    Worker,

    // A script, a sandbox, or whoever uses the API, by the name that
    // `capsid-caller` gives the object. It may call the object's methods.
    Caller(&'a str),
}

// Addresses a request to the object `key` of `class`: removes the headers that
// the sender may not set, and sets the class, the key, and the caller.
pub fn address(
    headers: &mut HeaderMap,
    class: DurableClassId,
    key: &str,
    sender: Sender<'_>,
) -> Result<()> {
    hop::strip(headers)?;
    let kept: &[&str] = match sender {
        Sender::Edge => &[CALLER_HEADER],
        Sender::Worker => &[CALLER_HEADER, METHOD_HEADER],
        Sender::Caller(_) => &[METHOD_HEADER],
    };
    hop::strip_reserved(headers, kept);

    let value = |text: &str| {
        HeaderValue::from_str(text)
            .map_err(|error| Error::invalid("invalid durable header").with_source(error))
    };
    headers.insert(CLASS_HEADER, value(&class.to_string())?);
    headers.insert(KEY_HEADER, value(key)?);
    if let Sender::Caller(name) = sender {
        headers.insert(CALLER_HEADER, value(name)?);
    }
    Ok(())
}

// Sends one request on `stream` and returns the response as it arrives; a
// response that switches protocols carries the upgraded stream.
pub async fn send<B>(stream: Attachment, request: Request<B>) -> Result<Response<Incoming>>
where
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
{
    let mut sender = net::handshake(stream)
        .await
        .map_err(|error| Error::busy("the durable's host did not answer").with_source(error))?;
    sender
        .send_request(request.map(body::passed))
        .await
        .map_err(|error| Error::busy("the durable's host closed the request").with_source(error))
}

// The durable's response as the caller gets it, without the headers of its
// hop.
pub fn received(response: Response<Incoming>) -> Result<Response<AxumBody>> {
    let (mut parts, incoming) = response.into_parts();
    hop::strip(&mut parts.headers)?;
    Ok(Response::from_parts(parts, AxumBody::new(incoming)))
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderName;
    use capsid_core::testing::Result;

    use super::*;

    fn headers() -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            (CLASS_HEADER, "other"),
            (KEY_HEADER, "other-key"),
            ("x_capsid_durable_key", "sneaky"),
            (METHOD_HEADER, "post"),
            (CALLER_HEADER, "key/admin"),
            ("capsid_caller", "key/admin"),
            ("connection", "close"),
            ("x-room", "lobby"),
        ] {
            headers.append(
                HeaderName::from_static(name),
                HeaderValue::from_static(value),
            );
        }
        headers
    }

    #[test]
    fn test_only_the_worker_names_the_object_a_request_reaches() -> Result {
        let class = DurableClassId::new();
        let mut edge = headers();
        address(&mut edge, class, "room-1", Sender::Edge)?;
        assert_eq!(
            edge.get(CLASS_HEADER),
            Some(&HeaderValue::from_str(&class.to_string())?)
        );
        assert_eq!(edge.get_all(KEY_HEADER).iter().count(), 1);
        assert_eq!(
            edge.get(KEY_HEADER),
            Some(&HeaderValue::from_static("room-1"))
        );
        assert!(edge.get("x_capsid_durable_key").is_none());
        assert!(edge.get(METHOD_HEADER).is_none());
        assert!(edge.get("connection").is_none());
        assert_eq!(edge.get("x-room"), Some(&HeaderValue::from_static("lobby")));

        let mut called = headers();
        address(&mut called, class, "room-1", Sender::Caller("script/front"))?;
        assert_eq!(
            called.get(METHOD_HEADER),
            Some(&HeaderValue::from_static("post"))
        );
        assert_eq!(
            called.get(KEY_HEADER),
            Some(&HeaderValue::from_static("room-1"))
        );
        assert_eq!(
            called.get(CALLER_HEADER),
            Some(&HeaderValue::from_static("script/front"))
        );
        assert!(called.get("capsid_caller").is_none());

        address(&mut called, class, "room-1", Sender::Worker)?;
        assert_eq!(
            called.get(CALLER_HEADER),
            Some(&HeaderValue::from_static("script/front"))
        );
        Ok(())
    }
}
