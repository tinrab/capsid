use std::collections::BTreeMap;

use capsid_core::units::{KIB, bytes_usize};
use capsid_host::net::hop;
use capsid_model::NAME;
use hyper::{
    Method, Uri,
    header::{self, HeaderMap, HeaderName, HeaderValue},
};

use crate::{
    access::{BrokerRoute, Destination, Operation},
    error::{Error, Result},
    grants::Target,
};

pub(crate) const MAX_HEADERS: usize = 64;

const MAX_HEADER_BYTES: usize = bytes_usize(16 * KIB);

const MAX_URI_BYTES: usize = bytes_usize(8 * KIB);

// Proxy credentials and client-supplied forwarding claims stop at the gateway,
// and so do trailers, which it does not forward.
const PROXY_ONLY: [&str; 7] = [
    "trailer",
    "proxy-authorization",
    "proxy-authenticate",
    "forwarded",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
];

pub(crate) struct Prepared {
    pub(crate) target: Target,

    pub(crate) destination: Destination,

    pub(crate) headers: HeaderMap,

    pub(crate) origin: Uri,

    pub(crate) handling: Handling,
}

// What the gateway does with a request once its destination answers.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Handling {
    Forward,

    Tunnel,

    // Forwards it over TLS with the credential of the route.
    Broker(Box<BrokerRoute>),
}

fn ambiguous() -> Error {
    Error::invalid("invalid or ambiguous gateway request")
}

pub(crate) fn strip_hop(headers: &mut HeaderMap) -> Result<()> {
    hop::strip(headers)?;
    for name in PROXY_ONLY {
        headers.remove(name);
    }
    Ok(())
}

fn checked_host<'a>(uri: &Uri, headers: &'a HeaderMap) -> Result<&'a str> {
    let length = headers.iter().try_fold(0usize, |sum, (name, value)| {
        sum.checked_add(name.as_str().len() + value.len() + 4)
            .ok_or_else(ambiguous)
    })?;
    if headers.len() > MAX_HEADERS
        || length > MAX_HEADER_BYTES
        || uri.to_string().len() > MAX_URI_BYTES
        || headers.contains_key(header::UPGRADE)
        || headers.contains_key(header::TRAILER)
    {
        return Err(ambiguous());
    }

    let mut hosts = headers.get_all(header::HOST).iter();
    let host = hosts
        .next()
        .ok_or_else(ambiguous)?
        .to_str()
        .map_err(|error| ambiguous().with_source(error))?;
    if hosts.next().is_some() {
        return Err(ambiguous());
    }

    let mut lengths = headers.get_all(header::CONTENT_LENGTH).iter();
    if let Some(length) = lengths.next() {
        let length = length
            .to_str()
            .map_err(|error| ambiguous().with_source(error))?;
        let parsed: u64 = length
            .parse()
            .map_err(|error| ambiguous().with_source(error))?;
        if parsed.to_string() != length
            || lengths.next().is_some()
            || headers.contains_key(header::TRANSFER_ENCODING)
        {
            return Err(ambiguous());
        }
    }
    Ok(host)
}

pub(crate) fn prepare(method: &Method, uri: &Uri, headers: &HeaderMap) -> Result<Prepared> {
    let host = checked_host(uri, headers)?;
    let (destination, operation, handling) = if method == Method::CONNECT {
        if headers.contains_key(header::CONTENT_LENGTH)
            || headers.contains_key(header::TRANSFER_ENCODING)
        {
            return Err(ambiguous());
        }

        let target = Destination::authority(&uri.to_string(), None)?;
        if Destination::authority(host, Some(target.port))? != target {
            return Err(ambiguous());
        }
        (target, Operation::Connect, Handling::Tunnel)
    } else {
        (
            Destination::http_target(&uri.to_string(), host)?,
            Operation::Http,
            Handling::Forward,
        )
    };
    let origin: Uri = uri
        .path_and_query()
        .map_or("/", |path| path.as_str())
        .parse()
        .map_err(|error| ambiguous().with_source(error))?;
    let mut headers = headers.clone();
    strip_hop(&mut headers)?;
    headers.insert(header::HOST, destination.host_header()?);
    headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
    Ok(Prepared {
        target: Target::Proxy {
            destination: destination.clone(),
            operation,
        },
        destination,
        headers,
        origin,
        handling,
    })
}

pub(crate) fn prepare_broker(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    routes: &BTreeMap<String, BrokerRoute>,
    proxy: &str,
) -> Result<Prepared> {
    let host = checked_host(uri, headers)?;
    if host != proxy
        || uri.scheme().is_some()
        || uri.authority().is_some()
        || method == Method::CONNECT
    {
        return Err(ambiguous());
    }

    let (alias, route, path) = broker_route(method, uri, routes)?;
    let headers = broker_headers(headers, route)?;
    let origin = if let Some(query) = uri.query() {
        format!("{path}?{query}")
    } else {
        path.clone()
    };
    Ok(Prepared {
        target: Target::Broker {
            route: alias.into(),
            method: method.as_str().into(),
            path,
        },
        destination: route.upstream.clone(),
        headers,
        origin: origin
            .parse()
            .map_err(|error| ambiguous().with_source(error))?,
        handling: Handling::Broker(Box::new(route.clone())),
    })
}

// The route named by `/broker/<alias>/<path>`, if it allows the method and path.
fn broker_route<'a, 'u>(
    method: &Method,
    uri: &'u Uri,
    routes: &'a BTreeMap<String, BrokerRoute>,
) -> Result<(&'u str, &'a BrokerRoute, String)> {
    let (alias, path) = uri
        .path()
        .strip_prefix("/broker/")
        .and_then(|path| path.split_once('/'))
        .ok_or_else(ambiguous)?;
    NAME.validate(alias)?;
    let route = routes
        .get(alias)
        .ok_or_else(|| Error::denied("broker route denied"))?;
    let path = format!("/{path}");
    if !route
        .methods
        .iter()
        .any(|allowed| allowed == method.as_str())
        || !route.paths.contains(&path)
    {
        return Err(Error::denied("broker method or path denied"));
    }
    Ok((alias, route, path))
}

// A deliberately small request capability. Unknown caller fields cannot
// override authentication, routing, account selection, or upstream identity.
fn broker_headers(headers: &HeaderMap, route: &BrokerRoute) -> Result<HeaderMap> {
    let mut filtered = headers.clone();
    strip_hop(&mut filtered)?;
    let mut allowed = HeaderMap::new();
    for name in [header::ACCEPT, header::CONTENT_TYPE, header::CONTENT_LENGTH] {
        for value in filtered.get_all(&name) {
            allowed.append(name.clone(), value.clone());
        }
    }

    for name in &route.request_headers {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|error| ambiguous().with_source(error))?;
        // A route may list one of the fixed names, which is there already.
        if allowed.contains_key(&name) {
            continue;
        }

        for value in filtered.get_all(&name) {
            allowed.append(name.clone(), value.clone());
        }
    }

    allowed.insert(header::HOST, route.upstream.host_header()?);
    allowed.insert(header::CONNECTION, HeaderValue::from_static("close"));
    Ok(allowed)
}

#[cfg(test)]
mod tests;
