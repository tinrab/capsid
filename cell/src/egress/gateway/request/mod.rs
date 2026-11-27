use std::collections::BTreeMap;

use cell_host::net::hop;
use cell_model::NAME;
use hyper::{
    Method, Uri,
    header::{self, HeaderMap, HeaderName, HeaderValue},
};

use crate::{
    egress::{
        access::{BrokerRoute, Destination, Operation},
        grants::Target,
    },
    error::{Error, Result},
};

const MAX_HEADERS: usize = 64;
const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_URI_BYTES: usize = 8 * 1024;
const AMBIGUOUS: &str = "invalid or ambiguous gateway request";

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
    pub target: Target,
    pub destination: Destination,
    pub headers: HeaderMap,
    pub origin: Uri,
    pub tunnel: bool,
    pub broker: Option<BrokerRoute>,
}

fn ambiguous() -> Error {
    Error::invalid(AMBIGUOUS)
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
        .map_err(|_| ambiguous())?;
    if hosts.next().is_some() {
        return Err(ambiguous());
    }

    let mut lengths = headers.get_all(header::CONTENT_LENGTH).iter();
    if let Some(length) = lengths.next() {
        let length = length.to_str().map_err(|_| ambiguous())?;
        let parsed: u64 = length.parse().map_err(|_| ambiguous())?;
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
    let tunnel = method == Method::CONNECT;
    let destination = if tunnel {
        if headers.contains_key(header::CONTENT_LENGTH)
            || headers.contains_key(header::TRANSFER_ENCODING)
        {
            return Err(ambiguous());
        }

        let target = Destination::authority(&uri.to_string(), None)?;
        if Destination::authority(host, Some(target.port))? != target {
            return Err(ambiguous());
        }
        target
    } else {
        Destination::http_target(&uri.to_string(), host)?
    };
    let origin: Uri = uri
        .path_and_query()
        .map_or("/", |path| path.as_str())
        .parse()
        .map_err(|_| ambiguous())?;
    let mut headers = headers.clone();
    strip_hop(&mut headers)?;
    headers.insert(
        header::HOST,
        HeaderValue::from_str(&format!(
            "{}:{}",
            destination.host.as_str(),
            destination.port
        ))
        .map_err(|_| ambiguous())?,
    );
    headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
    Ok(Prepared {
        target: Target::Proxy {
            destination: destination.clone(),
            operation: if tunnel {
                Operation::Connect
            } else {
                Operation::Http
            },
        },
        destination,
        headers,
        origin,
        tunnel,
        broker: None,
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
        origin: origin.parse().map_err(|_| ambiguous())?,
        tunnel: false,
        broker: Some(route.clone()),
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
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| ambiguous())?;
        for value in filtered.get_all(&name) {
            allowed.append(name.clone(), value.clone());
        }
    }

    allowed.insert(
        header::HOST,
        HeaderValue::from_str(&format!(
            "{}:{}",
            route.upstream.host.as_str(),
            route.upstream.port
        ))
        .map_err(|_| ambiguous())?,
    );
    allowed.insert(header::CONNECTION, HeaderValue::from_static("close"));
    Ok(allowed)
}

#[cfg(test)]
mod tests;
