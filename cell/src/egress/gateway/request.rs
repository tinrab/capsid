//! Canonical routing and hop-header removal before any upstream side effect.

use std::io;

use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Uri, header};

use crate::egress::access::{BrokerRoute, Destination, Operation};
use crate::egress::grants::Target;

#[cfg(test)]
mod tests;

pub(super) struct Prepared {
    pub target: Target,
    pub destination: Destination,
    pub headers: HeaderMap,
    pub origin: Uri,
    pub tunnel: bool,
    pub broker: Option<BrokerRoute>,
}

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "invalid or ambiguous gateway request",
    )
}

pub(super) fn strip_hop(headers: &mut HeaderMap) -> io::Result<()> {
    let mut nominated = Vec::new();
    for value in headers.get_all(header::CONNECTION) {
        for name in value.to_str().map_err(|_| invalid())?.split(',') {
            if nominated.len() >= 64 {
                return Err(invalid());
            }
            let name: HeaderName = name.trim().parse().map_err(|_| invalid())?;
            if matches!(
                name.as_str(),
                "host" | "content-length" | "transfer-encoding" | "trailer" | "upgrade"
            ) {
                return Err(invalid());
            }
            nominated.push(name);
        }
    }
    for name in nominated {
        headers.remove(name);
    }
    for name in [
        "connection",
        "proxy-connection",
        "keep-alive",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        "proxy-authorization",
        "proxy-authenticate",
        "forwarded",
        "x-forwarded-for",
        "x-forwarded-host",
        "x-forwarded-proto",
    ] {
        headers.remove(name);
    }
    Ok(())
}

fn validate<'a>(uri: &Uri, headers: &'a HeaderMap) -> io::Result<&'a str> {
    let length = headers.iter().try_fold(0usize, |sum, (name, value)| {
        sum.checked_add(name.as_str().len() + value.len() + 4)
            .ok_or_else(invalid)
    })?;
    if headers.len() > 64
        || length > 16 * 1024
        || uri.to_string().len() > 8 * 1024
        || headers.contains_key(header::UPGRADE)
        || headers.contains_key(header::TRAILER)
    {
        return Err(invalid());
    }
    let mut hosts = headers.get_all(header::HOST).iter();
    let host = hosts
        .next()
        .ok_or_else(invalid)?
        .to_str()
        .map_err(|_| invalid())?;
    if hosts.next().is_some() {
        return Err(invalid());
    }
    let mut lengths = headers.get_all(header::CONTENT_LENGTH).iter();
    if let Some(length) = lengths.next() {
        let length = length.to_str().map_err(|_| invalid())?;
        let parsed: u64 = length.parse().map_err(|_| invalid())?;
        if parsed.to_string() != length
            || lengths.next().is_some()
            || headers.contains_key(header::TRANSFER_ENCODING)
        {
            return Err(invalid());
        }
    }
    Ok(host)
}

pub(super) fn prepare(method: &Method, uri: &Uri, headers: &HeaderMap) -> io::Result<Prepared> {
    let host = validate(uri, headers)?;
    let tunnel = method == Method::CONNECT;
    let destination = if tunnel {
        if headers.contains_key(header::CONTENT_LENGTH)
            || headers.contains_key(header::TRANSFER_ENCODING)
        {
            return Err(invalid());
        }
        let target = Destination::authority(&uri.to_string(), None)?;
        if Destination::authority(host, Some(target.port))? != target {
            return Err(invalid());
        }
        target
    } else {
        Destination::http_target(&uri.to_string(), host)?
    };
    let origin: Uri = uri
        .path_and_query()
        .map_or("/", |path| path.as_str())
        .parse()
        .map_err(|_| invalid())?;
    let mut headers = headers.clone();
    strip_hop(&mut headers)?;
    headers.insert(
        header::HOST,
        HeaderValue::from_str(&format!(
            "{}:{}",
            destination.host.as_str(),
            destination.port
        ))
        .map_err(|_| invalid())?,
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

pub(super) fn prepare_broker(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    routes: &std::collections::BTreeMap<String, BrokerRoute>,
) -> io::Result<Prepared> {
    let host = validate(uri, headers)?;
    if host != super::PROXY_ADDRESS
        || uri.scheme().is_some()
        || uri.authority().is_some()
        || method == Method::CONNECT
    {
        return Err(invalid());
    }
    let (alias, path) = uri
        .path()
        .strip_prefix("/broker/")
        .and_then(|path| path.split_once('/'))
        .ok_or_else(invalid)?;
    crate::egress::access::validate_name(alias)?;
    let route = routes
        .get(alias)
        .ok_or_else(|| io::Error::new(io::ErrorKind::PermissionDenied, "broker route denied"))?;
    let path = format!("/{path}");
    if !route
        .methods
        .iter()
        .any(|allowed| allowed == method.as_str())
        || !route.paths.contains(&path)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "broker method or path denied",
        ));
    }
    let mut filtered = headers.clone();
    strip_hop(&mut filtered)?;
    // A deliberately small request capability. Unknown caller fields cannot
    // override authentication, routing, account selection, or upstream identity.
    let mut headers = HeaderMap::new();
    for name in [header::ACCEPT, header::CONTENT_TYPE, header::CONTENT_LENGTH] {
        for value in filtered.get_all(&name) {
            headers.append(name.clone(), value.clone());
        }
    }
    for name in &route.request_headers {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?;
        for value in filtered.get_all(&name) {
            headers.append(name.clone(), value.clone());
        }
    }
    headers.insert(
        header::HOST,
        HeaderValue::from_str(&format!(
            "{}:{}",
            route.upstream.host.as_str(),
            route.upstream.port
        ))
        .map_err(|_| invalid())?,
    );
    headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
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
        origin: origin.parse().map_err(|_| invalid())?,
        tunnel: false,
        broker: Some(route.clone()),
    })
}
