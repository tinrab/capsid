use std::collections::BTreeMap;

use capsid_model::SecretId;
use capsid_protocol::network::PROXY_ADDRESS;

use super::*;
use crate::gateway::broker::response_headers;

fn routes() -> Result<BTreeMap<String, BrokerRoute>> {
    let route: BrokerRoute = serde_json::from_value(serde_json::json!({
        "upstream":{"host":"api.example.com","port":443}, "methods":["POST"],"paths":["/v1/messages"],
        "secret":{"id":SecretId::new(),"revision":1},"credential_header":"authorization", "credential_prefix":"Bearer ",
        "request_headers":["anthropic-version"], "response_headers":["request-id"],
        "limits":{"concurrent":2,"requests":10,"bytes":32768,"lifetime_ms":60000,"idle_ms":10000}
    }))?;
    route.validate()?;
    Ok(BTreeMap::from([("api".into(), route)]))
}

#[test]
fn test_broker_rewrites_only_the_granted_route_and_removes_caller_authority() -> Result {
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, HeaderValue::from_static(PROXY_ADDRESS));
    for (name, value) in [
        ("authorization", "caller"),
        ("x-api-key", "caller"),
        ("cookie", "session=caller"),
        ("x-original-url", "http://metadata.invalid"),
        ("forwarded", "host=metadata.invalid"),
        ("accept", "text/event-stream"),
        ("anthropic-version", "2023-06-01"),
        ("anthropic-beta", "unlisted"),
    ] {
        headers.insert(
            HeaderName::from_bytes(name.as_bytes())?,
            HeaderValue::from_static(value),
        );
    }
    let prepared = prepare_broker(
        &Method::POST,
        &"/broker/api/v1/messages?stream=true".parse()?,
        &headers,
        &routes()?,
        PROXY_ADDRESS,
    )?;
    assert_eq!(prepared.destination.host.as_str(), "api.example.com");
    assert_eq!(prepared.origin, "/v1/messages?stream=true");
    assert_eq!(prepared.headers[header::HOST], "api.example.com:443");
    assert_eq!(prepared.headers[header::ACCEPT], "text/event-stream");
    // Only the route's listed headers pass besides the fixed few.
    assert_eq!(prepared.headers["anthropic-version"], "2023-06-01");
    assert!(!prepared.headers.contains_key("anthropic-beta"));
    for name in [
        "authorization",
        "x-api-key",
        "cookie",
        "x-original-url",
        "forwarded",
    ] {
        assert!(!prepared.headers.contains_key(name));
    }
    assert_eq!(
        prepared.target,
        Target::Broker {
            route: "api".into(),
            method: "POST".into(),
            path: "/v1/messages".into()
        }
    );
    Ok(())
}

#[test]
fn test_a_route_that_lists_a_fixed_header_passes_it_once() -> Result {
    let listed = |names: &[&str]| names.iter().map(|&name| name.into()).collect();
    let mut routes = routes()?;
    let route = routes.get_mut("api").ok_or("the route is missing")?;
    route.request_headers = listed(&["content-type", "accept", "anthropic-version"]);
    route.response_headers = listed(&["cache-control", "request-id"]);
    route.validate()?;
    let mut headers = HeaderMap::new();
    for (name, value) in [
        ("host", PROXY_ADDRESS),
        ("accept", "text/html"),
        ("content-type", "application/json"),
        ("anthropic-version", "2023-06-01"),
    ] {
        headers.append(name, HeaderValue::from_static(value));
    }
    // A header that the guest sends twice still passes twice.
    headers.append("accept", HeaderValue::from_static("text/plain"));
    let uri = "/broker/api/v1/messages".parse()?;
    let sent = prepare_broker(&Method::POST, &uri, &headers, &routes, PROXY_ADDRESS)?.headers;
    let count = |name: &str| sent.get_all(name).iter().count();
    assert_eq!(count("accept"), 2);
    assert_eq!(count("content-type"), 1);
    assert_eq!(count("anthropic-version"), 1);

    let mut reply = HeaderMap::new();
    reply.insert("cache-control", HeaderValue::from_static("no-store"));
    reply.insert("request-id", HeaderValue::from_static("r1"));
    let passed = response_headers(&reply, &routes["api"]);
    assert_eq!(passed, reply);
    assert_eq!(passed.get_all("cache-control").iter().count(), 1);
    Ok(())
}

#[test]
fn test_broker_denies_encoded_paths_unknown_routes_methods_and_authority_overrides() -> Result {
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, HeaderValue::from_static(PROXY_ADDRESS));
    let routes = routes()?;
    for path in [
        "/broker/other/v1/messages",
        "/broker/api/v1%2fmessages",
        "/broker/api/../v1/messages",
        "/broker/api//v1/messages",
        "http://172.30.0.1:3128/broker/api/v1/messages",
    ] {
        assert!(
            prepare_broker(
                &Method::POST,
                &path.parse()?,
                &headers,
                &routes,
                PROXY_ADDRESS
            )
            .is_err()
        );
    }
    assert!(
        prepare_broker(
            &Method::DELETE,
            &"/broker/api/v1/messages".parse()?,
            &headers,
            &routes,
            PROXY_ADDRESS
        )
        .is_err()
    );
    headers.insert(header::HOST, HeaderValue::from_static("api.example.com"));
    assert!(
        prepare_broker(
            &Method::POST,
            &"/broker/api/v1/messages".parse()?,
            &headers,
            &routes,
            PROXY_ADDRESS
        )
        .is_err()
    );
    Ok(())
}

use capsid_core::testing::Result;

#[test]
fn test_proxy_target_uses_a_canonical_origin_authority_and_strips_proxy_and_forwarding_headers()
-> Result {
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, HeaderValue::from_static("EXAMPLE.com"));
    headers.insert(
        "proxy-authorization",
        HeaderValue::from_static("private caller token"),
    );
    headers.insert(
        "x-forwarded-host",
        HeaderValue::from_static("metadata.invalid"),
    );
    headers.insert(
        header::CONNECTION,
        HeaderValue::from_static("keep-alive, x-hop"),
    );
    headers.insert("x-hop", HeaderValue::from_static("not end to end"));
    let prepared = prepare(
        &Method::GET,
        &"http://example.com/path?q=opaque".parse()?,
        &headers,
    )?;
    assert_eq!(prepared.origin, "/path?q=opaque");
    assert_eq!(prepared.headers[header::HOST], "example.com:80");
    for header in ["proxy-authorization", "x-forwarded-host", "x-hop"] {
        assert!(!prepared.headers.contains_key(header));
    }
    Ok(())
}

#[test]
fn test_ambiguous_host_fields_framing_and_upgrade_tokens_are_rejected() -> Result {
    let uri: Uri = "http://example.com/".parse()?;
    let mut baseline = HeaderMap::new();
    baseline.insert(header::HOST, HeaderValue::from_static("example.com"));
    for (name, value) in [
        ("host", "other.example.com"),
        ("upgrade", "websocket"),
        ("connection", "upgrade"),
        ("connection", "host"),
        ("trailer", "authorization"),
        ("content-length", "0, 1"),
    ] {
        let mut headers = baseline.clone();
        headers.append(
            HeaderName::from_bytes(name.as_bytes())?,
            HeaderValue::from_str(value)?,
        );
        assert!(
            prepare(&Method::GET, &uri, &headers).is_err(),
            "accepted {name}"
        );
    }
    let mut headers = baseline;
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("1"));
    headers.insert(
        header::TRANSFER_ENCODING,
        HeaderValue::from_static("chunked"),
    );
    assert!(prepare(&Method::POST, &uri, &headers).is_err());
    Ok(())
}

#[test]
fn test_connect_requires_an_exact_matching_authority_without_a_request_body() -> Result {
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, HeaderValue::from_static("example.com"));
    let prepared = prepare(&Method::CONNECT, &"example.com:443".parse()?, &headers)?;
    assert_eq!(prepared.handling, Handling::Tunnel);
    assert_eq!(
        prepared.destination,
        Destination::authority("example.com:443", None)?
    );
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
    assert!(prepare(&Method::CONNECT, &"example.com:443".parse()?, &headers).is_err());
    Ok(())
}
