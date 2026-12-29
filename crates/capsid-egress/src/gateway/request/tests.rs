use std::collections::BTreeMap;

use capsid_model::SecretId;
use capsid_protocol::network::PROXY_ADDRESS;
use hyper::header::HeaderName;

use super::*;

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
