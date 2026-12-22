use std::num::NonZeroU64;

use capsid_core::testing::Result;
use capsid_model::SecretId;

use super::*;

pub(crate) fn limits() -> Limits {
    Limits {
        concurrent: 4,
        requests: 100,
        bytes: 1_048_576,
        lifetime_seconds: 300,
        idle_seconds: 30,
    }
}

#[test]
fn test_authorities_reject_aliases_and_non_dns_targets() {
    for authority in [
        "localhost:80",
        "127.0.0.1:80",
        "127.1:80",
        "0x7f000001:80",
        "[::1]:80",
        "user@example.com:80",
        "example.com.:80",
        "*.example.com:80",
        "example.com:080",
        "example.com:+80",
        "example.com:0",
        "example.com:65536",
        "example.com:80:90",
        "example.com/path:80",
        "example.com%00:80",
        "example.com:80 ",
        " example.com:80",
        "example..com:80",
        "-example.com:80",
    ] {
        assert!(
            Destination::authority(authority, None).is_err(),
            "accepted {authority}"
        );
    }
}

#[test]
fn test_forward_requests_require_matching_canonical_authority() -> Result {
    let target = Destination::http_target("http://EXAMPLE.com/a?b=c", "example.com:80")?;
    assert_eq!(target, Destination::authority("example.com:80", None)?);
    for (uri, host) in [
        ("https://example.com/a", "example.com"),
        ("http://example.com/a", "other.example.com"),
        ("http://example.com:81/a", "example.com"),
        ("http://user@example.com/a", "example.com"),
        ("http://example.com/a#fragment", "example.com"),
        ("/a", "example.com"),
    ] {
        assert!(
            Destination::http_target(uri, host).is_err(),
            "accepted {uri} with {host}"
        );
    }
    Ok(())
}

#[test]
fn test_deserialization_validates_hostname_before_policy_matching() {
    let value = serde_json::json!({"host":"127.0.0.1","port":80});
    assert!(serde_json::from_value::<Destination>(value).is_err());
}

#[test]
fn test_permissions_are_exact_and_operation_specific() -> Result {
    let destination = Destination::authority("example.com:443", None)?;
    let permission = Permission {
        destination: destination.clone(),
        operation: Operation::Connect,
    };
    let mut policy = Policy {
        brokers: Default::default(),
        permissions: vec![permission.clone()],
        limits: limits(),
    };
    policy.validate()?;
    assert!(policy.permits(&destination, Operation::Connect));
    assert!(!policy.permits(&destination, Operation::Http));
    assert!(!policy.permits(
        &Destination::authority("sub.example.com:443", None)?,
        Operation::Connect
    ));
    policy.permissions.push(permission);
    assert!(policy.validate().is_err());
    Ok(())
}

#[test]
fn test_limits_reject_unbounded_and_inconsistent_allowances() {
    let valid = limits();
    for invalid_limits in [
        Limits {
            concurrent: 0,
            ..valid.clone()
        },
        Limits {
            requests: u64::MAX,
            ..valid.clone()
        },
        Limits {
            bytes: 0,
            ..valid.clone()
        },
        Limits {
            lifetime_seconds: 0,
            ..valid.clone()
        },
        Limits {
            idle_seconds: 301,
            ..valid
        },
    ] {
        assert!(invalid_limits.validate().is_err());
    }
}

#[test]
fn test_broker_routes_reject_path_aliases_and_header_injection() -> Result {
    let route = BrokerRoute {
        upstream: Destination::authority("api.example.com:443", None)?,
        methods: vec!["POST".into()],
        paths: vec!["/v1/messages".into()],
        secret: SecretReference {
            id: SecretId::new(),
            revision: NonZeroU64::MIN,
        },
        credential_header: "authorization".into(),
        credential_prefix: "Bearer ".into(),
        request_headers: Vec::new(),
        response_headers: Vec::new(),
        limits: limits(),
    };
    route.validate()?;
    for path in [
        "//other.example/a",
        "/v1/../admin",
        "/v1/%2e%2e/admin",
        "/v1/messages?key=a",
        "/v1\\admin",
    ] {
        let mut changed = route.clone();
        changed.paths = vec![path.into()];
        assert!(changed.validate().is_err(), "accepted {path}");
    }
    let mut changed = route.clone();
    changed.credential_prefix = "Bearer\r\nX-Injected: yes".into();
    assert!(changed.validate().is_err());
    let mut passing = route.clone();
    passing.request_headers = vec!["anthropic-version".into(), "anthropic-beta".into()];
    passing.response_headers = vec!["request-id".into(), "x-should-retry".into()];
    passing.validate()?;
    // Pass-through can never carry credentials, cookies, routing, or framing.
    for name in [
        "authorization",
        "x-api-key",
        "cookie",
        "set-cookie",
        "host",
        "forwarded",
        "x-forwarded-for",
        "proxy-authorization",
        "transfer-encoding",
        "Anthropic-Version",
        "x\r\ninjected",
        "",
    ] {
        let mut changed = route.clone();
        changed.request_headers = vec![name.into()];
        assert!(
            changed.validate().is_err(),
            "accepted request header {name:?}"
        );
        let mut changed = route.clone();
        changed.response_headers = vec![name.into()];
        assert!(
            changed.validate().is_err(),
            "accepted response header {name:?}"
        );
    }
    let mut changed = route;
    changed.credential_header = "x-api-key".into();
    changed.request_headers = vec!["x-api-key".into()];
    assert!(changed.validate().is_err());
    Ok(())
}
