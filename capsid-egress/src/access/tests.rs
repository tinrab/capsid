use capsid_core::testing::Result;

use super::*;

pub(crate) fn limits() -> Limits {
    Limits {
        concurrent: 4,
        requests: 100,
        bytes: 1_048_576,
        lifetime_ms: 300_000,
        idle_ms: 30_000,
    }
}

#[test]
fn test_permissions_cover_only_what_they_name() -> Result {
    let destination = Destination::authority("example.com:443", None)?;
    let permission = Permission {
        destination: destination.clone().into(),
        operation: Operation::Connect,
    };
    let mut policy = Policy {
        brokers: Default::default(),
        permissions: Permissions::Only(vec![permission.clone()]),
        via: None,
        limits: limits(),
    };
    policy.validate()?;
    assert!(policy.permits(&destination, Operation::Connect));
    assert!(!policy.permits(&destination, Operation::Http));
    assert!(!policy.permits(
        &Destination::authority("sub.example.com:443", None)?,
        Operation::Connect
    ));

    policy.permissions = serde_json::from_value(serde_json::json!([
        {"destination": {"host": "*.example.com", "port": 443}, "operation": "connect"}
    ]))?;
    for (authority, covered) in [
        ("sub.example.com:443", true),
        ("example.com:443", false),
        ("badexample.com:443", false),
        ("sub.example.com:80", false),
    ] {
        let destination = Destination::authority(authority, None)?;
        assert_eq!(
            policy.permits(&destination, Operation::Connect),
            covered,
            "{authority}"
        );
    }

    policy.permissions = Permissions::Only(vec![permission.clone(), permission]);
    assert!(policy.validate().is_err());
    Ok(())
}
