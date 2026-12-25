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
