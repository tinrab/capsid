use capsid_core::testing::Result;

use super::*;
use crate::Valid;

fn spec(value: serde_json::Value) -> Result<Spec> {
    Ok(serde_json::from_value(value)?)
}

#[test]
fn test_targets_name_an_instance_a_workload_or_one_replica() -> Result {
    assert_eq!(
        "web-1".parse::<Target>()?,
        Target::Instance("web-1".to_owned())
    );
    assert_eq!(
        "workload/kv".parse::<Target>()?,
        Target::Workload("kv".parse()?)
    );
    let replica: Target = "workload/kv/2".parse()?;
    assert_eq!(
        replica,
        Target::Replica {
            workload: "kv".parse()?,
            ordinal: 2
        }
    );
    assert_eq!(replica.to_string(), "workload/kv/2");
    assert!("workload/kv/two".parse::<Target>().is_err());
    assert!("".parse::<Target>().is_err());
    Ok(())
}

#[test]
fn test_a_fault_is_bounded_and_names_what_its_kind_needs() -> Result {
    let partition = spec(serde_json::json!({
        "kind": "partition", "between": ["workload/kv/0"], "and": ["workload/kv"],
        "duration_ms": 30_000,
    }))?;
    Valid::create(partition)?;
    assert!(
        spec(serde_json::json!({"kind": "kill", "instance": "a", "duration_ms": 1, "grace_ms": 5}))
            .is_err()
    );
    for invalid in [
        serde_json::json!({"kind": "pause", "instance": "a", "duration_ms": 0}),
        serde_json::json!({"kind": "pause", "instance": "a", "duration_ms": MAX_DURATION_MS + 1}),
        serde_json::json!({"kind": "partition", "between": [], "and": ["a"], "duration_ms": 1}),
        serde_json::json!({"kind": "delay", "between": ["a"], "and": ["b"], "ms": 0, "duration_ms": 1}),
        serde_json::json!({"kind": "clock", "instance": "a", "offset_ms": 0, "duration_ms": 1}),
    ] {
        assert!(Valid::create(spec(invalid.clone())?).is_err(), "{invalid}");
    }
    Ok(())
}

#[test]
fn test_a_call_fault_covers_both_directions_until_it_ends() {
    let (a, b, c) = (InstanceId::new(), InstanceId::new(), InstanceId::new());
    let fault = CallFault {
        fault: FaultId::new(),
        ends_at: UnixMillis::from_ms(1_000),
        between: [a].into(),
        and: [b].into(),
        delay_ms: None,
    };
    let now = UnixMillis::from_ms(500);
    assert!(fault.covers(a, b, now) && fault.covers(b, a, now));
    assert!(!fault.covers(a, c, now) && !fault.covers(a, a, now));
    assert!(!fault.covers(a, b, UnixMillis::from_ms(1_000)));
}
