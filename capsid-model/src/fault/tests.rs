use capsid_core::testing::Result;

use super::*;
use crate::Valid;

fn spec(value: serde_json::Value) -> Result<Spec> {
    Ok(serde_json::from_value(value)?)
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
