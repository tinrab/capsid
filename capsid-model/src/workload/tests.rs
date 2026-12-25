use capsid_core::{Category, testing::Result};

use super::*;

#[test]
fn test_policy_rejects_invalid_bounds_timing_and_unsupported_services() -> Result {
    let spec: Spec = serde_json::from_value(
        serde_json::json!({"name":"web","kind":"service","image":"fixture","egress":"none","published_ports":["8080:80"],"autoscale":{}}),
    )?;
    spec.validate()?;
    for patch in [
        serde_json::json!({"min_replicas":3}),
        serde_json::json!({"max_replicas":MAX_REPLICAS + 1}),
        serde_json::json!({"source":{"kind":"connections","connections_per_replica":0}}),
        serde_json::json!({"scale_up_window_ms":86_400_001}),
        serde_json::json!({"scale_down_window_ms":0}),
    ] {
        let policy: autoscale::Policy = serde_json::from_value(patch.clone())?;
        let error = spec
            .template
            .validate_autoscale(&policy)
            .err()
            .ok_or("accepted invalid policy")?;
        assert_eq!(error.category(), Category::InvalidInput, "{patch}");
    }
    let mut job = spec.clone();
    job.template.kind = Kind::Job;
    assert!(job.validate().is_err());
    let mut unpublished = spec;
    unpublished.template.launch.published_ports.clear();
    assert!(unpublished.validate().is_err());
    Ok(())
}

#[test]
fn test_volume_claims_make_a_service_stateful_and_updated_one_at_a_time() -> Result {
    let value = serde_json::json!({"name":"db","kind":"service","image":"postgres",
        "egress":"none","replicas":3,"volumes":{"data":{"size_mib":64,"path":"/data"}}});
    let spec: Spec = serde_json::from_value(value)?;
    spec.validate()?;
    assert!(spec.template.ordered());
    let update = spec.template.effective_update();
    assert_eq!(update.strategy, UpdateStrategy::StopBeforeStart);
    assert_eq!(update.max_parallel, 1);
    let claims = spec.template.claims(2);
    assert_eq!(claims[0].0.volume_name()?.as_str(), "db-data-2");
    Ok(())
}
