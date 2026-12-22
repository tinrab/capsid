use capsid_core::{Category, testing::Result};

use super::*;

#[test]
fn test_system_workloads_take_labels_and_no_count() -> Result {
    let system = |extra: serde_json::Value| -> Result<Spec> {
        let mut value = serde_json::json!({
            "name": "agent", "kind": "system", "image": "python", "egress": "none",
            "placement": {"labels": {"zone": "a"}},
            "update": {"max_parallel": 2},
            "actions": {"flush": {"argv": ["/bin/flush"]}},
        });
        if let (Some(value), Some(extra)) = (value.as_object_mut(), extra.as_object()) {
            value.extend(extra.clone());
        }
        Ok(serde_json::from_value(value)?)
    };
    let spec = system(serde_json::json!({}))?;
    spec.validate()?;
    let update = spec.template.effective_update();
    assert_eq!(update.strategy, UpdateStrategy::StopBeforeStart);
    assert_eq!(update.max_parallel, 2);

    for refused in [
        serde_json::json!({"replicas": 2}),
        serde_json::json!({"placement": {"max_per_worker": 1}}),
        serde_json::json!({"actions": {"flush": {"argv": []}}}),
    ] {
        assert_eq!(
            system(refused.clone())?
                .validate()
                .map_err(|error| error.category()),
            Err(Category::InvalidInput),
            "{refused}"
        );
    }
    Ok(())
}

#[test]
fn test_only_a_service_with_one_replica_sleeps() -> Result {
    let with = |extra: serde_json::Value| -> Result<Spec> {
        let mut value = serde_json::json!({
            "name": "db", "kind": "service", "image": "postgres", "egress": "none",
            "published_ports": ["5432:5432"],
            "sleep_after_ms": 600_000,
        });
        if let (Some(value), Some(extra)) = (value.as_object_mut(), extra.as_object()) {
            value.extend(extra.clone());
        }
        Ok(serde_json::from_value(value)?)
    };
    let spec = with(serde_json::json!({}))?;
    spec.validate()?;
    with(serde_json::json!({"replicas": 0}))?.validate()?;
    assert_eq!(
        spec.template.run(RevisionId::new()).sleep_after_ms,
        Some(600_000)
    );

    for refused in [
        serde_json::json!({"replicas": 2}),
        serde_json::json!({"kind": "job", "published_ports": []}),
        serde_json::json!({"kind": "system", "published_ports": []}),
        serde_json::json!({"runtime": "gvisor"}),
        serde_json::json!({"sleep_after_ms": 1_000}),
        serde_json::json!({"autoscale": {
            "min_replicas": 0, "max_replicas": 1, "source": {"kind": "connections", "connections_per_replica": 10},
        }}),
    ] {
        assert_eq!(
            with(refused.clone())?
                .validate()
                .map_err(|error| error.category()),
            Err(Category::InvalidInput),
            "{refused}"
        );
    }
    Ok(())
}

#[test]
fn test_workloads_accept_queue_autoscaling_and_jobs() -> Result {
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"workers", "kind":"service", "image":"python", "egress":"none",
        "readiness":{"kind":"file", "path":"/tmp/ready"},
        "autoscale":{"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":3000,"idle_timeout_ms":10000}}
    }))?;
    spec.validate()?;
    let job: Spec = serde_json::from_value(serde_json::json!({
        "name":"batch", "kind":"job", "image":"python", "egress":"none", "replicas":1
    }))?;
    job.validate()?;
    Ok(())
}

#[test]
fn test_declarations_need_an_image_and_reject_unknown_fields() -> Result {
    let mut value = serde_json::json!(
        {"name":"job","kind":"job","egress":"none","replicas":1,"image":"cached"}
    );
    let spec: Spec = serde_json::from_value(value.clone())?;
    assert!(spec.validate().is_ok());
    assert_eq!(
        serde_json::from_value::<Spec>(serde_json::to_value(&spec)?)?,
        spec
    );
    value["typo"] = serde_json::json!(true);
    assert!(serde_json::from_value::<Spec>(value).is_err());
    let missing = serde_json::json!({"name":"job","kind":"job"});
    assert!(serde_json::from_value::<Spec>(missing).is_err());
    Ok(())
}

#[test]
fn test_scaling_by_requests_needs_a_port_for_routes() -> Result {
    let value = serde_json::json!({"name":"api","kind":"service","image":"fixture","replicas":0,
        "exposed_ports":[80],"egress":"none",
        "autoscale":{"min_replicas":0,"source":{"kind":"http","concurrency_per_replica":1}}});
    let spec: Spec = serde_json::from_value(value.clone())?;
    spec.validate()?;
    for patch in [
        serde_json::json!({"replicas":3}),
        serde_json::json!({"exposed_ports":[]}),
        serde_json::json!({"exposed_ports":[],"published_ports":["8080:80"]}),
        serde_json::json!({"autoscale":{"min_replicas":0,"source":{"kind":"http","concurrency_per_replica":0}}}),
    ] {
        let mut invalid = value.clone();
        for (key, replacement) in patch.as_object().ok_or("invalid patch")? {
            invalid[key] = replacement.clone();
        }
        let invalid: Spec = serde_json::from_value(invalid)?;
        assert!(invalid.validate().is_err(), "accepted {patch}");
    }
    Ok(())
}

#[test]
fn test_zero_is_opt_in_and_connection_policies_need_published_ports() -> Result {
    assert_eq!(autoscale::Policy::default().min_replicas, 1);
    let value = serde_json::json!({
        "name":"workers", "kind":"service", "image":"prepared", "replicas":0, "egress":"none",
        "autoscale":{"min_replicas":0,"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":2000,"idle_timeout_ms":10000}}
    });
    let mut spec: Spec = serde_json::from_value(value)?;
    spec.validate()?;
    let policy = spec.autoscale.as_mut().ok_or("missing policy")?;
    policy.max_replicas = 0;
    assert!(spec.validate().is_err());
    let policy = spec.autoscale.as_mut().ok_or("missing policy")?;
    policy.max_replicas = 2;
    policy.source = autoscale::Source::default();
    assert!(spec.validate().is_err());
    spec.template.launch.published_ports = vec!["8080:80".parse()?];
    spec.validate()?;
    Ok(())
}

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
fn test_queue_policy_validates_capacity_deadlines_and_unpublished_workers() -> Result {
    let mut value = serde_json::json!({"name":"workers","kind":"service","image":"fixture","egress":"none","autoscale":{"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":5000,"idle_timeout_ms":10000}}});
    let spec: Spec = serde_json::from_value(value.clone())?;
    spec.validate()?;
    for (field, invalid) in [
        ("capacity_per_replica", 0),
        ("capacity_per_replica", 1_000_001),
        ("report_ttl_ms", 0),
        ("report_ttl_ms", 86_400_001),
        ("idle_timeout_ms", 0),
        ("idle_timeout_ms", 86_400_001),
    ] {
        let mut invalid_value = value.clone();
        invalid_value["autoscale"]["source"][field] = invalid.into();
        let invalid_spec: Spec = serde_json::from_value(invalid_value)?;
        assert!(
            invalid_spec.validate().is_err(),
            "accepted {field}={invalid}"
        );
    }
    value["autoscale"]["connections_per_replica"] = 5.into();
    assert!(serde_json::from_value::<Spec>(value).is_err());
    Ok(())
}

#[test]
fn test_volume_claims_make_a_service_stateful_and_updated_one_at_a_time() -> Result {
    let value = serde_json::json!({"name":"db","kind":"service","image":"postgres",
        "egress":"none","replicas":3,"volumes":{"data":{"size_mib":64,"path":"/data"}}});
    let spec: Spec = serde_json::from_value(value.clone())?;
    spec.validate()?;
    assert!(spec.template.ordered());
    let update = spec.template.effective_update();
    assert_eq!(update.strategy, UpdateStrategy::StopBeforeStart);
    assert_eq!(update.max_parallel, 1);
    let claims = spec.template.claims(2)?;
    assert_eq!(claims[0].0.volume_name()?.as_str(), "db-data-2");

    let refused = |change: serde_json::Value| -> Result<bool> {
        let mut value = value.clone();
        for (key, field) in change.as_object().ok_or("expected an object")? {
            value[key] = field.clone();
        }
        Ok(serde_json::from_value::<Spec>(value)?.validate().is_err())
    };
    assert!(refused(serde_json::json!({"kind":"job"}))?);
    assert!(refused(serde_json::json!({"name":"a".repeat(60)}))?);
    assert!(refused(
        serde_json::json!({"volumes":{"data":{"size_mib":1,"path":"/data"}}})
    )?);
    assert!(refused(serde_json::json!({"volumes":{
        "data":{"size_mib":64,"path":"/data"},"logs":{"size_mib":64,"path":"/data"}}}))?);
    assert!(refused(
        serde_json::json!({"autoscale":{"source":{"kind":"queue",
        "capacity_per_replica":1,"report_ttl_ms":3000,"idle_timeout_ms":10000}}})
    )?);
    assert!(!refused(serde_json::json!({"ordering":"parallel"}))?);
    assert!(refused(
        serde_json::json!({"ordering":"parallel","volumes":{}})
    )?);
    Ok(())
}
