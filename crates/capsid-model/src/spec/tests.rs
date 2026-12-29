use capsid_core::testing::Result;

use super::*;

#[test]
fn test_run_specs_reject_unknown_fields_and_need_an_image() -> Result {
    let spec: RunSpec = serde_json::from_value(serde_json::json!({
        "name": "web", "image": "alpine", "argv": ["sh"], "published_ports": ["8080:80"],
        "resources": {"vcpus": 2}
    }))?;
    assert_eq!(spec.launch.resources.vcpus, 2);
    assert_eq!(
        spec.launch.resources.memory_mib,
        Resources::default().memory_mib
    );
    assert_eq!(spec.launch.egress, EgressPolicy::None);
    assert!(spec.validate().is_ok());
    assert_eq!(
        serde_json::from_value::<RunSpec>(serde_json::to_value(&spec)?)?,
        spec
    );
    for value in [
        serde_json::json!({"name": "web", "image": "alpine", "typo": true}),
        serde_json::json!({"name": "web"}),
    ] {
        assert!(serde_json::from_value::<RunSpec>(value).is_err());
    }
    Ok(())
}

#[test]
fn test_host_runtime_takes_only_what_needs_no_isolation() -> Result {
    let host = |extra: serde_json::Value| -> Result<RunSpec> {
        let mut value = serde_json::json!({
            "name": "web", "image": "alpine", "runtime": "host", "egress": "public",
            "published_ports": ["8080:8080"]
        });
        if let (Some(value), Some(extra)) = (value.as_object_mut(), extra.as_object()) {
            value.extend(extra.clone());
        }
        Ok(serde_json::from_value(value)?)
    };
    assert!(host(serde_json::json!({}))?.validate().is_ok());
    for (extra, refusal) in [
        (serde_json::json!({"egress": "none"}), "egress policy"),
        (
            serde_json::json!({"published_ports": ["8080:80"]}),
            "80 cannot become 8080",
        ),
        (serde_json::json!({"resources": {"gpu": {}}}), "GPUs"),
        (
            serde_json::json!({"mounts": [{"volume": "data", "target": "/data"}]}),
            "volumes",
        ),
    ] {
        let error = host(extra)?.validate().err().map(|error| error.to_string());
        assert!(
            error
                .as_deref()
                .is_some_and(|error| error.contains(refusal)),
            "{error:?} does not mention {refusal}"
        );
    }
    Ok(())
}
