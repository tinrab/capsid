use capsid_core::testing::Result;

use super::*;
use crate::{NetworkId, testing::instance_spec};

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

#[test]
fn test_lifecycle_settings_reach_the_process_with_the_default_grace() -> Result {
    let spec: RunSpec = serde_json::from_value(serde_json::json!({
        "name": "web", "image": "alpine",
        "init": [{"name": "migrate", "argv": ["/app/migrate"], "timeout_ms": 60000}],
        "sidecars": [{"name": "shipper", "argv": ["/app/ship"],
                      "readiness": {"kind": "file", "path": "/tmp/shipping"}}],
        "pre_stop": ["/app/drain"]
    }))?;
    assert!(spec.validate().is_ok());
    let defaults = ImageDefaults {
        entrypoint: Vec::new(),
        command: vec!["/app/serve".to_owned()],
        environment: BTreeMap::new(),
        working_directory: "/".to_owned(),
        user: "0".to_owned(),
        stop_signal: "SIGTERM".to_owned(),
    };
    let resolved = spec.resolve(&PreparedRecord {
        id: ContentDigest::of(b"image"),
        manifest: ContentDigest::of(b"manifest"),
        defaults,
        stored_mib: 20,
        assets: "assets".to_owned(),
        conversion: None,
    })?;
    assert_eq!(resolved.image_mib, 20);
    assert_eq!(resolved.process.init, spec.launch.init);
    assert_eq!(resolved.process.sidecars, spec.launch.sidecars);
    assert_eq!(resolved.process.pre_stop, ["/app/drain"]);
    assert_eq!(resolved.process.stop_grace_ms, DEFAULT_STOP_GRACE_MS);

    let mut long = spec.clone();
    long.launch.stop_grace_ms = Some(600_000);
    assert!(long.validate().is_err());
    let mut clash = spec;
    clash.launch.sidecars[0].name = "migrate".to_owned();
    assert!(clash.validate().is_err());
    Ok(())
}

#[test]
fn test_sleep_after_takes_a_minute_to_thirty_days_and_what_an_in_place_checkpoint_takes() -> Result
{
    let run = |extra: serde_json::Value| -> Result<RunSpec> {
        let mut value = serde_json::json!({
            "name": "agent", "image": "alpine", "sleep_after_ms": MINUTE_MS
        });
        if let (Some(value), Some(extra)) = (value.as_object_mut(), extra.as_object()) {
            value.extend(extra.clone());
        }
        Ok(serde_json::from_value(value)?)
    };
    assert!(run(serde_json::json!({}))?.validate().is_ok());
    assert!(
        run(serde_json::json!({"sleep_after_ms": MAX_SLEEP_AFTER_MS}))?
            .validate()
            .is_ok()
    );
    // It wakes into a new attempt, which the network routes as any other.
    assert!(
        run(serde_json::json!({"private_network": {"network": NetworkId::new()}}))?
            .validate()
            .is_ok()
    );
    for (extra, refusal) in [
        (
            serde_json::json!({"sleep_after_ms": MINUTE_MS - 1}),
            "sleep_after_ms must be between",
        ),
        (
            serde_json::json!({"sleep_after_ms": MAX_SLEEP_AFTER_MS + 1}),
            "sleep_after_ms must be between",
        ),
        (serde_json::json!({"runtime": "gvisor"}), "Firecracker"),
        (
            serde_json::json!({"auto_remove": true}),
            "removed when it stops",
        ),
        (
            serde_json::json!({"workspaces": [{"workspace": "shared", "target": "/shared"}]}),
            "shared workspaces",
        ),
    ] {
        let error = run(extra)?.validate().err().map(|error| error.to_string());
        assert!(
            error
                .as_deref()
                .is_some_and(|error| error.contains(refusal)),
            "{error:?} does not mention {refusal}"
        );
    }
    Ok(())
}

#[test]
fn test_an_instance_passes_the_checks_of_a_launch() -> Result {
    let valid = instance_spec();
    assert!(valid.validate().is_ok());
    let budget = ChildBudget {
        max: 0,
        vcpus: 1,
        memory_mib: 128,
        images: vec!["alpine".to_owned()],
    };
    let kms: kms::Binding = "orders".parse()?;
    for (broken, refusal) in [
        (
            InstanceSpec {
                argv: Vec::new(),
                ..valid.clone()
            },
            "needs a command",
        ),
        (
            InstanceSpec {
                argv: vec![String::new()],
                ..valid.clone()
            },
            "needs a command",
        ),
        (
            InstanceSpec {
                children: Some(budget),
                ..valid.clone()
            },
            "children budget",
        ),
        (
            InstanceSpec {
                kms: vec![kms.clone(), kms],
                ..valid.clone()
            },
            "bound twice",
        ),
        (
            InstanceSpec {
                process: ProcessSettings {
                    liveness: Some(Probe::http("8080:/health")?),
                    ..valid.process.clone()
                },
                ..valid.clone()
            },
            "liveness check",
        ),
        (
            InstanceSpec {
                datasets: vec!["models:new=/models".parse()?],
                runtime: Runtime::Gvisor,
                restart: Policy::OnFailure,
                ..valid
            },
            "set restart to never",
        ),
    ] {
        let error = broken.validate().err().map(|error| error.to_string());
        assert!(
            error
                .as_deref()
                .is_some_and(|error| error.contains(refusal)),
            "{error:?} does not mention {refusal}"
        );
    }
    Ok(())
}
