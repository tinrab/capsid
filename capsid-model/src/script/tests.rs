use capsid_core::testing::Result;

use super::*;

fn spec() -> Result<Spec> {
    Ok(serde_json::from_value(serde_json::json!({
        "name": "hello",
        "main": "index.js",
        "vars": {"GREETING": "hi"},
        "crons": ["*/5 * * * *"],
    }))?)
}

fn module(name: &str, source: &str) -> Module {
    Module {
        name: name.to_owned(),
        kind: ModuleKind::of(name).unwrap_or(ModuleKind::Text),
        source: source.to_owned(),
    }
}

#[test]
fn test_a_spec_checks_its_bindings_limits_and_crons() -> Result {
    spec()?.validate()?;
    let mut bad = spec()?;
    bad.vars.insert("CAPSID_X".to_owned(), "1".to_owned());
    assert!(bad.validate().is_err());
    let mut bad = spec()?;
    bad.crons = vec!["not a cron".to_owned()];
    assert!(bad.validate().is_err());
    let mut bad = spec()?;
    bad.limits.memory_mib = Some(1);
    assert!(bad.validate().is_err());
    let mut bound = spec()?;
    bound
        .durables
        .insert("ROOMS".to_owned(), Name::create("rooms")?);
    bound.validate()?;
    let mut bad = bound.clone();
    bad.durables
        .insert("GREETING".to_owned(), Name::create("rooms")?);
    assert!(bad.validate().is_err());
    let mut bad = bound.clone();
    bad.durables
        .insert("CAPSID_ROOMS".to_owned(), Name::create("rooms")?);
    assert!(bad.validate().is_err());
    let mut bad = bound;
    for index in 0..MAX_BINDINGS {
        bad.vars.insert(format!("VAR_{index}"), String::new());
    }
    assert!(bad.validate().is_err());
    Ok(())
}

#[test]
fn test_script_host_settings_are_bounded() -> Result {
    let valid = |settings: HostSettings| settings.validate().is_ok();
    assert!(valid(HostSettings::default()));
    assert!(!valid(HostSettings {
        replicas: 0,
        ..HostSettings::default()
    }));
    assert!(!valid(HostSettings {
        replicas: 2,
        max_replicas: 1,
        ..HostSettings::default()
    }));
    assert!(!valid(HostSettings {
        memory_mib: 64,
        ..HostSettings::default()
    }));
    assert!(valid(HostSettings {
        runtime: Runtime::Gvisor,
        ..HostSettings::default()
    }));
    assert!(!valid(HostSettings {
        runtime: Runtime::Docker,
        ..HostSettings::default()
    }));
    // A fixed count has no autoscaler, and a range has one on edge requests
    // and CPU.
    assert!(HostSettings::default().workload()?.autoscale.is_none());
    let scaled = HostSettings {
        max_replicas: 4,
        ..HostSettings::default()
    }
    .workload()?;
    let policy = scaled.autoscale.as_ref();
    assert_eq!(
        policy.map(|policy| (policy.min_replicas, policy.max_replicas)),
        Some((1, 4))
    );
    assert!(policy.is_some_and(|policy| policy.cpu_percent.is_some()));
    assert!(scaled.validate().is_ok());
    Ok(())
}

#[test]
fn test_modules_are_sorted_checked_and_digested_the_same_each_time() -> Result {
    let spec = spec()?;
    let modules = vec![
        module("lib/util.js", "export const x = 1;"),
        module("index.js", "export default {}"),
    ];
    let sorted = canonical_modules(&spec, modules.clone())?;
    assert_eq!(sorted[0].name, "index.js");
    let reversed = canonical_modules(&spec, modules.into_iter().rev().collect())?;
    assert_eq!(
        version_digest(&spec, &sorted)?,
        version_digest(&spec, &reversed)?
    );
    assert!(canonical_modules(&spec, vec![module("lib.js", "")]).is_err());
    assert!(canonical_modules(&spec, vec![module("../index.js", "")]).is_err());
    assert!(
        canonical_modules(
            &spec,
            vec![module("index.js", ""), module("data.json", "{nope")]
        )
        .is_err()
    );
    Ok(())
}
