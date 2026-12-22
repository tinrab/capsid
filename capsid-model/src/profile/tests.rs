use capsid_core::testing::Result;

use super::*;
use crate::{
    ProjectId,
    project::{Policy, Usage, validate_destinations},
    testing::valid_name,
};

fn level(path: Option<&str>, profile: Option<Profile>, restriction: Restriction) -> Level {
    Level {
        project: ProjectId::new(),
        path: path.map(str::to_owned),
        profile,
        restriction,
    }
}

// One top-level project, `acme`, under `profile`.
fn one_level(profile: Profile) -> Terms {
    restricted(profile, Restriction::default())
}

fn restricted(profile: Profile, restriction: Restriction) -> Terms {
    Terms {
        project: "acme".to_owned(),
        levels: vec![level(Some("acme"), Some(profile), restriction)],
    }
}

fn free() -> Profile {
    let mut profile = Profile::named(valid_name("free"));
    profile.ceilings.set(Ceiling::ScriptCpuMs, Some(50));
    profile.ceilings.set(Ceiling::InstanceMemoryMib, Some(2048));
    profile
}

#[test]
fn test_the_lowest_layer_decides_and_the_refusal_names_it() -> Result {
    let mut restriction = Restriction::default();
    let terms = one_level(free());
    assert_eq!(
        terms.ceiling_from(Ceiling::ScriptCpuMs),
        Bound::at(50, Layer::Profile, 0)
    );
    assert_eq!(
        terms.ceiling_from(Ceiling::ScriptWallMs),
        Bound {
            value: script::MAX_WALL_MS,
            layer: Layer::BuiltIn,
            level: None,
        }
    );
    let refused = terms
        .check(Ceiling::ScriptCpuMs, 100)
        .err()
        .ok_or("admitted")?;
    assert!(
        refused
            .to_string()
            .contains("project acme's profile free limits script_cpu_ms to 50"),
        "{refused}"
    );

    restriction.ceilings.set(Ceiling::ScriptCpuMs, Some(20));
    let terms = restricted(free(), restriction.clone());
    assert_eq!(
        terms.ceiling_from(Ceiling::ScriptCpuMs),
        Bound::at(20, Layer::Restriction, 0)
    );
    let refused = terms
        .check(Ceiling::ScriptCpuMs, 30)
        .err()
        .ok_or("admitted")?;
    assert!(
        refused.to_string().contains("project acme restricts"),
        "{refused}"
    );

    // A restriction above the profile changes nothing.
    restriction.ceilings.set(Ceiling::ScriptCpuMs, Some(500));
    assert_eq!(
        restricted(free(), restriction).ceiling_from(Ceiling::ScriptCpuMs),
        Bound::at(50, Layer::Profile, 0)
    );
    Ok(())
}

#[test]
fn test_a_default_is_lowered_to_the_ceiling() -> Result {
    let mut profile = free();
    let terms = one_level(profile.clone());
    assert_eq!(terms.resolve(Ceiling::ScriptCpuMs, None)?, Some(50));
    assert_eq!(terms.resolve(Ceiling::ScriptCpuMs, Some(10))?, Some(10));
    assert!(terms.resolve(Ceiling::ScriptCpuMs, Some(60)).is_err());
    // A value without a default stays unbounded until a ceiling is set.
    assert_eq!(terms.resolve(Ceiling::JobTimeoutMs, None)?, None);

    profile.ceilings.set(Ceiling::JobTimeoutMs, Some(60_000));
    profile.defaults.set(Ceiling::JobTimeoutMs, Some(10_000));
    profile.validate()?;
    let terms = one_level(profile.clone());
    assert_eq!(terms.resolve(Ceiling::JobTimeoutMs, None)?, Some(10_000));
    profile.defaults.set(Ceiling::JobTimeoutMs, None);
    let terms = one_level(profile);
    assert_eq!(terms.resolve(Ceiling::JobTimeoutMs, None)?, Some(60_000));
    Ok(())
}

#[test]
fn test_profiles_refuse_ceilings_and_defaults_outside_their_bounds() {
    let mut profile = free();
    profile.ceilings.set(Ceiling::ScriptMemoryMib, Some(8));
    assert!(profile.validate().is_err());

    let mut profile = free();
    profile.defaults.set(Ceiling::ScriptCpuMs, Some(100));
    assert!(profile.validate().is_err());

    let mut profile = free();
    profile.defaults.set(Ceiling::InstanceVcpus, Some(1));
    assert!(profile.validate().is_err());
}

#[test]
fn test_restriction_budgets_and_rates_add_to_the_profile() -> Result {
    let mut restriction = Restriction::default();
    restriction.quota.budgets = vec!["vcpu_seconds=10/day".parse()?];
    restriction.quota.requests_per_minute = Some(100);
    let mut profile = free();
    profile.quota.budgets = vec!["vcpu_seconds=100/day".parse()?];
    profile.quota.requests_per_minute = Some(600);
    profile.quota.vcpus = Some(8);
    restriction.quota.vcpus = Some(4);
    let terms = restricted(profile, restriction);
    let layers: Vec<Layer> = terms.budgets().map(|(_, layer, _)| layer).collect();
    assert_eq!(layers, [Layer::Profile, Layer::Restriction]);
    assert_eq!(terms.rates(false).collect::<Vec<_>>(), [(0, 100)]);
    assert_eq!(
        terms.limit_from(Limit::Vcpus),
        Some(Bound::at(4, Layer::Restriction, 0))
    );
    let used = Usage {
        vcpus: 4,
        ..Usage::default()
    };
    let needed = Usage {
        vcpus: 1,
        ..Usage::default()
    };
    let shortfall = used.exceeds(&needed, &terms, 0).ok_or("within the quota")?;
    assert!(
        terms
            .describe(&shortfall)
            .contains("capsid --project acme project restrict --vcpus")
    );
    Ok(())
}

#[test]
fn test_an_update_that_clears_a_rate_or_ports_keeps_the_clear() -> Result {
    let clear = ProfileUpdate {
        limits: LimitsUpdate {
            token_requests_per_minute: Some(None),
            ceilings: vec![(Ceiling::ScriptCpuMs, None)],
            ..LimitsUpdate::default()
        },
        policy: PolicyUpdate {
            host_ports: Some(None),
            ..PolicyUpdate::default()
        },
        ..ProfileUpdate::default()
    };
    let read: ProfileUpdate = serde_json::from_str(&serde_json::to_string(&clear)?)?;
    assert_eq!(read.policy.host_ports, Some(None));
    assert_eq!(read.limits.token_requests_per_minute, Some(None));
    assert_eq!(read.limits.requests_per_minute, None);

    let mut profile = free();
    read.apply(&mut profile)?;
    assert_eq!(profile.ceilings.get(Ceiling::ScriptCpuMs), None);
    assert_eq!(
        parse_setting("script_cpu_ms=10")?,
        (Ceiling::ScriptCpuMs, Some(10))
    );
    assert_eq!(
        parse_setting("script_cpu_ms")?,
        (Ceiling::ScriptCpuMs, None)
    );
    Ok(())
}

#[test]
fn test_a_job_timeout_takes_the_default_and_is_cut_to_the_ceiling() {
    let mut profile = free();
    assert_eq!(one_level(profile.clone()).job_timeout(None), None);
    assert_eq!(
        one_level(profile.clone()).job_timeout(Some(500_000)),
        Some(500_000)
    );

    profile.ceilings.set(Ceiling::JobTimeoutMs, Some(60_000));
    profile.defaults.set(Ceiling::JobTimeoutMs, Some(10_000));
    let terms = one_level(profile);
    assert_eq!(terms.job_timeout(None), Some(10_000));
    // A job deployed before the ceiling fell is cut at its next attempt.
    assert_eq!(terms.job_timeout(Some(500_000)), Some(60_000));
}

// The provider gives X `gold`; X gives acme `free`; acme restricts itself.
fn three_levels(caller_sees_top: bool) -> Result<Terms> {
    let mut gold = Profile::named(valid_name("gold"));
    gold.quota.vcpus = Some(64);
    gold.quota.requests_per_minute = Some(1000);
    gold.ceilings.set(Ceiling::InstanceMemoryMib, Some(4096));
    gold.policy.gpu_kinds = "h100-80gb,l4-24gb".parse()?;
    gold.quota.gpu_kinds = BTreeMap::from([(Kind::create("h100-80gb")?, 2)]);
    let mut free = Profile::named(valid_name("free"));
    free.quota.vcpus = Some(128);
    free.ceilings.set(Ceiling::InstanceMemoryMib, Some(8192));
    free.policy.gpu_kinds = "a100-80gb,h100-80gb".parse()?;
    free.quota.gpu_kinds = BTreeMap::from([(Kind::create("h100-80gb")?, 8)]);
    free.policy.runtimes.clear();
    let mut restriction = Restriction::default();
    restriction.quota.requests_per_minute = Some(50);
    restriction.quota.budgets = vec!["vcpu_seconds=10/day".parse()?];
    Ok(Terms {
        project: "acme/shop".to_owned(),
        levels: vec![
            level(
                caller_sees_top.then_some("x"),
                Some(gold),
                Restriction::default(),
            ),
            level(Some("acme"), Some(free), restriction),
            level(Some("acme/shop"), None, Restriction::default()),
        ],
    })
}

#[test]
fn test_every_level_narrows_and_the_lowest_value_wins() -> Result {
    let terms = three_levels(true)?;
    // acme's profile is larger than X's; X's still bounds acme's subtree.
    assert_eq!(
        terms.limit_from(Limit::Vcpus),
        Some(Bound::at(64, Layer::Profile, 0))
    );
    assert_eq!(
        terms.level_limit(1, Limit::Vcpus),
        Some(Bound::at(128, Layer::Profile, 1))
    );
    assert_eq!(terms.ceiling(Ceiling::InstanceMemoryMib), 4096);
    // Policies intersect: acme allows no runtime, so none is left.
    let policy = terms.policy();
    assert!(policy.runtimes.is_empty());
    assert_eq!(policy.gpu_kinds, "h100-80gb".parse()?);
    let limits = terms.summary().gpu_limits;
    assert_eq!(limits[&Kind::create("h100-80gb")?].value, 2);
    // Each level that sets a rate keeps a bucket of its own.
    assert_eq!(terms.rates(false).collect::<Vec<_>>(), [(0, 1000), (1, 50)]);
    let levels: Vec<usize> = terms.budgets().map(|(level, _, _)| level).collect();
    assert_eq!(levels, [1]);
    // The project's own level, with no profile, takes the levels above.
    assert_eq!(terms.level_limit(2, Limit::Vcpus), None);
    Ok(())
}

#[test]
fn test_a_level_above_the_caller_is_never_named() -> Result {
    let terms = three_levels(false)?;
    let refused = terms
        .check(Ceiling::InstanceMemoryMib, 5000)
        .err()
        .ok_or("admitted")?
        .to_string();
    assert!(refused.contains("a parent project limits"), "{refused}");
    assert!(!refused.contains("gold"), "{refused}");
    let shortfall = Usage {
        vcpus: 64,
        ..Usage::default()
    }
    .exceeds(
        &Usage {
            vcpus: 1,
            ..Usage::default()
        },
        &terms,
        0,
    )
    .ok_or("within the quota")?;
    let described = terms.describe(&shortfall);
    assert!(
        described.starts_with("a parent project has no room"),
        "{described}"
    );
    assert!(!described.contains("64"), "{described}");

    // A visible level names who can change it: X's operators for acme's
    // profile.
    let terms = three_levels(true)?;
    let refused = terms
        .check(Ceiling::InstanceMemoryMib, 5000)
        .err()
        .ok_or("admitted")?
        .to_string();
    assert!(refused.contains("project x's profile gold"), "{refused}");
    assert!(refused.contains("the provider can raise it"), "{refused}");
    Ok(())
}

#[test]
fn test_policies_narrow_ports_egress_and_placement() -> Result {
    let parent = Policy {
        host_ports: Some(PortRange {
            first: 20_000,
            last: 20_999,
        }),
        egress: EgressMode::Policies,
        placement: Labels::try_from(BTreeMap::from([("zone".to_owned(), "a".to_owned())]))?,
        ..Policy::default()
    };
    let child = Policy {
        host_ports: Some(PortRange {
            first: 20_500,
            last: 30_000,
        }),
        egress: EgressMode::Public,
        placement: Labels::try_from(BTreeMap::from([
            ("zone".to_owned(), "b".to_owned()),
            ("disk".to_owned(), "ssd".to_owned()),
        ]))?,
        ..Policy::default()
    };
    let narrowed = parent.narrow(&child);
    assert_eq!(
        narrowed.host_ports,
        Some(PortRange {
            first: 20_500,
            last: 20_999,
        })
    );
    assert_eq!(narrowed.egress, EgressMode::Policies);
    assert_eq!(narrowed.placement.get("zone"), Some("a"));
    assert_eq!(narrowed.placement.get("disk"), Some("ssd"));
    Ok(())
}

#[test]
fn test_destinations_narrow_to_what_both_levels_allow() {
    let destinations = |entries: &[&str]| -> BTreeSet<String> {
        entries.iter().map(|entry| (*entry).to_owned()).collect()
    };
    let policy = |entries: &[&str]| Policy {
        destinations: destinations(entries),
        ..Policy::default()
    };
    let narrowed = policy(&["any"]).narrow(&policy(&["public", "db.internal:5432"]));
    assert_eq!(
        narrowed.destinations,
        destinations(&["db.internal:5432", "public"])
    );
    assert!(narrowed.allows_destination("db.internal", 5432, false));
    assert!(narrowed.allows_destination("db.example", 5432, true));
    assert!(!narrowed.allows_destination("db.internal", 6432, false));

    let narrowed = policy(&["public"]).narrow(&policy(&["any", "db.internal:5432"]));
    assert_eq!(narrowed.destinations, destinations(&["public"]));
    assert!(!narrowed.allows_destination("db.internal", 5432, false));
    assert!(!Policy::default().allows_destination("db.example", 5432, true));

    for invalid in [
        &["db.internal"][..],
        &["db.internal:0"],
        &[":5432"],
        &["a b:5432"],
    ] {
        assert!(
            validate_destinations(&destinations(invalid)).is_err(),
            "{invalid:?}"
        );
    }
}

#[test]
fn test_a_durable_class_takes_the_defaults_and_its_durables_the_ceilings() -> Result {
    let mut profile = Profile::named(valid_name("small"));
    profile.ceilings.set(Ceiling::DurableShards, Some(16));
    profile.defaults.set(Ceiling::DurableStorageMib, Some(64));
    profile.ceilings.set(Ceiling::DurableSockets, Some(100));
    profile.validate()?;
    let terms = one_level(profile);

    let script = |shards: Option<u16>| -> Result<durable::ClassSpec> {
        let mut spec: durable::ClassSpec = serde_json::from_value(serde_json::json!({
            "name": "rooms", "script": "chat", "export": "Room"
        }))?;
        spec.shards = shards;
        Ok(spec)
    };
    let mut spec = script(None)?;
    terms.admit_durable_class(&mut spec)?;
    assert_eq!((spec.shards, spec.storage_mib), (Some(16), Some(64)));
    assert!(terms.admit_durable_class(&mut script(Some(32))?).is_err());

    let limits = terms.durable_limits();
    assert_eq!(limits.sockets, 100);
    assert_eq!(limits.waiting, durable::Limits::default().waiting);
    Ok(())
}
