use super::*;
use crate::{
    ProjectId,
    project::{Project, Usage},
    testing::Result,
    time::UnixMillis,
};

fn project() -> Project {
    Project {
        id: ProjectId::new(),
        name: "acme".to_owned(),
        profile: "free".to_owned(),
        restriction: Restriction::default(),
        labels: Labels::default(),
        suspension: None,
        removal: None,
        created_at: UnixMillis::from_ms(1),
    }
}

fn free() -> Profile {
    let mut profile = Profile::named("free");
    profile.ceilings.set(Ceiling::ScriptCpuMs, Some(50));
    profile.ceilings.set(Ceiling::InstanceMemoryMib, Some(2048));
    profile
}

#[test]
fn test_the_lowest_layer_decides_and_the_refusal_names_it() -> Result {
    let mut project = project();
    let terms = project.terms(free());
    assert_eq!(
        terms.ceiling_from(Ceiling::ScriptCpuMs),
        (50, Layer::Profile)
    );
    assert_eq!(
        terms.ceiling_from(Ceiling::ScriptWallMs),
        (script::MAX_WALL_MS, Layer::BuiltIn)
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

    project
        .restriction
        .ceilings
        .set(Ceiling::ScriptCpuMs, Some(20));
    let terms = project.terms(free());
    assert_eq!(
        terms.ceiling_from(Ceiling::ScriptCpuMs),
        (20, Layer::Restriction)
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
    project
        .restriction
        .ceilings
        .set(Ceiling::ScriptCpuMs, Some(500));
    assert_eq!(
        project.terms(free()).ceiling_from(Ceiling::ScriptCpuMs),
        (50, Layer::Profile)
    );
    Ok(())
}

#[test]
fn test_a_default_is_lowered_to_the_ceiling() -> Result {
    let mut profile = free();
    let terms = project().terms(profile.clone());
    assert_eq!(terms.resolve(Ceiling::ScriptCpuMs, None)?, Some(50));
    assert_eq!(terms.resolve(Ceiling::ScriptCpuMs, Some(10))?, Some(10));
    assert!(terms.resolve(Ceiling::ScriptCpuMs, Some(60)).is_err());
    // A value without a default stays unbounded until a ceiling is set.
    assert_eq!(terms.resolve(Ceiling::JobTimeoutMs, None)?, None);

    profile.ceilings.set(Ceiling::JobTimeoutMs, Some(60_000));
    profile.defaults.set(Ceiling::JobTimeoutMs, Some(10_000));
    profile.validate()?;
    let terms = project().terms(profile.clone());
    assert_eq!(terms.resolve(Ceiling::JobTimeoutMs, None)?, Some(10_000));
    profile.defaults.set(Ceiling::JobTimeoutMs, None);
    let terms = project().terms(profile);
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
    let mut project = project();
    project.restriction.quota.budgets = vec!["vcpu_seconds=10/day".parse()?];
    project.restriction.quota.requests_per_minute = Some(100);
    let mut profile = free();
    profile.quota.budgets = vec!["vcpu_seconds=100/day".parse()?];
    profile.quota.requests_per_minute = Some(600);
    profile.quota.vcpus = Some(8);
    project.restriction.quota.vcpus = Some(4);
    let terms = project.terms(profile);
    let layers: Vec<Layer> = terms.budgets().map(|(layer, _)| layer).collect();
    assert_eq!(layers, [Layer::Profile, Layer::Restriction]);
    assert_eq!(terms.requests_per_minute(), Some(100));
    assert_eq!(
        terms.limit_from(Limit::Vcpus),
        Some((4, Layer::Restriction))
    );
    let used = Usage {
        vcpus: 4,
        ..Usage::default()
    };
    let needed = Usage {
        vcpus: 1,
        ..Usage::default()
    };
    let shortfall = used.exceeds(&needed, &terms).ok_or("within the quota")?;
    assert!(
        terms
            .describe(&shortfall)
            .contains("capsid project restrict --vcpus")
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
fn test_a_job_timeout_takes_the_default_and_is_cut_to_the_ceiling() -> Result {
    let mut profile = free();
    assert_eq!(project().terms(profile.clone()).job_timeout(None), None);
    assert_eq!(
        project().terms(profile.clone()).job_timeout(Some(500_000)),
        Some(500_000)
    );

    profile.ceilings.set(Ceiling::JobTimeoutMs, Some(60_000));
    profile.defaults.set(Ceiling::JobTimeoutMs, Some(10_000));
    let terms = project().terms(profile);
    assert_eq!(terms.job_timeout(None), Some(10_000));
    // A job deployed before the ceiling fell is cut at its next attempt.
    assert_eq!(terms.job_timeout(Some(500_000)), Some(60_000));
    Ok(())
}
