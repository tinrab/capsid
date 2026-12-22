use capsid_core::testing::Result;

use super::*;
use crate::{
    profile::{Level, Profile, Restriction},
    project::DEFAULT,
    testing::valid_name,
};

fn level(project: ProjectId, path: &str, profile: Profile) -> Level {
    Level {
        project,
        path: Some(path.to_owned()),
        profile: Some(profile),
        restriction: Restriction::default(),
    }
}

fn terms(name: &str, quota: Quota) -> Terms {
    let profile = Profile {
        quota,
        ..Profile::named(valid_name("plan"))
    };
    Terms {
        project: name.to_owned(),
        levels: vec![level(ProjectId::new(), name, profile)],
    }
}

#[test]
fn test_a_shortfall_names_the_first_exceeded_limit() -> Result {
    let terms = terms(
        "ci",
        Quota {
            vcpus: Some(16),
            ..Quota::default()
        },
    );
    let used = Usage {
        vcpus: 14,
        memory_mib: 100_000,
        ..Usage::default()
    };
    let needed = Usage {
        vcpus: 4,
        memory_mib: 512,
        ..Usage::default()
    };
    let shortfall = used.exceeds(&needed, &terms, 0).ok_or("within the quota")?;
    assert_eq!(shortfall.limit, Limit::Vcpus);
    assert_eq!(
        terms.describe(&shortfall),
        "project ci uses 14 of 16 vCPUs; this needs 4; the provider can raise it with `capsid profile put plan --vcpus` or give the project another profile"
    );
    assert!(used.exceeds(&Usage::default(), &terms, 0).is_none());
    Ok(())
}

#[test]
fn test_unset_cluster_limits_default_to_a_share_except_in_default() -> Result {
    let team = terms("team", Quota::default());
    assert_eq!(team.limit(Limit::Pools), Some(4));
    assert_eq!(team.limit(Limit::Networks), Some(16));
    assert_eq!(team.limit(Limit::Sessions), Some(8));
    assert_eq!(team.limit(Limit::Vcpus), None);
    let default = Terms {
        project: DEFAULT.to_owned(),
        levels: vec![level(ProjectId::DEFAULT, DEFAULT, Profile::unrestricted())],
    };
    assert_eq!(default.limit(Limit::Pools), None);
    assert_eq!(default.limit(Limit::Sessions), None);

    let mut quota = Quota::default();
    quota.set(Limit::Pools, Some(32))?;
    assert_eq!(terms("team", quota.clone()).limit(Limit::Pools), Some(32));
    assert!(quota.set(Limit::Pools, Some(33)).is_err());
    quota.set(Limit::Pools, None)?;
    assert_eq!(terms("team", quota).limit(Limit::Pools), Some(4));

    let used = Usage {
        pools: 4,
        functions: 4,
        ..Usage::default()
    };
    let needed = Usage {
        pools: 1,
        functions: 1,
        ..Usage::default()
    };
    let shortfall = used
        .exceeds(&needed, &team, 0)
        .ok_or("within the default share")?;
    assert_eq!((shortfall.limit, shortfall.maximum), (Limit::Pools, 4));
    Ok(())
}

#[test]
fn test_a_project_other_than_default_holds_a_share_of_a_queue() {
    let team = ProjectId::new();
    assert_eq!(queue_share(128), 32);
    assert_eq!(queue_share(2), 1);
    assert!(queue_refusal("queue", 128, team, 31, 31).is_none());
    let share = queue_refusal("queue", 128, team, 32, 32);
    assert_eq!(
        share.as_deref(),
        Some("the project holds 32 entries of the queue, its share")
    );
    assert!(queue_refusal("queue", 128, ProjectId::DEFAULT, 32, 32).is_none());
    let full = queue_refusal("queue", 128, ProjectId::DEFAULT, 128, 128);
    assert_eq!(full.as_deref(), Some("the queue is full"));
}

#[test]
fn test_budgets_parse_and_periods_start_at_utc_boundaries() -> Result {
    let budget: Budget = "vcpu_seconds=3600/day:stop".parse()?;
    assert_eq!(budget.measure, Measure::Item(Meter::VcpuSeconds.into()));
    assert_eq!(budget.amount, 3600);
    assert_eq!(budget.overrun, Overrun::Stop);
    assert_eq!(budget.to_string(), "vcpu_seconds=3600/day:stop");
    assert_eq!(
        "memory_mib_seconds=10/month".parse::<Budget>()?.overrun,
        Overrun::Refuse
    );
    assert!("vcpu_seconds=many/day".parse::<Budget>().is_err());
    assert!("vcpu_seconds=1/week".parse::<Budget>().is_err());
    // 2026-03-15T13:20:00Z
    let now = UnixMillis::from_ms(1_773_580_800_000);
    assert_eq!(Period::Day.start(now).timestamp(), "2026-03-15T00:00:00Z");
    assert_eq!(Period::Month.start(now).timestamp(), "2026-03-01T00:00:00Z");
    Ok(())
}
