use capsid_core::testing::Result;

use super::*;
use crate::{ProjectId, project::Policy, testing::valid_name};

fn level(path: Option<&str>, profile: Option<Profile>, restriction: Restriction) -> Level {
    Level {
        project: ProjectId::new(),
        path: path.map(str::to_owned),
        profile,
        restriction,
    }
}

// The provider gives X `gold`; X gives acme `free`; acme restricts itself.
fn three_levels(caller_sees_top: bool) -> Result<Terms> {
    let mut gold = Profile::named(valid_name("gold"));
    gold.quota.set(Limit::Vcpus, Some(64))?;
    gold.quota.requests_per_minute = Some(1000);
    gold.ceilings.set(Ceiling::InstanceMemoryMib, Some(4096));
    gold.policy.gpu_kinds = "h100-80gb,l4-24gb".parse()?;
    gold.quota.gpu_kinds = BTreeMap::from([(Kind::create("h100-80gb")?, 2)]);
    let mut free = Profile::named(valid_name("free"));
    free.quota.set(Limit::Vcpus, Some(128))?;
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
    assert_eq!(
        terms.rates(RequestRate::Project).collect::<Vec<_>>(),
        [(0, 1000), (1, 50)]
    );
    let levels: Vec<usize> = terms.budgets().map(|(level, _, _)| level).collect();
    assert_eq!(levels, [1]);
    // The project's own level, with no profile, takes the levels above.
    assert_eq!(terms.level_limit(2, Limit::Vcpus), None);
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
}
