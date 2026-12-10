use capsid_core::{Category, testing::Result, units::HOUR_MS};
use capsid_model::{
    RequestId, Valid,
    profile::LimitsUpdate,
    project::{Budget, CreateRequest},
    usage::{Grouping, Query},
    volume,
};

use super::*;
use crate::{
    scope::Scope,
    testing,
    testing::{new_instance, node},
};

const START: u64 = 100 * HOUR_MS;

fn at(ms: u64) -> UnixMillis {
    UnixMillis::from_ms(START + ms)
}

fn team(store: &mut ControllerStore) -> Result<ProjectId> {
    let request = CreateRequest {
        request_id: RequestId::new(),
        path: "team".into(),
        kind: None,
        profile: None,
        labels: Default::default(),
    };
    Ok(store.create_project(&request, UnixMillis::from_ms(0))?.id)
}

fn running(store: &mut ControllerStore, name: &str) -> Result<Instance> {
    let created = store
        .create_instance(new_instance(RequestId::new(), testing::spec(name)))?
        .instance;
    store.observe_instance(
        created.id,
        created.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
    )?;
    Ok(store.find_instance(created.id)?)
}

fn total(totals: &[Total], meter: Meter) -> u64 {
    totals
        .iter()
        .filter(|total| total.meter == meter)
        .map(|total| total.milli)
        .sum()
}

#[test]
fn test_samples_bill_running_compute_and_split_at_hours() -> Result {
    let mut store = testing::store()?;
    let project = team(&mut store)?;
    store.set_scope(Scope::Project(project));
    let instance = running(&mut store, "app")?;
    let vcpus = u64::from(instance.spec.resources.vcpus);
    // The first sample starts the clock; the next ones add what ran since.
    assert!(store.sample_usage(at(HOUR_MS - 30_000))?);
    assert!(!store.sample_usage(at(HOUR_MS - 1_000))?);
    assert!(store.sample_usage(at(HOUR_MS + 30_000))?);
    let query = Query {
        by: Grouping::Hour,
        ..Query::default()
    };
    let hours: Vec<(Option<UnixMillis>, u64)> = store
        .usage_totals(Scope::Project(project), &query)?
        .into_iter()
        .filter(|total| total.meter == Meter::VcpuSeconds)
        .map(|total| (total.hour, total.milli))
        .collect();
    assert_eq!(
        hours,
        [
            (Some(at(0)), 30_000 * vcpus),
            (Some(at(HOUR_MS)), 30_000 * vcpus),
        ]
    );
    let totals = store.usage_totals(Scope::All, &Query::default())?;
    assert_eq!(total(&totals, Meter::InstanceSeconds), 60_000);
    assert_eq!(
        total(&totals, Meter::DiskMibSeconds),
        60_000 * u64::from(instance.spec.resources.writable_mib)
    );
    Ok(())
}

#[test]
fn test_a_long_gap_bills_only_its_last_minutes() -> Result {
    let mut store = testing::store()?;
    running(&mut store, "app")?;
    store.sample_usage(at(0))?;
    store.sample_usage(at(5 * HOUR_MS))?;
    let totals = store.usage_totals(Scope::All, &Query::default())?;
    assert_eq!(total(&totals, Meter::InstanceSeconds), MAX_GAP_MS);
    Ok(())
}

#[test]
fn test_exports_return_closed_hours_once_in_order() -> Result {
    let mut store = testing::store()?;
    running(&mut store, "app")?;
    store.sample_usage(at(0))?;
    for minute in 1..=150 {
        store.sample_usage(at(minute * 60_000))?;
    }

    let first = store.export_usage(None)?;
    assert_eq!(first.closed_before, at(2 * HOUR_MS));
    let hours: Vec<UnixMillis> = first.buckets.iter().map(|bucket| bucket.hour).collect();
    assert!(hours.windows(2).all(|pair| pair[0] <= pair[1]));
    assert_eq!(hours.first(), Some(&at(0)));
    assert_eq!(first.next, Some(at(HOUR_MS)));
    let second = store.export_usage(first.next)?;
    assert_eq!(second.buckets, []);
    assert_eq!(second.next, first.next);
    Ok(())
}

#[test]
fn test_a_spent_budget_refuses_new_work_and_a_stopping_one_suspends() -> Result {
    let mut store = testing::store()?;
    let project = team(&mut store)?;
    store.set_scope(Scope::Project(project));
    running(&mut store, "app")?;
    let now = at(120_000);
    store.sample_usage(at(0))?;
    store.sample_usage(now)?;
    let budget: Budget = "instance_seconds=60/day".parse()?;
    let update = LimitsUpdate {
        budgets: Some(vec![budget]),
        ..LimitsUpdate::default()
    };
    store.restrict_project(&update)?;
    let refused = store.create_instance(new_instance(RequestId::new(), testing::spec("more")));
    assert!(
        matches!(&refused, Err(error) if error.category() == Category::QuotaExceeded && error.to_string().contains("budget")),
        "{refused:?}"
    );
    assert!(store.enforce_budgets(now)?.is_empty());

    let update = LimitsUpdate {
        budgets: Some(vec!["instance_seconds=60/day:stop".parse()?]),
        ..LimitsUpdate::default()
    };
    store.restrict_project(&update)?;
    let suspended = store.enforce_budgets(now)?;
    assert_eq!(suspended.len(), 1);
    assert_eq!(suspended[0].changed, ["app"]);
    let suspension = store
        .find_project(project)?
        .suspension
        .ok_or("the project is not suspended")?;
    assert!(
        suspension
            .reason
            .is_some_and(|reason| reason.contains("budget"))
    );
    Ok(())
}

#[test]
fn test_stored_volumes_bill_whether_or_not_anything_runs() -> Result {
    let mut store = testing::store()?;
    let spec = volume::Spec {
        runtime: Default::default(),
        filesystem: volume::Filesystem::Ext4,
        name: testing::valid_name("data"),
        size_mib: 256,
        uid: 0,
        gid: 0,
    };
    store.create_volume(RequestId::new(), Valid::create(spec)?, node())?;
    store.sample_usage(at(0))?;
    store.sample_usage(at(60_000))?;
    let query = Query {
        by: Grouping::Resource,
        ..Query::default()
    };
    let totals = store.usage_totals(Scope::All, &query)?;
    let volume = totals
        .iter()
        .find(|total| total.name.as_deref() == Some("volume/data"))
        .ok_or("the volume was not metered")?;
    assert_eq!(volume.milli, 60_000 * 256);
    Ok(())
}

#[test]
fn test_usage_by_child_splits_a_subtree_under_each_child() -> Result {
    let mut store = testing::store()?;
    let mut create = |path: &str| -> Result<ProjectId> {
        let request = CreateRequest {
            request_id: RequestId::new(),
            path: path.into(),
            kind: None,
            profile: None,
            labels: Default::default(),
        };
        Ok(store.create_project(&request, UnixMillis::from_ms(0))?.id)
    };
    let x = create("x")?;
    let acme = create("x/acme")?;
    let shop = create("x/acme/shop")?;
    let blog = create("x/blog")?;
    for (project, name) in [(x, "own"), (shop, "shop"), (blog, "blog")] {
        store.set_scope(Scope::Project(project));
        running(&mut store, name)?;
    }
    store.set_scope(Scope::All);
    store.sample_usage(at(0))?;
    store.sample_usage(at(60_000))?;
    let query = Query {
        by: Grouping::Child,
        ..Query::default()
    };
    let mut by_child: Vec<(ProjectId, Option<String>, u64)> = store
        .usage_totals(Scope::Subtree(x), &query)?
        .into_iter()
        .filter(|total| total.meter == Meter::InstanceSeconds)
        .map(|total| (total.project, total.name, total.milli))
        .collect();
    by_child.sort_by(|first, second| first.1.cmp(&second.1));
    assert_eq!(
        by_child,
        [
            (x, Some("x".to_owned()), 60_000),
            (acme, Some("x/acme".to_owned()), 60_000),
            (blog, Some("x/blog".to_owned()), 60_000),
        ]
    );

    // From acme's own token, paths start at acme.
    store.set_home(Some(acme));
    let names: Vec<Option<String>> = store
        .usage_totals(Scope::Subtree(acme), &query)?
        .into_iter()
        .filter(|total| total.meter == Meter::InstanceSeconds)
        .map(|total| total.name)
        .collect();
    assert_eq!(names, [Some("acme/shop".to_owned())]);
    Ok(())
}
