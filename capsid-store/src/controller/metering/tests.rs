use capsid_core::{Category, testing::Result, units::HOUR_MS};
use capsid_model::{
    ObservedState, RequestId, Valid, event, price::SetRequest, profile::LimitsUpdate,
    project::CreateRequest, usage::Span, volume,
};

use super::*;
use crate::{
    EventFilter, testing,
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
        UnixMillis::now(),
    )?;
    Ok(store.find_instance(created.id)?)
}

// An instance whose worker reported that it took its resources at `from`.
fn held(store: &mut ControllerStore, name: &str, from: UnixMillis) -> Result<Instance> {
    let instance = running(store, name)?;
    report(store, &instance, Span { from, to: None })?;
    Ok(instance)
}

fn report(store: &mut ControllerStore, instance: &Instance, span: Span) -> Result {
    let tx = store.connection.write()?;
    observe(&tx, instance, span)?;
    Ok(tx.commit()?)
}

// Samples as if every worker had reported up to `now`.
fn sample(store: &mut ControllerStore, now: UnixMillis) -> Result<bool> {
    Ok(store.sample_usage(now, &BTreeMap::from([(node(), now)]))?)
}

fn instance_seconds(store: &ControllerStore) -> Result<u64> {
    let totals = store.usage_totals(Scope::All, &Query::default())?;
    Ok(total(&totals, Meter::InstanceSeconds))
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
    let instance = held(&mut store, "app", at(HOUR_MS - 30_000))?;
    let vcpus = u64::from(instance.spec.resources.vcpus);
    // The first sample starts the clock; the next ones add what ran since.
    assert!(sample(&mut store, at(HOUR_MS - 30_000))?);
    assert!(!sample(&mut store, at(HOUR_MS - 1_000))?);
    assert!(sample(&mut store, at(HOUR_MS + 30_000))?);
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
fn test_an_attempt_between_two_samples_is_billed_once_for_its_time() -> Result {
    let mut store = testing::store()?;
    sample(&mut store, at(0))?;
    let instance = running(&mut store, "app")?;
    let span = Span {
        from: at(10_000),
        to: Some(at(11_000)),
    };
    // The worker repeats its report until a controller confirms it.
    report(&mut store, &instance, span)?;
    report(&mut store, &instance, span)?;
    sample(&mut store, at(60_000))?;
    assert_eq!(instance_seconds(&store)?, 1_000);
    Ok(())
}

#[test]
fn test_a_silent_worker_is_billed_up_to_its_last_report_until_it_returns() -> Result {
    let mut store = testing::store()?;
    let instance = held(&mut store, "app", at(0))?;
    let heard = BTreeMap::from([(node(), at(60_000))]);
    for minute in 1..=150 {
        store.sample_usage(at(minute * 60_000), &heard)?;
    }
    assert_eq!(instance_seconds(&store)?, 60_000);
    let exported = store.export_usage(Scope::All, None)?;

    // Its journal says that the attempt ran for ninety minutes.
    let to = Some(at(90 * 60_000));
    report(&mut store, &instance, Span { from: at(0), to })?;
    assert_eq!(instance_seconds(&store)?, 90 * 60_000);
    assert_eq!(
        store.export_usage(Scope::All, None)?.buckets,
        exported.buckets,
        "a closed hour changed"
    );
    sample(&mut store, at(3 * HOUR_MS))?;
    let late: Vec<(UnixMillis, UnixMillis, u64)> = store
        .export_usage(Scope::All, exported.next)?
        .buckets
        .into_iter()
        .filter(|bucket| bucket.item.meter == Meter::InstanceSeconds)
        .map(|bucket| (bucket.hour, bucket.used, bucket.milli))
        .collect();
    assert_eq!(
        late,
        [
            (at(2 * HOUR_MS), at(0), 59 * 60_000),
            (at(2 * HOUR_MS), at(HOUR_MS), 30 * 60_000),
        ]
    );
    Ok(())
}

#[test]
fn test_a_forgotten_worker_is_billed_no_further() -> Result {
    let mut store = testing::store()?;
    held(&mut store, "app", at(0))?;
    sample(&mut store, at(60_000))?;
    store.forget_worker(node(), RequestId::new(), at(70_000))?;
    sample(&mut store, at(HOUR_MS))?;
    assert_eq!(instance_seconds(&store)?, 60_000);
    Ok(())
}

#[test]
fn test_a_new_price_leaves_earlier_hours_as_they_were() -> Result {
    let mut store = testing::store()?;
    let project = team(&mut store)?;
    let set = |store: &mut ControllerStore, project, price: &str, now| {
        let request = SetRequest {
            project: None,
            from: None,
            prices: vec![price.parse()?],
        };
        store.set_prices(project, &request, now)
    };
    set(&mut store, None, "instance_seconds=0.5", at(0))?;
    store.set_scope(Scope::Project(project));
    let mut instance = running(&mut store, "app")?;
    instance.spec.tags = Labels::from_pairs([("team".to_owned(), "red".to_owned())])?;
    let held = |to| Span { from: at(0), to };
    report(&mut store, &instance, held(None))?;
    sample(&mut store, at(HOUR_MS))?;
    set(&mut store, Some(project), "instance_seconds=2", at(HOUR_MS))?;
    report(&mut store, &instance, held(Some(at(HOUR_MS + 1_000))))?;

    let query = Query {
        by: Grouping::Tag,
        tag: Some("team".to_owned()),
        ..Query::default()
    };
    let costs = |store: &ControllerStore, scope| -> Result<Vec<(Option<String>, Option<String>)>> {
        Ok(store
            .usage_totals(scope, &query)?
            .into_iter()
            .filter(|total| total.meter == Meter::InstanceSeconds)
            .map(|total| (total.name, total.cost.map(|cost| cost.to_string())))
            .collect())
    };
    let red = Some("red".to_owned());
    assert_eq!(
        costs(&store, Scope::Subtree(project))?,
        [(red.clone(), Some("1802".to_owned()))]
    );
    // The operator's own prices did not change.
    assert_eq!(
        costs(&store, Scope::All)?,
        [(red, Some("1800.5".to_owned()))]
    );
    let past = SetRequest {
        project: None,
        from: Some(at(0)),
        prices: vec!["instance_seconds=9".parse()?],
    };
    assert!(store.set_prices(None, &past, at(HOUR_MS)).is_err());
    Ok(())
}

#[test]
fn test_a_cost_budget_marks_suspends_and_ends_with_its_period() -> Result {
    let mut store = testing::store()?;
    let project = team(&mut store)?;
    let request = SetRequest {
        project: None,
        from: None,
        prices: vec!["instance_seconds=1".parse()?],
    };
    store.set_prices(None, &request, at(0))?;
    store.set_scope(Scope::Project(project));
    let update = LimitsUpdate {
        budgets: Some(vec!["cost=100/day:stop".parse()?]),
        ..LimitsUpdate::default()
    };
    store.restrict_project(&update)?;
    held(&mut store, "app", at(0))?;
    for (now, suspended) in [(at(60_000), 0), (at(120_000), 1)] {
        sample(&mut store, now)?;
        assert_eq!(store.enforce_budgets(now)?.suspended.len(), suspended);
    }

    let filter = EventFilter {
        scope: Scope::Project(project),
        after: None,
        kinds: vec![event::Kind::Budget],
        name: None,
        limit: 10,
    };
    let states: Vec<String> = store
        .list_events(&filter)?
        .events
        .into_iter()
        .map(|event| event.state)
        .collect();
    assert_eq!(states, ["50%", "100%", "suspended"]);
    let until = store
        .find_project(project)?
        .suspension
        .and_then(|suspension| suspension.until)
        .ok_or("the suspension has no end")?;
    let settled = BTreeMap::from([(node(), at(120_000))]);
    store.sample_usage(until.before(60_000), &settled)?;
    assert_eq!(
        store.enforce_budgets(until.before(60_000))?.restored.len(),
        0
    );
    store.sample_usage(until, &settled)?;
    assert_eq!(store.enforce_budgets(until)?.restored, [project]);
    Ok(())
}

#[test]
fn test_a_spent_budget_refuses_only_what_draws_on_it() -> Result {
    let mut store = testing::store()?;
    let project = team(&mut store)?;
    store.set_scope(Scope::Project(project));
    held(&mut store, "app", at(0))?;
    sample(&mut store, at(60_000))?;
    let mut limit = |budget: &str| -> Result<bool> {
        let update = LimitsUpdate {
            budgets: Some(vec![budget.parse()?]),
            ..LimitsUpdate::default()
        };
        store.restrict_project(&update)?;
        let name = format!("more-{}", RequestId::new());
        let created = store.create_instance(new_instance(RequestId::new(), testing::spec(&name)));
        Ok(created.is_ok())
    };
    assert!(limit("gpu_seconds=0/day")?);
    assert!(limit("function_calls=0/day")?);
    assert!(!limit("vcpu_seconds=0/day")?);
    Ok(())
}

#[test]
fn test_a_removed_project_still_counts_for_the_one_above() -> Result {
    let mut store = testing::store()?;
    let x = team(&mut store)?;
    let request = CreateRequest {
        request_id: RequestId::new(),
        path: "team/gone".into(),
        kind: None,
        profile: None,
        labels: Default::default(),
    };
    let gone = store.create_project(&request, at(0))?.id;
    let owner = Owner::new(gone, "function", "f", "resize", &Labels::default());
    let tx = store.connection.write()?;
    let mut ledger = Ledger::open(&tx)?;
    ledger.add(&owner, Meter::FunctionCalls.into(), at(0), 3 * MILLI)?;
    ledger.write(&tx)?;
    tx.commit()?;
    store.remove_project(gone)?;
    let query = Query {
        by: Grouping::Child,
        ..Query::default()
    };
    let totals = store.usage_totals(Scope::Subtree(x), &query)?;
    assert_eq!(total(&totals, Meter::FunctionCalls), 3 * MILLI);
    assert_eq!(totals[0].name, Some(gone.to_string()));
    Ok(())
}

#[test]
fn test_exports_return_closed_hours_once_in_order() -> Result {
    let mut store = testing::store()?;
    running(&mut store, "app")?;
    sample(&mut store, at(0))?;
    for minute in 1..=150 {
        sample(&mut store, at(minute * 60_000))?;
    }

    let first = store.export_usage(Scope::All, None)?;
    assert_eq!(first.closed_before, at(2 * HOUR_MS));
    let hours: Vec<UnixMillis> = first.buckets.iter().map(|bucket| bucket.hour).collect();
    assert!(hours.windows(2).all(|pair| pair[0] <= pair[1]));
    assert_eq!(hours.first(), Some(&at(0)));
    assert_eq!(first.next, Some(at(HOUR_MS)));
    let second = store.export_usage(Scope::All, first.next)?;
    assert_eq!(second.buckets, []);
    assert_eq!(second.next, first.next);
    Ok(())
}

#[test]
fn test_a_spent_budget_refuses_new_work_and_a_stopping_one_suspends() -> Result {
    let mut store = testing::store()?;
    let project = team(&mut store)?;
    store.set_scope(Scope::Project(project));
    held(&mut store, "app", at(0))?;
    let now = at(120_000);
    sample(&mut store, at(0))?;
    sample(&mut store, now)?;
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
    assert!(store.enforce_budgets(now)?.suspended.is_empty());

    let update = LimitsUpdate {
        budgets: Some(vec!["instance_seconds=60/day:stop".parse()?]),
        ..LimitsUpdate::default()
    };
    store.restrict_project(&update)?;
    let suspended = store.enforce_budgets(now)?.suspended;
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
    store.create_volume(
        RequestId::new(),
        Valid::create(spec)?,
        node(),
        UnixMillis::now(),
    )?;
    sample(&mut store, at(0))?;
    sample(&mut store, at(60_000))?;
    let query = Query {
        by: Grouping::Owner,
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
        held(&mut store, name, at(0))?;
    }
    store.set_scope(Scope::All);
    sample(&mut store, at(0))?;
    sample(&mut store, at(60_000))?;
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
