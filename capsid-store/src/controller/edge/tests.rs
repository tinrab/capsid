use std::{collections::BTreeSet, time::Duration};

use capsid_core::{Category, testing::Result};
use capsid_model::{
    ApiKeyId, ObservedState, ProjectId, ReporterId, RequestId, Valid,
    edge::{Access, Answers, ApiKey, Destination, KeyGrant, RouteSpec, Traffic, Used},
    metrics::Times,
    price::{Change, SetRequest},
    profile::{LimitsUpdate, PolicyUpdate, ProfileUpdate},
    project::{CreateRequest, UpdateRequest},
    script::{CONTROL_PORT, HOST_WORKLOAD, Module, ModuleKind, Spec as ScriptSpec},
    time::UnixMillis,
    usage::{MILLI, Meter},
    workload::State,
};

use crate::{
    ControllerStore,
    scope::Scope,
    testing::{self, scripts::script_host_replica},
};

const NOW: UnixMillis = UnixMillis::from_ms(1_000);

fn profile(store: &mut ControllerStore, hosts: &str, public_routes: bool) -> Result {
    profile_of(store, None, hosts, public_routes)
}

fn profile_of(
    store: &mut ControllerStore,
    owner: Option<ProjectId>,
    hosts: &str,
    public_routes: bool,
) -> Result {
    let policy = PolicyUpdate {
        hosts: Some(hosts.parse()?),
        public_routes: Some(public_routes),
        ..PolicyUpdate::default()
    };
    store.put_profile(
        owner,
        &testing::valid_name("customer"),
        &ProfileUpdate {
            policy,
            ..ProfileUpdate::default()
        },
    )?;
    Ok(())
}

fn project(store: &mut ControllerStore, path: &str, profile: Option<&str>) -> Result<ProjectId> {
    store.set_scope(Scope::All);
    let project = store.create_project(
        &CreateRequest {
            request_id: RequestId::new(),
            path: path.into(),
            kind: None,
            profile: profile.map(testing::valid_name),
            labels: Default::default(),
        },
        NOW,
    )?;
    Ok(project.id)
}

fn spec(host: Option<&str>, path: &str) -> Result<Valid<RouteSpec>> {
    Ok(Valid::create(serde_json::from_value(serde_json::json!({
        "host": host,
        "path": path,
        "target": {"kind": "service", "service": "web", "port": 80},
    }))?)?)
}

fn put(
    store: &mut ControllerStore,
    project: ProjectId,
    name: &str,
    spec: Valid<RouteSpec>,
) -> Result<capsid_database::Result<String>> {
    store.set_scope(Scope::Project(project));
    Ok(store
        .put_route(&name.parse()?, spec, NOW)
        .map(|route| route.host))
}

fn refused(result: capsid_database::Result<String>) -> Option<Category> {
    result.err().map(|error| error.category())
}

#[test]
fn test_projects_with_one_profile_get_names_of_their_own() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "apps.example", true)?;
    let acme = project(&mut store, "acme", Some("customer"))?;
    // A parent can't give away more than it has.
    profile_of(&mut store, Some(acme), "any", true)?;
    let shop = project(&mut store, "acme/shop", Some("customer"))?;
    let plain = project(&mut store, "acme/plain", None)?;
    let other = project(&mut store, "other", Some("customer"))?;
    assert_eq!(
        put(&mut store, acme, "chat", spec(None, "/")?)??,
        "chat.acme.apps.example"
    );
    assert_eq!(
        put(&mut store, shop, "chat", spec(None, "/")?)??,
        "chat.shop.acme.apps.example"
    );
    assert_eq!(
        put(&mut store, plain, "chat", spec(None, "/")?)??,
        "chat.plain.acme.apps.example"
    );
    let outside = put(
        &mut store,
        shop,
        "out",
        spec(Some("x.acme.apps.example"), "/")?,
    )?;
    assert_eq!(refused(outside), Some(Category::PermissionDenied));
    for host in ["x.acme.apps.example", "apps.example", "x.example"] {
        let taken = put(&mut store, other, "chat", spec(Some(host), "/")?)?;
        assert_eq!(refused(taken), Some(Category::PermissionDenied), "{host}");
    }
    Ok(())
}

#[test]
fn test_projects_without_a_domain_get_local_names_of_their_own() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "any", true)?;
    let acme = project(&mut store, "acme", Some("customer"))?;
    let dev = project(&mut store, "acme/dev", None)?;
    let inner = project(&mut store, "acme/dev/inner", None)?;
    for (project, expected) in [
        (acme, "web.localhost"),
        (dev, "web.dev.localhost"),
        (inner, "web.inner.dev.localhost"),
    ] {
        assert_eq!(
            put(&mut store, project, "web", spec(None, "/")?)??,
            expected
        );
    }
    Ok(())
}

#[test]
fn test_a_host_belongs_to_one_project() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "any", true)?;
    let first = project(&mut store, "first", Some("customer"))?;
    let second = project(&mut store, "second", Some("customer"))?;
    put(&mut store, first, "api", spec(Some("a.example"), "/v1")?)??;
    put(&mut store, first, "web", spec(Some("a.example"), "/")?)??;
    let same = put(&mut store, first, "two", spec(Some("a.example"), "/v1")?)?;
    assert_eq!(refused(same), Some(Category::Conflict));
    // Another path of the host would let it read the first project's requests.
    let beside = put(&mut store, second, "api", spec(Some("a.example"), "/v2")?)?;
    assert_eq!(refused(beside), Some(Category::Conflict));
    // Changing a route keeps its place.
    put(&mut store, first, "api", spec(Some("a.example"), "/v2")?)??;
    assert_eq!(store.list_routes()?.len(), 2);
    Ok(())
}

#[test]
fn test_a_route_needs_a_domain_and_may_need_a_key() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "none", false)?;
    let project = project(&mut store, "acme", Some("customer"))?;
    let none = put(&mut store, project, "web", spec(Some("a.example"), "/")?)?;
    assert_eq!(refused(none), Some(Category::PermissionDenied));
    store.set_scope(Scope::All);
    profile(&mut store, "any", false)?;
    let mut open = spec(Some("a.example"), "/")?.into_inner();
    open.access = Access::Public;
    let open = put(&mut store, project, "web", Valid::create(open)?)?;
    assert_eq!(refused(open), Some(Category::PermissionDenied));
    put(&mut store, project, "web", spec(Some("a.example"), "/")?)??;
    Ok(())
}

#[test]
fn test_a_route_follows_the_terms_of_its_project() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "any", true)?;
    let acme = project(&mut store, "acme", Some("customer"))?;
    let mut open = spec(Some("a.example"), "/")?.into_inner();
    open.access = Access::Public;
    put(&mut store, acme, "web", Valid::create(open)?)??;
    let access = |store: &ControllerStore| -> Result<Option<Access>> {
        Ok(store
            .edge_table(NOW)?
            .routes
            .first()
            .map(|route| route.access))
    };
    store.set_scope(Scope::All);
    assert_eq!(access(&store)?, Some(Access::Public));
    profile(&mut store, "any", false)?;
    assert_eq!(access(&store)?, Some(Access::Key));
    profile(&mut store, "apps.example", false)?;
    assert_eq!(access(&store)?, None);

    // The host is free for a project that may have it.
    let other = project(&mut store, "other", None)?;
    store.set_scope(Scope::All);
    store.update_project(
        "other",
        &UpdateRequest {
            domains: [("a.example".to_owned(), true)].into(),
            ..UpdateRequest::default()
        },
        NOW,
    )?;
    put(&mut store, other, "web", spec(Some("a.example"), "/")?)??;
    store.set_scope(Scope::All);
    assert_eq!(store.list_routes()?.len(), 1);
    Ok(())
}

#[test]
fn test_a_project_takes_only_its_part_of_the_edges() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "any", true)?;
    let acme = project(&mut store, "acme", Some("customer"))?;
    let mut routes = BTreeSet::new();
    for index in 0..60 {
        let name = format!("{index:0>63}");
        put(
            &mut store,
            acme,
            &name,
            spec(Some("a.example"), &format!("/{index}"))?,
        )??;
        routes.insert(name.parse()?);
    }

    let mut refusal = None;
    for index in 0..400 {
        let key = ApiKey {
            id: ApiKeyId::new(),
            project: acme,
            name: format!("key-{index}").parse()?,
            grant: KeyGrant {
                routes: routes.clone(),
                ..KeyGrant::default()
            },
            created_at: NOW,
        };
        if let Err(error) = store.create_api_key(RequestId::new(), &key, &format!("{index}")) {
            refusal = Some(error.category());
            break;
        }
    }
    assert_eq!(refusal, Some(Category::QuotaExceeded));
    Ok(())
}

#[test]
fn test_a_table_has_the_keys_that_still_work() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "any", true)?;
    let project = project(&mut store, "acme", Some("customer"))?;
    put(&mut store, project, "web", spec(Some("a.example"), "/")?)??;
    let key = |name: &str, routes: &[&str], expires_at| -> Result<ApiKey> {
        Ok(ApiKey {
            id: ApiKeyId::new(),
            project,
            name: name.parse()?,
            grant: KeyGrant {
                routes: routes
                    .iter()
                    .map(|route| route.parse())
                    .collect::<Result<_, _>>()?,
                expires_at,
                requests_per_minute: None,
            },
            created_at: NOW,
        })
    };
    store.create_api_key(RequestId::new(), &key("kept", &["web"], None)?, "aa")?;
    let short = key("short", &[], Some(NOW.after(10)))?;
    store.create_api_key(RequestId::new(), &short, "bb")?;
    let missing = store.create_api_key(RequestId::new(), &key("bad", &["nope"], None)?, "cc");
    assert_eq!(
        missing.err().map(|error| error.category()),
        Some(Category::NotFound)
    );

    let table = store.edge_table(NOW)?;
    assert_eq!(table.keys.len(), 2);
    assert_eq!(table.routes[0].to, Destination::Missing);
    let later = store.edge_table(NOW.after(10))?;
    assert_eq!(later.keys.keys().collect::<Vec<_>>(), ["aa"]);
    store.remove_api_key("kept")?;
    assert!(store.edge_table(NOW.after(10))?.keys.is_empty());
    Ok(())
}

#[test]
fn test_a_project_gets_a_domain_from_one_that_has_it() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "apps.example", true)?;
    let acme = project(&mut store, "acme", Some("customer"))?;
    let shop = project(&mut store, "acme/shop", None)?;
    let other = project(&mut store, "other", Some("customer"))?;
    let change = |store: &mut ControllerStore, project: ProjectId, domain: &str, given| {
        store.set_scope(Scope::All);
        let update = UpdateRequest {
            domains: [(domain.to_owned(), given)].into(),
            ..UpdateRequest::default()
        };
        store
            .update_project(project, &update, NOW)
            .map(|_| String::new())
    };
    let own = || spec(Some("shop.example"), "/");
    for foreign in ["shop.example", "web.other.apps.example"] {
        let taken = change(&mut store, shop, foreign, true);
        assert_eq!(
            refused(taken),
            Some(Category::PermissionDenied),
            "{foreign}"
        );
    }

    change(&mut store, acme, "shop.example", true)?;
    let early = put(&mut store, shop, "web", own()?)?;
    assert_eq!(refused(early), Some(Category::PermissionDenied));
    change(&mut store, shop, "shop.example", true)?;
    put(&mut store, shop, "web", own()?)??;
    put(&mut store, shop, "chat", spec(None, "/")?)??;
    let beside = put(
        &mut store,
        other,
        "web",
        spec(Some("www.shop.example"), "/")?,
    )?;
    assert_eq!(refused(beside), Some(Category::PermissionDenied));

    change(&mut store, acme, "shop.example", false)?;
    store.set_scope(Scope::Project(shop));
    let left: Vec<_> = store.list_routes()?.into_iter().map(|r| r.host).collect();
    assert_eq!(left, ["chat.shop.acme.apps.example"]);
    let late = put(&mut store, shop, "web", own()?)?;
    assert_eq!(refused(late), Some(Category::PermissionDenied));
    Ok(())
}

#[test]
fn test_a_budget_of_money_closes_routes_if_requests_cost_any() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "apps.example", true)?;
    let update = ProfileUpdate {
        limits: LimitsUpdate {
            budgets: Some(vec!["cost=1/day".parse()?]),
            ..LimitsUpdate::default()
        },
        ..ProfileUpdate::default()
    };
    store.put_profile(None, &testing::valid_name("customer"), &update)?;
    let acme = project(&mut store, "acme", Some("customer"))?;
    put(&mut store, acme, "web", spec(None, "/")?)??;
    let route = store.list_routes()?.remove(0).id;
    store.set_scope(Scope::All);
    store.sample_usage(NOW, &Default::default())?;
    let spent =
        |store: &ControllerStore| -> Result<bool> { Ok(store.edge_table(NOW)?.routes[0].spent) };
    let traffic = Traffic {
        edge: ReporterId::new(),
        sequence: 1,
        routes: [(
            route,
            Used {
                requests: 100,
                bytes: 1,
            },
        )]
        .into(),
        answers: Default::default(),
    };
    store.report_traffic(&traffic, NOW)?;
    assert!(!spent(&store)?);
    store.set_prices(
        None,
        &SetRequest {
            project: None,
            prices: vec![Change {
                item: Meter::RouteRequests.into(),
                price: Some("0.1".parse()?),
            }],
            from: None,
        },
        NOW,
    )?;
    assert!(spent(&store)?);
    Ok(())
}

#[test]
fn test_traffic_is_counted_once_and_closes_routes_when_a_budget_is_used_up() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "apps.example", true)?;
    let limits = LimitsUpdate {
        budgets: Some(vec!["route_requests=10/day".parse()?]),
        ..LimitsUpdate::default()
    };
    let update = ProfileUpdate {
        limits,
        ..ProfileUpdate::default()
    };
    store.put_profile(None, &testing::valid_name("customer"), &update)?;
    let acme = project(&mut store, "acme", Some("customer"))?;
    put(&mut store, acme, "web", spec(None, "/")?)??;
    let route = store.list_routes()?.remove(0).id;
    let edge = ReporterId::new();
    // Budgets count from the first sample on.
    store.sample_usage(NOW, &Default::default())?;
    let traffic = |sequence, requests| Traffic {
        edge,
        sequence,
        routes: [(route, Used { requests, bytes: 1 })].into(),
        answers: [(
            route,
            Answers {
                statuses: [(200, requests)].into(),
                times: Times::of(Duration::from_secs(1)),
            },
        )]
        .into(),
    };
    let spent =
        |store: &ControllerStore| -> Result<bool> { Ok(store.edge_table(NOW)?.routes[0].spent) };
    for _ in 0..3 {
        store.report_traffic(&traffic(1, 9), NOW)?;
    }
    assert!(!spent(&store)?);
    store.report_traffic(&traffic(2, 1), NOW)?;
    assert!(spent(&store)?);

    // What is counted for metrics counts once too, and starts over with a new
    // route.
    let measured = |store: &ControllerStore| -> Result<_> {
        let routes = store.measures(Scope::Subtree(acme))?.routes;
        Ok((routes[0].answers.clone(), routes[0].times.count()))
    };
    assert_eq!(measured(&store)?, ([("200".to_owned(), 10)].into(), 2));
    let used = store.measures(Scope::Subtree(acme))?.projects[0]
        .usage
        .clone();
    assert!(
        used.contains(&(Meter::RouteRequests, None, 10 * MILLI)),
        "{used:?}"
    );
    store.remove_route(route, NOW)?;
    put(&mut store, acme, "web", spec(None, "/")?)??;
    assert_eq!(measured(&store)?.1, 0);
    Ok(())
}

#[test]
fn test_a_script_route_reaches_the_control_port_of_the_projects_script_host() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "any", true)?;
    let acme = project(&mut store, "acme", Some("customer"))?;
    let route: RouteSpec = serde_json::from_value(serde_json::json!({
        "host": "hello.example",
        "target": {"kind": "script", "script": "hello"},
    }))?;
    put(&mut store, acme, "hello", Valid::create(route)?)??;
    let destination = |store: &mut ControllerStore| -> Result<Destination> {
        store.set_scope(Scope::All);
        let table = store.edge_table(NOW)?;
        store.set_scope(Scope::Project(acme));
        Ok(table.routes.first().ok_or("missing route")?.to.clone())
    };
    // Without the script and a host, the route leads nowhere.
    assert_eq!(destination(&mut store)?, Destination::Missing);

    let script: ScriptSpec =
        serde_json::from_value(serde_json::json!({"name": "hello", "main": "index.js"}))?;
    let modules = vec![Module {
        name: "index.js".to_owned(),
        kind: ModuleKind::Esm,
        source: "export default {}".to_owned(),
    }];
    store.deploy_script(RequestId::new(), Valid::create(script)?, modules, NOW)?;
    let (replica, new) = script_host_replica(&mut store)?;
    let instance = store.create_instance(new)?.instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
        UnixMillis::now(),
    )?;
    let host = store.find_workload(HOST_WORKLOAD)?;
    store.observe_replica(
        host.id,
        replica,
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
        NOW,
    )?;
    let Destination::Service {
        workload,
        port,
        backends,
        script,
        ..
    } = destination(&mut store)?
    else {
        return Err("a script route leads to the script host".into());
    };
    assert_eq!((workload, port), (host.id, CONTROL_PORT));
    assert_eq!(script, Some("hello".parse()?));
    assert_eq!(
        backends
            .iter()
            .map(|backend| backend.instance)
            .collect::<Vec<_>>(),
        vec![instance.id]
    );
    // Edges may reach the host's control port on its worker.
    assert!(
        store
            .edge_ports(instance.worker)?
            .iter()
            .any(|exposed| exposed.port == CONTROL_PORT && exposed.backend.instance == instance.id)
    );
    Ok(())
}

#[test]
fn test_a_cluster_has_one_public_route_to_the_api() -> Result {
    let mut store = testing::store()?;
    // The project may not have public routes of its own.
    profile(&mut store, "any", false)?;
    let acme = project(&mut store, "acme", Some("customer"))?;
    let api = |host: &str| -> Result<Valid<RouteSpec>> {
        Ok(Valid::create(serde_json::from_value(serde_json::json!({
            "host": host,
            "target": {"kind": "api"},
            "access": "public",
        }))?)?)
    };
    // The API checks each request itself, so its route takes no key.
    let keyed: RouteSpec = serde_json::from_value(serde_json::json!({
        "host": "capsid.example",
        "target": {"kind": "api"},
    }))?;
    assert!(Valid::create(keyed).is_err());
    put(&mut store, acme, "api", api("capsid.example")?)??;
    // Changing it keeps it the only one.
    put(&mut store, acme, "api", api("capsid.example")?)??;
    let second = put(&mut store, acme, "other", api("other.example")?)?;
    assert_eq!(refused(second), Some(Category::Conflict));

    store.set_scope(Scope::All);
    let table = store.edge_table(NOW)?;
    let route = table.routes.first().ok_or("missing route")?;
    assert_eq!(
        (&route.to, route.access),
        (&Destination::Api, Access::Public)
    );
    assert!(store.serves_api("capsid.example")?);
    assert!(!store.serves_api("other.example")?);
    Ok(())
}
