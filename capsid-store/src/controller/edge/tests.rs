use capsid_core::{Category, testing::Result, units::MINUTE_MS};
use capsid_model::{
    ApiKeyId, DEVTOOLS_RELAY_PORT, InstanceSpec, Name, ProjectId, RequestId, SCREEN_PORT, Valid,
    access::Principal,
    edge::{
        Access, ApiKey, Destination, KeyGrant, RouteSpec, Target,
        links::{CreateLink, LinkKind},
    },
    profile::{PolicyUpdate, ProfileUpdate},
    project::{CreateRequest, UpdateRequest},
    time::UnixMillis,
};

use crate::{ControllerStore, Opener, scope::Scope, testing};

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
fn test_a_route_needs_a_key_where_public_routes_are_not_allowed() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "any", false)?;
    let project = project(&mut store, "acme", Some("customer"))?;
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

    let table = store.edge_table(NOW)?;
    assert_eq!(table.keys.len(), 2);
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
fn test_a_route_to_screens_shows_only_sandboxes_of_its_project_with_a_screen() -> Result {
    let mut store = testing::store()?;
    profile(&mut store, "any", false)?;
    let acme = project(&mut store, "acme", Some("customer"))?;
    let other = project(&mut store, "other", Some("customer"))?;
    for (project, name, screen) in [
        (acme, "shown", true),
        (acme, "plain", false),
        (other, "theirs", true),
    ] {
        store.set_scope(Scope::Project(project));
        let spec = InstanceSpec {
            screen,
            ..testing::spec(name)
        };
        testing::running_instance(&mut store, testing::new_instance(RequestId::new(), spec))?;
    }

    let mut screens = spec(Some("a.example"), "/")?.into_inner();
    screens.target = Target::Screens;
    put(&mut store, acme, "screens", Valid::create(screens)?)??;
    let table = store.edge_table(NOW)?;
    let Destination::Screens { sandboxes } = &table.routes[0].to else {
        return Err("the route leads elsewhere".into());
    };
    let names: Vec<&str> = sandboxes.keys().map(Name::as_str).collect();
    assert_eq!(names, ["shown"]);
    let ports = store.edge_ports(testing::node())?;
    let ports: Vec<_> = ports.iter().map(|published| published.port).collect();
    assert_eq!(ports, [SCREEN_PORT, DEVTOOLS_RELAY_PORT]);
    Ok(())
}

#[test]
fn test_edges_refuse_a_link_that_was_ended_until_its_time_is_up() -> Result {
    let mut store = testing::store()?;
    let keyring = testing::keyring(&mut store)?;
    let root = keyring.root()?;
    store.maintain_identity(&root, NOW)?;
    let spec = InstanceSpec {
        screen: true,
        ..testing::spec("box")
    };
    let request = testing::new_instance(RequestId::new(), spec);
    let instance = testing::running_instance(&mut store, request)?;
    let screens = serde_json::from_value(serde_json::json!({
        "host": "screens.localhost",
        "access": "people",
        "target": {"kind": "screens"},
    }))?;
    put(
        &mut store,
        instance.project,
        "screens",
        Valid::create(screens)?,
    )??;

    let mut links = Vec::new();
    for _ in 0..2 {
        let create = CreateLink {
            kind: LinkKind::Control,
            ttl_ms: MINUTE_MS,
            embed: Default::default(),
        };
        let opener = Opener {
            principal: Principal::Root,
            subject: None,
            groups: Vec::new(),
            expires_at: None,
        };
        let made = store.create_link(&root, &instance, Valid::create(create)?, opener, NOW)?;
        links.push(made);
    }
    store.remove_link(instance.id, links[0].id, NOW)?;

    let live = store.list_links(instance.id, NOW)?;
    let live: Vec<_> = live.iter().map(|link| link.id).collect();
    assert_eq!(live, [links[1].id]);
    let withdrawn = |now| -> Result<bool> {
        let table = store.edge_table(now)?;
        Ok(table.withdrawn_links.contains(&links[0].id))
    };
    assert!(withdrawn(NOW)?);
    assert!(!withdrawn(links[0].expires_at)?);
    Ok(())
}
