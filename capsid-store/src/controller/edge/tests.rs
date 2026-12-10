use capsid_core::{Category, testing::Result};
use capsid_model::{
    ApiKeyId, ProjectId, RequestId, Valid,
    edge::{Access, ApiKey, Destination, KeyGrant, RouteSpec},
    profile::{PolicyUpdate, ProfileUpdate},
    project::CreateRequest,
    time::UnixMillis,
};

use crate::{ControllerStore, scope::Scope, testing};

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
        "customer",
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
            profile: profile.map(Into::into),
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
