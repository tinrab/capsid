mod addresses;
mod file_links;
mod links;
mod opener;
mod passes;

use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    iter,
    num::NonZeroU16,
};

use capsid_core::units::MIB;
use capsid_database::{Resource, Result, StoreError, records, target::Target as Lookup};
use capsid_model::{
    ApiKeyId, DEVTOOLS_RELAY_PORT, DesiredState, Instance, InstanceId, Name, NodeId, ProjectId,
    RequestId, RouteId, SCREEN_PORT, Valid,
    cluster::Labels,
    durable::{ClassState, DurableClass},
    edge::{
        self, Access, ApiKey, Destination, Exposed, Hosts, KeySource, LOCAL_DOMAIN, Replicas,
        Route, RouteSpec, Shown, Table, TableKey, TableRoute, Target, Traffic,
    },
    event::{Detail, Kind as EventKind},
    function::Function,
    load::Wakes,
    private_network::{Canary, Endpoint},
    profile::Terms,
    project::{Limit, Overrun, Project},
    script::{CONTROL_PORT, Script},
    time::UnixMillis,
    usage::{MILLI, Meter, hour_of},
    workload::{Kind, Lifecycle, State, UpdateStatus, Workload},
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, certificates,
        durables::shard_routes,
        events,
        functions::find_callable,
        measures::{self, Counted, Counter},
        metering::{self, Ledger, Owner, prices},
        projects::{self, quota, terms, terms_for},
        scripts::get_project_host,
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

pub use self::{file_links::LinkedFile, links::MadeLink, opener::Opener, passes::OPEN_ROUTE};

// Of one project, in a route to its screens.
const MAX_SCREENS: usize = 256;

const LIST_ROUTES: &str = concat!(
    "
    SELECT record FROM edge_routes
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY name, id"
);

const STORED_BYTES: &str = concat!(
    "
    SELECT SUM(bytes) FROM (
        SELECT length(record) AS bytes FROM edge_routes WHERE ",
    in_scope!("?1"),
    "
        UNION ALL
        SELECT length(record) FROM api_keys WHERE ",
    in_scope!("?1"),
    "
    )"
);

// The newest first.
const LIST_WITH_SCREENS: &str = concat!(
    "
    SELECT record FROM instances
    WHERE name IS NOT NULL
        AND json_extract(record, '$.spec.screen') IS TRUE
        AND (",
    in_scope!("?1"),
    ")
    ORDER BY rowid DESC"
);

const LIST_ALL_ROUTES: &str = "SELECT record FROM edge_routes ORDER BY id";

const PUT_ROUTE: &str = "
    INSERT INTO edge_routes (id, project, name, host, path, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)
    ON CONFLICT(id) DO UPDATE
    SET host = excluded.host, path = excluded.path, record = excluded.record";

const DELETE_ROUTE: &str = "DELETE FROM edge_routes WHERE id = ?1";

// A host belongs to one project, whatever the paths of its routes.
const HOST_TAKEN: &str =
    "SELECT EXISTS(SELECT 1 FROM edge_routes WHERE host = ?1 AND project <> ?2)";

const PATH_TAKEN: &str = "
    SELECT EXISTS(SELECT 1 FROM edge_routes WHERE host = ?1 AND path = ?2 AND id <> ?3)";

const LIST_EDGE_NODES: &str = "SELECT node FROM edge_nodes";

const INSERT_EDGE_NODE: &str = "INSERT INTO edge_nodes (node) VALUES (?1) ON CONFLICT DO NOTHING";

const DELETE_EDGE_NODE: &str = "DELETE FROM edge_nodes WHERE node = ?1";

const LIST_API_KEYS: &str = concat!(
    "
    SELECT record FROM api_keys
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY name, id"
);

const LIST_ALL_API_KEYS: &str = "SELECT secret_sha256, record FROM api_keys ORDER BY id";

const INSERT_API_KEY: &str =
    "INSERT INTO api_keys (id, project, name, secret_sha256, record) VALUES (?1, ?2, ?3, ?4, ?5)";

const DELETE_API_KEY: &str = "DELETE FROM api_keys WHERE id = ?1";

// A quarter of what an edge holds.
const MAX_PROJECT_BYTES: u64 = MIB / 2;

named::named!(Route {
    id: RouteId,
    resource: Route,
    table: "edge_routes"
});

named::named!(ApiKey {
    id: ApiKeyId,
    resource: ApiKey,
    table: "api_keys"
});

// The hosts that a project's routes may have. Each project below a domain gets
// its own name there, so two with the same profile can't take each other's.
fn hosts(connection: &Connection, project: ProjectId) -> Result<Hosts> {
    let mut hosts = Hosts::Any;
    for level in terms(connection, project)?.levels {
        if let Some(profile) = &level.profile {
            hosts = hosts.narrow(&profile.policy.hosts);
        }

        if let Hosts::Below(domain) = &hosts {
            let name = projects::find(connection, level.project)?.name;
            hosts = Hosts::Below(format!("{name}.{domain}"));
        }
    }
    Ok(hosts)
}

fn api_routes(connection: &Connection) -> Result<Vec<Route>> {
    let mut routes = records::list::<Route>(connection, LIST_ALL_ROUTES, [])?;
    routes.retain(|route| route.spec.target == Target::Api);
    Ok(routes)
}

// Whether a route of the project may have the host: through its profiles, or
// through a domain that was given to it and that its parent still has.
fn may_have(connection: &Connection, project: ProjectId, host: &str) -> Result<bool> {
    if hosts(connection, project)?.allow(host) {
        return Ok(true);
    }

    for level in projects::path_to(connection, project)?.iter().rev() {
        if !level
            .domains
            .iter()
            .any(|domain| edge::within(host, domain))
        {
            return Ok(false);
        }

        match level.parent {
            Some(parent) if !hosts(connection, parent)?.allow(host) => {}
            _ => return Ok(true),
        }
    }
    Ok(false)
}

// A project gives away only what it has. When a domain is taken away, the
// routes that needed it go too, also those of projects below.
pub(crate) fn change_domains(
    connection: &Connection,
    project: &Project,
    domains: &BTreeMap<String, bool>,
    now: UnixMillis,
) -> Result<()> {
    for (domain, given) in domains {
        if *given
            && let Some(parent) = project.parent
            && !may_have(connection, parent, domain)?
        {
            return Err(StoreError::denied(format!(
                "the project above doesn't have {domain} itself"
            )));
        }
    }

    if domains.values().all(|given| *given) {
        return Ok(());
    }

    let below = Scope::Subtree(project.id).glob();
    for route in records::list::<Route>(connection, LIST_ROUTES, [below])? {
        let taken = domains
            .iter()
            .any(|(domain, given)| !given && edge::within(&route.host, domain));
        if taken && !may_have(connection, route.project, &route.host)? {
            delete(connection, &route, now)?;
        }
    }
    Ok(())
}

// The projects below the top one have their names in it, as below a domain, so
// each can have a route of the same name.
fn local_host(connection: &Connection, project: ProjectId, name: &Name) -> Result<String> {
    let mut host = name.to_string();
    for level in projects::path_to(connection, project)?.iter().skip(1).rev() {
        host = format!("{host}.{}", level.name);
    }
    Ok(format!("{host}.{LOCAL_DOMAIN}"))
}

fn host(
    connection: &Connection,
    project: ProjectId,
    name: &Name,
    spec: &RouteSpec,
) -> Result<String> {
    let hosts = hosts(connection, project)?;
    let host = match (&spec.host, &hosts) {
        (Some(host), _) => host.clone(),
        (None, Hosts::Below(domain)) => format!("{name}.{domain}"),
        (None, Hosts::Any) => local_host(connection, project, name)?,
        (None, Hosts::None) => {
            return Err(StoreError::invalid(
                "the project has no domain, so the route needs a host, such as chat.acme.example",
            ));
        }
    };
    edge::validate_host(&host)?;
    if !may_have(connection, project, &host)? {
        return Err(StoreError::denied(match hosts {
            Hosts::Below(domain) => {
                format!("the project's routes have hosts below {domain}, not {host}")
            }
            _ => "the project may have no routes; the provider can give it a domain with `capsid profile put PROFILE --hosts DOMAIN`".to_owned(),
        }));
    }
    Ok(host)
}

// A route, or what is left of one that was removed.
struct Routed<'a> {
    route: &'a Route,

    removed: bool,
}

impl events::Evented for Routed<'_> {
    const KIND: EventKind = EventKind::Route;

    fn project(&self) -> ProjectId {
        self.route.project
    }

    fn object(&self) -> String {
        self.route.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.route.name.to_string())
    }

    // Who may call is what matters most about it.
    fn state(&self) -> String {
        if self.removed {
            events::REMOVED.to_owned()
        } else {
            self.route.spec.access.to_string()
        }
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let place = |routed: &Self| {
            let route = routed.route;
            (
                format!("{}{}", route.host, route.spec.path),
                route.spec.target.to_string(),
            )
        };
        let (address, target) = place(after);
        if before.is_some_and(|before| place(before) == (address.clone(), target.clone())) {
            return Vec::new();
        }
        vec![Detail::Route { address, target }]
    }
}

// The hosts of the routes that edges serve.
pub(crate) fn served_hosts(connection: &Connection) -> Result<BTreeSet<String>> {
    let mut hosts = BTreeSet::new();
    for route in records::list::<Route>(connection, LIST_ALL_ROUTES, [])? {
        if !hosts.contains(&route.host) && may_have(connection, route.project, &route.host)? {
            hosts.insert(route.host);
        }
    }
    Ok(hosts)
}

pub(crate) fn routes_in(connection: &Connection, scope: Scope) -> Result<Vec<Route>> {
    records::list(connection, LIST_ROUTES, [scope.glob()])
}

fn top_level(connection: &Connection, project: ProjectId) -> Result<ProjectId> {
    Ok(projects::path_ids(connection, project)?
        .first()
        .copied()
        .unwrap_or(project))
}

// Every edge holds the routes and keys of all projects in one table, so a
// top-level project, with those below it, gets a part of that.
fn check_room(connection: &Connection, project: ProjectId) -> Result<()> {
    let top = top_level(connection, project)?;
    let bytes: Option<u64> =
        records::value(connection, STORED_BYTES, [Scope::Subtree(top).glob()])?;
    if bytes.unwrap_or_default() > MAX_PROJECT_BYTES {
        return Err(StoreError::quota_exceeded(
            "the project's routes and API keys take too much room at the edges; remove some, or let keys name fewer routes",
        ));
    }
    Ok(())
}

fn endpoint(instance: &Instance) -> Endpoint {
    Endpoint {
        instance: instance.id,
        attempt: instance.attempt,
        node: instance.worker,
    }
}

fn delete(connection: &Connection, route: &Route, now: UnixMillis) -> Result<()> {
    records::execute(connection, DELETE_ROUTE, [route.id])?;
    measures::forget(connection, &route.id.to_string())?;
    let routed = |removed| Routed { route, removed };
    events::record(connection, Some(&routed(false)), &routed(true), now)
}

impl ControllerStore {
    pub fn put_route(
        &mut self,
        name: &Name,
        spec: Valid<RouteSpec>,
        now: UnixMillis,
    ) -> Result<Route> {
        let (home, project) = (self.home, self.project());
        let spec = spec.into_inner();
        let tx = self.connection.write()?;
        let old: Option<Route> = named::get_in(&tx, project, name)?;
        if old.is_none() {
            quota::admit_record(&tx, home, project, Limit::Routes)?;
        }

        // The API checks each request itself.
        if spec.access == Access::Public
            && spec.target != Target::Api
            && !terms_for(&tx, project, home)?.policy().public_routes
        {
            return Err(StoreError::denied(
                "the project's routes need a key; the provider can allow others with `capsid profile put PROFILE --public-routes true`",
            ));
        }

        if let Target::Durable { durable, .. } = &spec.target {
            let found: Option<DurableClass> = named::get_in(&tx, project, durable)?;
            if found.is_some_and(|class| !class.spec.is_script()) {
                return Err(StoreError::unsupported(format!(
                    "durable class {durable} is backed by an image; routes lead to script classes"
                )));
            }
        }

        let replaced = old.as_ref().map(|old| old.id);
        if spec.target == Target::Api
            && api_routes(&tx)?
                .iter()
                .any(|other| Some(other.id) != replaced)
        {
            return Err(StoreError::conflict(
                "the cluster already has a route to the API",
            ));
        }

        let host = host(&tx, project, name, &spec)?;
        let route = Route {
            id: old.as_ref().map_or_else(RouteId::new, |old| old.id),
            project,
            name: name.clone(),
            host,
            url: None,
            certificate: None,
            created_at: old.as_ref().map_or(now, |old| old.created_at),
            spec,
        };
        // A project that lost the host since makes room for this one.
        for other in records::list::<Route>(&tx, LIST_ALL_ROUTES, [])? {
            if other.host == route.host
                && other.project != project
                && !may_have(&tx, other.project, &other.host)?
            {
                delete(&tx, &other, now)?;
            }
        }

        // It doesn't say whose the host is.
        if records::exists(&tx, HOST_TAKEN, params![route.host, project])?
            || records::exists(
                &tx,
                PATH_TAKEN,
                params![route.host, route.spec.path, route.id],
            )?
        {
            return Err(StoreError::conflict(format!(
                "{}{} is in use by another route",
                route.host, route.spec.path
            )));
        }

        records::execute(
            &tx,
            PUT_ROUTE,
            params![
                route.id,
                project,
                name.as_str(),
                route.host,
                route.spec.path,
                records::encode(&route)?
            ],
        )?;
        let old = old.as_ref().map(|route| Routed {
            route,
            removed: false,
        });
        let new = Routed {
            route: &route,
            removed: false,
        };
        events::record(&tx, old.as_ref(), &new, now)?;
        check_room(&tx, project)?;
        tx.commit()?;
        Ok(route)
    }

    pub fn list_routes(&self) -> Result<Vec<Route>> {
        routes_in(&self.connection, self.scope)
    }

    pub fn find_route(&self, target: impl Into<Lookup<RouteId>>) -> Result<Route> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn remove_route(
        &mut self,
        target: impl Into<Lookup<RouteId>>,
        now: UnixMillis,
    ) -> Result<Route> {
        let tx = self.connection.write()?;
        let route: Route = named::find_named(&tx, self.scope, target)?;
        delete(&tx, &route, now)?;
        tx.commit()?;
        Ok(route)
    }

    pub fn create_api_key(
        &mut self,
        request: RequestId,
        key: &ApiKey,
        secret_sha256: &str,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        if let Some(id) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::ApiKey,
            request,
            |id: ApiKeyId| Some(id),
        )? {
            return Err(StoreError::conflict(format!(
                "request already created API key {id}; its secret is shown only once"
            )));
        }

        named::ensure_free::<ApiKey>(&tx, key.project, key.name.as_str())?;
        quota::admit_record(&tx, self.home, key.project, Limit::ApiKeys)?;
        // A misspelled name would make a key that opens nothing.
        for route in &key.grant.routes {
            if named::get_in::<Route>(&tx, key.project, route)?.is_none() {
                return Err(StoreError::missing(Resource::Route, route.to_string()));
            }
        }

        records::execute(
            &tx,
            INSERT_API_KEY,
            params![
                key.id,
                key.project,
                key.name.as_str(),
                secret_sha256,
                records::encode(key)?
            ],
        )?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::ApiKey,
            request,
            &key.id,
            key.created_at,
        )?;
        check_room(&tx, key.project)?;
        tx.commit()
    }

    pub fn list_api_keys(&self) -> Result<Vec<ApiKey>> {
        records::list(&self.connection, LIST_API_KEYS, [self.scope.glob()])
    }

    pub fn remove_api_key(&mut self, target: impl Into<Lookup<ApiKeyId>>) -> Result<ApiKey> {
        let tx = self.connection.write()?;
        let key: ApiKey = named::find_named(&tx, self.scope, target)?;
        records::execute(&tx, DELETE_API_KEY, [key.id])?;
        tx.commit()?;
        Ok(key)
    }

    // The workers that may have the routes and keys of every project.
    pub fn list_edge_nodes(&self) -> Result<BTreeSet<NodeId>> {
        Ok(records::values(&self.connection, LIST_EDGE_NODES, [])?
            .into_iter()
            .collect())
    }

    pub fn allow_edge(&mut self, node: NodeId) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(&tx, INSERT_EDGE_NODE, [node])?;
        tx.commit()
    }

    pub fn deny_edge(&mut self, node: NodeId) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(&tx, DELETE_EDGE_NODE, [node])?;
        tx.commit()
    }

    // Adds what an edge carried to the usage of the routes' projects.
    pub fn report_traffic(&mut self, traffic: &Traffic, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        if !metering::first(&tx, &traffic.edge.to_string(), traffic.sequence, now)? {
            return Ok(());
        }

        let mut ledger = Ledger::open(&tx)?;
        for (id, used) in &traffic.routes {
            // A route removed since isn't billed.
            let Some(route) = named::get_id::<Route>(&tx, id)? else {
                continue;
            };
            let labels = Labels::default();
            let owner = Owner::new(route.project, "route", route.id, &route.name, &labels);
            let mib = used.bytes.saturating_mul(MILLI).div_ceil(MIB);
            let requests = used.requests.saturating_mul(MILLI);
            for (meter, amount) in [(Meter::RouteRequests, requests), (Meter::RouteMib, mib)] {
                ledger.add(&owner, meter.into(), now, amount)?;
            }
        }

        ledger.write(&tx)?;

        for (id, answers) in &traffic.answers {
            let Some(route) = named::get_id::<Route>(&tx, id)? else {
                continue;
            };
            let counted = Counted {
                connection: &tx,
                project: route.project,
                object: route.id.to_string(),
            };
            for (status, count) in &answers.statuses {
                counted.add(Counter::Answers, &status.to_string(), *count)?;
            }

            counted.add_times(Counter::AnswerTimes, &answers.times)?;
        }

        tx.commit()
    }

    fn spent(&self, terms: &Terms, now: UnixMillis) -> Result<bool> {
        // A budget counts at the prices of the project that has it.
        let mut priced = Vec::new();
        for level in &terms.levels {
            let prices = prices::list(&self.connection, Some(level.project))?;
            priced.push(
                [Meter::RouteRequests, Meter::RouteMib]
                    .into_iter()
                    .any(|meter| {
                        prices
                            .price(&meter.into(), hour_of(now))
                            .is_some_and(|price| price.parts() > 0)
                    }),
            );
        }

        let spent = quota::spent(
            &self.connection,
            terms,
            Overrun::Refuse,
            |level, measure| measure.drawn_by_routes(priced[level]),
        )?;
        Ok(spent.is_some())
    }

    // The project that answers for the room which this one takes at the edges.
    pub fn edge_owner(&self, project: ProjectId) -> Result<ProjectId> {
        top_level(&self.connection, project)
    }

    // Everything that an edge serves, for every project.
    pub fn edge_table(&self, now: UnixMillis) -> Result<Table> {
        // What reads through the store below reads in it too.
        let tx = self.connection.snapshot()?;
        let mut routes = Vec::new();
        let mut projects = BTreeMap::new();
        for route in records::list::<Route>(&tx, LIST_ALL_ROUTES, [])? {
            let (spent, public) = match projects.entry(route.project) {
                Entry::Occupied(known) => *known.get(),
                Entry::Vacant(unknown) => {
                    let terms = terms_for(&tx, route.project, self.home)?;
                    *unknown.insert((self.spent(&terms, now)?, terms.policy().public_routes))
                }
            };
            // The project's terms may have changed since the route was made.
            if !may_have(&tx, route.project, &route.host)? {
                continue;
            }

            // The API checks each request itself, and answers for no project's
            // budget.
            let api = route.spec.target == Target::Api;
            let access = match route.spec.access {
                Access::Public if !public && !api => Access::Key,
                access => access,
            };
            let spent = spent && !api;
            routes.push(TableRoute {
                to: self.destination(&route)?,
                id: route.id,
                project: route.project,
                name: route.name,
                host: route.host,
                path: route.spec.path,
                access,
                sticky_header: route.spec.sticky_header,
                limits: route.spec.limits,
                spent,
            });
        }

        let rows: Vec<(String, String)> = records::rows(&tx, LIST_ALL_API_KEYS, [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
        let mut keys = BTreeMap::new();
        for (digest, record) in rows {
            let key: ApiKey = records::decode(&record)?;
            if key.grant.usable(now) {
                keys.insert(
                    digest,
                    TableKey {
                        id: key.id,
                        project: key.project,
                        name: key.name,
                        grant: key.grant,
                    },
                );
            }
        }
        Ok(Table {
            routes,
            keys,
            identity: self.identity_jwks()?,
            withdrawn: self.withdrawn_passes(now)?,
            withdrawn_links: self.withdrawn_links(now)?,
            certificates: certificates::served(&tx, now)?,
        })
    }

    // The ports on one worker that edges may reach. If several routes name a
    // port, the lowest limit holds, since they share the replica.
    pub fn edge_ports(&self, node: NodeId) -> Result<Vec<Exposed>> {
        let tx = self.connection.snapshot()?;
        let mut ports: BTreeMap<_, Exposed> = BTreeMap::new();
        for route in records::list::<Route>(&tx, LIST_ALL_ROUTES, [])? {
            let attached = matches!(route.spec.target, Target::Sandbox { .. } | Target::Screens);
            let max_concurrency = route.spec.limits.max_concurrency;
            // Links lead to the DevTools of a browser too.
            let devtools = (route.spec.target == Target::Screens).then_some(DEVTOOLS_RELAY_PORT);
            for replicas in self.destination(&route)?.replicas() {
                let here = replicas.backends.iter().filter(|known| known.node == node);
                let open = iter::once(replicas.port).chain(devtools);
                for (backend, port) in
                    here.flat_map(|known| open.clone().map(move |port| (*known, port)))
                {
                    ports
                        .entry((backend, port))
                        .and_modify(|old| {
                            old.attached |= attached;
                            old.max_concurrency = old.max_concurrency.min(max_concurrency);
                        })
                        .or_insert(Exposed {
                            backend,
                            port,
                            attached,
                            max_concurrency,
                        });
                }
            }
        }
        Ok(ports.into_values().collect())
    }

    // The function that a route leads to now, and the project that calls it.
    pub fn routed_function(&self, id: RouteId) -> Result<(ProjectId, Function)> {
        let tx = self.connection.snapshot()?;
        let route: Route = named::find_id(&tx, &id)?;
        match &route.spec.target {
            Target::Function { function } => Ok((
                route.project,
                find_callable(&tx, Scope::Project(route.project), function.as_str())?,
            )),
            Target::Service { .. } => Err(StoreError::denied("the route leads to a service")),
            Target::Sandbox { .. } | Target::Screens => {
                Err(StoreError::denied("the route leads to a sandbox"))
            }
            Target::Script { .. } => Err(StoreError::denied("the route leads to a script")),
            Target::Durable { .. } => Err(StoreError::denied("the route leads to a durable class")),
            Target::Api => Err(StoreError::denied("the route leads to the API")),
        }
    }

    // Whether `host` is the host of the route to the API, which the edge
    // table holds while its project may have the host.
    pub fn serves_api(&self, host: &str) -> Result<bool> {
        let tx = self.connection.snapshot()?;
        for route in api_routes(&tx)? {
            if route.host == host && may_have(&tx, route.project, host)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn destination(&self, route: &Route) -> Result<Destination> {
        match &route.spec.target {
            Target::Api => Ok(Destination::Api),
            Target::Function { function } => {
                let scope = Scope::Project(route.project);
                match find_callable(&self.connection, scope, function.as_str()) {
                    Ok(function) => Ok(Destination::Function {
                        function: function.id,
                    }),
                    Err(error) if error.is_not_found() => Ok(Destination::Missing),
                    Err(error) => Err(error),
                }
            }
            Target::Durable {
                durable,
                key_header,
            } => {
                let found: Option<DurableClass> =
                    named::get_in(&self.connection, route.project, durable)?;
                let Some(class) = found
                    .filter(|class| class.state == ClassState::Active && class.spec.is_script())
                else {
                    return Ok(Destination::Missing);
                };
                Ok(Destination::Durable {
                    class: class.id,
                    name: class.spec.name,
                    key: key_header
                        .clone()
                        .map_or(KeySource::Path, |header| KeySource::Header { header }),
                    shards: shard_routes(&self.connection, class.id)?,
                })
            }
            Target::Script { script } => {
                let found: Option<Script> = named::get_in(&self.connection, route.project, script)?;
                let host = get_project_host(&self.connection, route.project)?
                    .filter(|workload| workload.state == Lifecycle::Active);
                let (Some(_), Some(workload)) = (found, host) else {
                    return Ok(Destination::Missing);
                };
                Ok(Destination::Replicas {
                    replicas: self.replicas(&workload, CONTROL_PORT)?,
                    script: Some(script.clone()),
                })
            }
            Target::Service { service, port } => {
                let found: Option<Workload> =
                    named::get_in(&self.connection, route.project, service)?;
                let Some(workload) = found else {
                    return Ok(Destination::Missing);
                };
                let revision = self.find_workload_revision(workload.revision)?;
                if workload.state != Lifecycle::Active
                    || revision.spec.kind != Kind::Service
                    || !revision.spec.launch.exposed_ports.contains(port)
                {
                    return Ok(Destination::Missing);
                }

                Ok(Destination::Replicas {
                    replicas: self.replicas(&workload, *port)?,
                    script: None,
                })
            }
            Target::Sandbox { sandbox, port } => {
                let found: Option<Instance> =
                    named::get_in(&self.connection, route.project, sandbox)?;
                let Some(instance) = found else {
                    return Ok(Destination::Missing);
                };
                Ok(Destination::Replicas {
                    replicas: self.sandbox(&instance, *port)?,
                    script: None,
                })
            }
            Target::Screens => {
                let scope = Scope::Project(route.project).glob();
                let shown: Vec<Instance> =
                    records::list(&self.connection, LIST_WITH_SCREENS, [scope])?;
                let mut sandboxes = BTreeMap::new();
                for instance in shown {
                    if sandboxes.len() == MAX_SCREENS {
                        break;
                    }

                    let replicas = self.sandbox(&instance, SCREEN_PORT)?;
                    if replicas.waits || !replicas.backends.is_empty() {
                        let shown = Shown {
                            instance: instance.id,
                            replicas,
                        };
                        sandboxes.insert(instance.spec.name, shown);
                    }
                }
                Ok(Destination::Screens { sandboxes })
            }
        }
    }

    // One sandbox, which a request waits for while it starts or sleeps.
    fn sandbox(&self, instance: &Instance, port: NonZeroU16) -> Result<Replicas> {
        let backends = if instance.serves_traffic() {
            vec![endpoint(instance)]
        } else {
            Vec::new()
        };
        let starts = instance.desired == DesiredState::Running && !instance.observed.stopped();
        // A replica wakes by its workload.
        let wakes = self
            .replica_workload(instance.id)?
            .map_or(Wakes::Instance(instance.id), |workload| {
                Wakes::Workload(workload.id)
            });
        Ok(Replicas {
            port,
            backends,
            canary: None,
            waits: instance.sleep.is_some() || starts,
            wakes,
        })
    }

    // The ready replicas of a service, and the part of them that an update
    // tries.
    fn replicas(&self, workload: &Workload, port: NonZeroU16) -> Result<Replicas> {
        let admission = self.admission(workload)?;
        let split = workload
            .update_status
            .as_ref()
            .and_then(UpdateStatus::split);
        let mut backends = Vec::new();
        let mut tried: Vec<InstanceId> = Vec::new();
        for replica in &workload.replicas {
            let State::Bound { instance } = replica.state else {
                continue;
            };
            let instance = self.find_instance(instance)?;
            if !instance.serves_traffic() {
                continue;
            }

            if split.is_some_and(|split| split.revision == replica.revision) {
                tried.push(instance.id);
            }

            backends.push(endpoint(&instance));
        }

        backends.sort_unstable();
        Ok(Replicas {
            port,
            backends,
            canary: split.map(|split| Canary {
                percent: split.percent,
                backends: tried.into_iter().collect(),
            }),
            waits: (admission.hold || workload.desired_replicas > 0) && !admission.full,
            wakes: Wakes::Workload(workload.id),
        })
    }
}

#[cfg(test)]
mod tests;
