use std::{fs, path::Path};

use axum::http::Method;
use capsid_core::testing::Result;
use capsid_model::{
    access::{Action, ObjectKind, Verb},
    api::route,
};

use super::{Check, Param, Rule, rule};

fn act(kind: ObjectKind, verb: Verb, object: Option<Param>) -> Option<Rule> {
    Some(Rule::Act(Check {
        action: Action::new(kind, verb),
        cluster: false,
        object,
    }))
}

fn on_cluster(kind: ObjectKind, verb: Verb) -> Option<Rule> {
    Some(Rule::Act(Check {
        action: Action::new(kind, verb),
        cluster: true,
        object: None,
    }))
}

#[test]
fn test_routes_need_the_action_their_method_implies() {
    let instance = Some(Param::Record(ObjectKind::Instance));
    assert_eq!(
        rule(&Method::GET, route::INSTANCE),
        act(ObjectKind::Instance, Verb::Read, instance)
    );
    assert_eq!(
        rule(&Method::POST, route::INSTANCES),
        act(ObjectKind::Instance, Verb::Write, None)
    );
    assert_eq!(
        rule(&Method::GET, route::PROJECTS),
        Some(Rule::Authenticated)
    );
    // A project is written from its parent, which the handler checks.
    assert_eq!(
        rule(&Method::POST, route::PROJECTS),
        Some(Rule::Authenticated)
    );
    assert_eq!(
        rule(&Method::GET, route::CLUSTER_NODES),
        on_cluster(ObjectKind::Cluster, Verb::Read)
    );
    assert_eq!(
        rule(&Method::POST, route::CLAIM_RELEASE),
        act(ObjectKind::Pool, Verb::Write, Some(Param::Claim))
    );
    assert_eq!(rule(&Method::POST, route::GUEST), Some(Rule::Internal));
    assert_eq!(rule(&Method::GET, route::HEALTH), Some(Rule::Open));
    assert_eq!(rule(&Method::GET, route::IDENTITY_JWKS), Some(Rule::Open));
    assert_eq!(
        rule(&Method::GET, route::IDENTITY_DISCOVERY),
        Some(Rule::Open)
    );
    assert_eq!(
        rule(&Method::POST, route::IDENTITY_ROTATE),
        on_cluster(ObjectKind::Cluster, Verb::Write)
    );
    assert_eq!(rule(&Method::GET, "/v1/unlisted"), None);
}

#[test]
fn test_application_output_and_guest_streams_need_their_own_verbs() {
    let instance = Some(Param::Record(ObjectKind::Instance));
    for pattern in [
        route::INSTANCE_LOGS,
        route::INSTANCE_RESULT,
        route::INSTANCE_EXEC_STATUS,
        route::INSTANCE_EXEC_SESSIONS,
    ] {
        assert_eq!(
            rule(&Method::GET, pattern),
            act(ObjectKind::Instance, Verb::Output, instance)
        );
    }
    for pattern in [route::INSTANCE_TCP, route::INSTANCE_EXEC_SESSION_ATTACH] {
        assert_eq!(
            rule(&Method::GET, pattern),
            act(ObjectKind::Instance, Verb::Exec, instance)
        );
    }
    assert_eq!(
        rule(&Method::GET, route::LEDGER_ENTRIES),
        act(
            ObjectKind::Ledger,
            Verb::Read,
            Some(Param::Record(ObjectKind::Ledger))
        )
    );
    // A workload's declared actions, and their output, need `act` on the
    // workload rather than exec on its instances.
    let workload = Some(Param::Record(ObjectKind::Workload));
    for (method, pattern) in [
        (Method::POST, route::WORKLOAD_ACTION),
        (Method::GET, route::WORKLOAD_ACTION_STATUS),
    ] {
        assert_eq!(
            rule(&method, pattern),
            act(ObjectKind::Workload, Verb::Act, workload)
        );
    }
}

// Every pattern an API module mounts must have an access rule; a mounted route
// without one is refused even to root. The mounts are read from the sources,
// since axum cannot list a router's routes.
#[test]
fn test_every_mounted_route_has_an_access_rule() -> Result {
    let table = include_str!("../../../capsid-model/src/api/route.rs");
    let mut sources = Vec::new();
    let mut directories = vec![Path::new(env!("CARGO_MANIFEST_DIR")).join("src")];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory)? {
            let path = entry?.path();
            if path.is_dir() {
                directories.push(path);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                sources.push(fs::read_to_string(path)?);
            }
        }
    }

    let mut checked = 0;
    for source in &sources {
        for mount in source.split(".route(").skip(1) {
            let Some(name) = mount.trim_start().strip_prefix("route::") else {
                continue;
            };
            let name: String = name
                .chars()
                .take_while(|character| character.is_ascii_uppercase() || *character == '_')
                .collect();
            let pattern =
                pattern(table, &name).ok_or(format!("route::{name} is not in the table"))?;
            for method in [Method::GET, Method::POST, Method::DELETE] {
                assert!(
                    rule(&method, pattern).is_some(),
                    "{method} {pattern} has no access rule"
                );
            }
            checked += 1;
        }
    }
    assert!(checked > 50, "only {checked} mounts found");
    Ok(())
}

// The line that declares `name`, either `pub const NAME: &str = "..."` or a
// `NAME, builder = "..." (...)` entry, holds its pattern between quotes.
fn pattern<'a>(table: &'a str, name: &str) -> Option<&'a str> {
    table.lines().find_map(|line| {
        let line = line.trim();
        let declared = line
            .strip_prefix("pub const ")
            .and_then(|rest| rest.strip_prefix(name))
            .is_some_and(|rest| rest.starts_with(':'))
            || line
                .strip_prefix(name)
                .is_some_and(|rest| rest.starts_with(','));
        declared.then(|| line.split('"').nth(1)).flatten()
    })
}
