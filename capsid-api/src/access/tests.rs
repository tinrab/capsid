use std::{fs, path::Path};

use axum::http::Method;
use capsid_model::{access::Permission, api::route};

use super::required;

type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

#[test]
fn test_routes_need_the_permission_their_method_implies() -> Result {
    let read = Some(Permission::Read);
    assert_eq!(required(&Method::GET, route::INSTANCE)?, read);
    assert_eq!(
        required(&Method::POST, route::INSTANCES)?,
        Some(Permission::Write)
    );
    assert_eq!(required(&Method::GET, route::PROJECTS)?, read);
    assert_eq!(
        required(&Method::POST, route::PROJECTS)?,
        Some(Permission::ClusterAdmin)
    );
    assert_eq!(
        required(&Method::GET, route::CLUSTER_NODES)?,
        Some(Permission::ClusterAdmin)
    );
    assert_eq!(
        required(&Method::POST, route::GUEST)?,
        Some(Permission::Internal)
    );
    assert_eq!(required(&Method::GET, route::HEALTH)?, None);
    assert!(required(&Method::GET, "/v1/unlisted").is_err());
    Ok(())
}

#[test]
fn test_application_output_needs_a_member() -> Result {
    for pattern in [
        route::INSTANCE_LOGS,
        route::INSTANCE_RESULT,
        route::INSTANCE_EXEC_STATUS,
        route::INSTANCE_EXEC_SESSIONS,
    ] {
        assert_eq!(required(&Method::GET, pattern)?, Some(Permission::Output));
    }
    assert_eq!(
        required(&Method::GET, route::LEDGER_ENTRIES)?,
        Some(Permission::Read)
    );
    Ok(())
}

#[test]
fn test_streams_into_a_guest_need_write_on_an_upgraded_get() -> Result {
    for pattern in [route::INSTANCE_TCP, route::INSTANCE_EXEC_SESSION_ATTACH] {
        assert_eq!(required(&Method::GET, pattern)?, Some(Permission::Write));
    }
    Ok(())
}

// Every pattern an API module mounts must have an access rule; a mounted route
// without one is refused even to root. The mounts are read from the sources,
// since axum cannot list a router's routes.
#[test]
fn test_every_mounted_route_has_an_access_rule() -> Result {
    let table = include_str!("../../../capsid-model/src/api/route.rs");
    let mut sources = Vec::new();
    let mut directories = vec![Path::new(env!("CARGO_MANIFEST_DIR")).join("src/api")];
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
                    required(&method, pattern).is_ok(),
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
