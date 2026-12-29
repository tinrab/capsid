use std::{collections::BTreeMap, fs, path::Path};

use axum::http::Method;
use capsid_core::testing::Result;

use crate::{access::Rule, server};

const PAGE: &str = "../../www/docs/content/docs/reference/http-api.mdx";

const SCHEMA: &str = "../../sdk/typescript/sdk/schema/api.json";

// A route in a table of the page.
struct Row {
    line: usize,

    route: String,

    types: Vec<String>,

    action: String,
}

#[test]
fn test_the_page_of_the_http_api_has_every_route() -> Result {
    let mounted = mounted()?;
    let schema: serde_json::Value = serde_json::from_str(&read(SCHEMA)?)?;
    let mut problems = Vec::new();
    let mut listed = BTreeMap::new();
    for row in read(PAGE)?.lines().enumerate().filter_map(row) {
        let Row {
            line,
            route,
            types,
            action,
        } = row;
        match mounted.get(&route) {
            None => problems.push(format!("{line}: `{route}` is no route")),
            Some(needed) if *needed != action => {
                problems.push(format!("{line}: `{route}` needs {needed}, not {action}"));
            }
            Some(_) => {}
        }
        for name in types {
            if schema["$defs"].get(&name).is_none() {
                problems.push(format!("{line}: the schema has no `{name}`"));
            }
        }
        if let Some(before) = listed.insert(route.clone(), line) {
            problems.push(format!("{line}: `{route}` is also on line {before}"));
        }
    }
    problems.extend(
        mounted
            .iter()
            .filter(|(route, _)| !listed.contains_key(*route))
            .map(|(route, action)| format!("`{route}`, which needs {action}, is missing")),
    );
    assert!(
        problems.is_empty(),
        "www/docs/content/docs/reference/http-api.mdx differs from the routes:\n{}",
        problems.join("\n")
    );
    Ok(())
}

fn read(path: &str) -> Result<String> {
    Ok(fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join(path),
    )?)
}

// Every route as the page writes it, with what the page says it needs.
fn mounted() -> Result<BTreeMap<String, String>> {
    let routes = server::routes();
    let mut mounted = BTreeMap::new();
    for (pattern, handler) in &routes.handlers {
        for name in methods(handler) {
            let method = match name {
                "ANY" => Method::GET,
                name => name.parse()?,
            };
            let rule = routes
                .rules
                .rule(&method, pattern)
                .ok_or("a route has no rule")?;
            let needed = match rule {
                Rule::Open => "open".to_owned(),
                Rule::Internal => "socket".to_owned(),
                Rule::Authenticated => "bearer".to_owned(),
                Rule::Act(check) => format!("`{}`", check.action),
            };
            mounted.insert(format!("{name} {}", shown(pattern)), needed);
        }
    }
    Ok(mounted)
}

// The methods that axum lists in the `Allow` header of a handler, such as
// `allow_header: Bytes(b"GET,HEAD,POST")`, which `any` leaves out.
fn methods(handler: &str) -> Vec<&str> {
    let allowed = handler
        .split_once("allow_header: Bytes(b\"")
        .and_then(|(_, rest)| rest.split_once('"'))
        .map(|(allowed, _)| allowed);
    match allowed {
        Some(allowed) => allowed.split(',').filter(|name| *name != "HEAD").collect(),
        None => vec!["ANY"],
    }
}

// The pattern with its parameters in capitals.
fn shown(pattern: &str) -> String {
    pattern
        .split('/')
        .map(|part| {
            match part
                .strip_prefix('{')
                .and_then(|part| part.strip_suffix('}'))
            {
                Some(name) => name.trim_start_matches('*').to_uppercase(),
                None => part.to_owned(),
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn row((index, line): (usize, &str)) -> Option<Row> {
    let cells: Vec<&str> = line.split('|').map(str::trim).collect();
    let [_, route, input, returns, action, _, _] = cells.as_slice() else {
        return None;
    };
    let route = route.strip_prefix('`')?.strip_suffix('`')?;
    let types = [input, returns]
        .into_iter()
        .flat_map(|cell| cell.split('`').skip(1).step_by(2))
        .filter(|code| {
            code.starts_with(|first: char| first.is_ascii_uppercase()) && !code.contains("::")
        })
        .map(str::to_owned)
        .collect();
    route.contains(" /").then(|| Row {
        line: index + 1,
        route: route.to_owned(),
        types,
        action: (*action).to_owned(),
    })
}
