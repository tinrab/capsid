use capsid_core::testing::Result;
use serde_json::json;

use super::*;

fn policy(value: serde_json::Value) -> Result<Policy> {
    let policy: Policy = serde_json::from_value(value)?;
    policy.validate()?;
    Ok(policy)
}

fn at(host: &str, port: u16) -> Result<Destination> {
    Ok(Destination {
        host: host.parse()?,
        port: port.try_into()?,
    })
}

#[test]
fn test_a_policy_reaches_only_the_hosts_and_ports_it_names() -> Result {
    let policy = policy(json!({
        "reach": ["example.com", "*.example.org:22"],
        "secrets": [{"secret": "key", "host": "api.example.com"}],
    }))?;
    for (host, port, route) in [
        ("example.com", 443, Some(Route::Through(None))),
        ("example.com", 80, None),
        ("sub.example.com", 443, None),
        ("a.example.org", 22, Some(Route::Through(None))),
        ("example.org", 22, None),
        ("badexample.org", 22, None),
        (
            "api.example.com",
            443,
            Some(Route::WithSecret(vec![&policy.secrets[0]])),
        ),
        ("api.example.com", 80, None),
    ] {
        assert_eq!(policy.route(&at(host, port)?), route, "{host}:{port}");
    }
    Ok(())
}

#[test]
fn test_the_most_specific_rule_for_each_header_gives_the_secret() -> Result {
    let policy = policy(json!({"reach": [], "secrets": [
        {"secret": "all", "host": "api.example.com", "methods": ["GET"]},
        {"secret": "repo", "host": "api.example.com", "paths": ["/repos/a/*"]},
        {"secret": "app", "host": "api.example.com", "form": "x-app-key", "methods": ["GET"]},
    ]}))?;
    let api = at("api.example.com", 443)?;
    for (method, path, secrets) in [
        ("GET", "/user", &["all", "app"][..]),
        ("GET", "/repos/a/issues", &["repo", "app"]),
        ("POST", "/repos/a/issues", &["repo"]),
        ("POST", "/repos/a/../b/issues", &[]),
    ] {
        let rules = policy.rules_for(&api, Request { method, path });
        let names: Vec<_> = rules.iter().map(|rule| rule.secret.as_str()).collect();
        assert_eq!(names, secrets, "{method} {path}");
    }
    Ok(())
}

fn through_proxy(login: serde_json::Value) -> Result<Policy> {
    policy(json!({"reach": "any", "via": {
        "proxy": {"host": "proxy.example.net", "port": 8080},
        "login": login,
    }}))
}

#[test]
fn test_a_child_gets_no_more_than_its_parent() -> Result {
    let hosts = policy(json!({"reach": ["example.com", "*.example.org"]}))?;
    let with_secret = policy(json!({"reach": "public", "secrets": [
        {"secret": "key", "host": "api.example.com", "paths": ["/v1/*"]},
    ]}))?;
    let limited = policy(json!({"reach": "any", "limits": {"requests": 5}}))?;
    let (public, closed) = (Policy::public(), Policy::closed());
    for (parent, child, covered) in [
        (&hosts, policy(json!({"reach": ["a.example.org"]}))?, true),
        (&hosts, policy(json!({"reach": ["example.com:80"]}))?, false),
        (&hosts, policy(json!({"reach": "any"}))?, false),
        (&public, hosts.clone(), true),
        (&public, with_secret.clone(), false),
        (&public, through_proxy(json!(null))?, true),
        (
            &public,
            through_proxy(json!({"username": "ana", "secret": "password"}))?,
            false,
        ),
        (&with_secret, with_secret.clone(), true),
        (&with_secret, public.clone(), true),
        (
            &with_secret,
            policy(
                json!({"reach": [], "secrets": [{"secret": "key", "host": "api.example.com"}]}),
            )?,
            false,
        ),
        (&limited, hosts.clone(), false),
        (
            &limited,
            policy(json!({"reach": ["example.com"], "limits": {"requests": 5}}))?,
            true,
        ),
        (&closed, hosts.clone(), false),
        (&closed, closed.clone(), true),
    ] {
        assert_eq!(parent.covers(&child), covered, "{parent:?} {child:?}");
    }
    Ok(())
}
