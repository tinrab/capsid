use capsid_core::testing;

use super::*;
use crate::testing::valid_name;

#[test]
fn test_paths_decode_unreserved_characters_and_refuse_ambiguous_forms() {
    for (path, normalized) in [
        ("/", "/"),
        ("/v1/orders", "/v1/orders"),
        ("/v1/", "/v1/"),
        ("/v1/%7Euser", "/v1/~user"),
        ("/v1/%41%62c", "/v1/Abc"),
        ("/v1/a%20b", "/v1/a%20b"),
        ("/v1/a%3fb", "/v1/a%3Fb"),
        ("/v1/.well-known", "/v1/.well-known"),
    ] {
        assert_eq!(
            normalize_path(path).ok().as_deref(),
            Some(normalized),
            "{path}"
        );
    }

    for path in [
        "",
        "v1",
        "/v1//x",
        "//admin",
        "/v1/./admin",
        "/v1/../admin",
        "/v1/%2e%2e/admin",
        "/v1/%2E/admin",
        "/v1/.%2e/admin",
        "/v1/%2fadmin",
        "/v1/%2Fadmin",
        "/v1/%5cadmin",
        "/v1\\admin",
        "/v1/%00",
        "/v1/%",
        "/v1/%4",
        "/v1/%zz",
        "/v1/\u{e9}",
        "/v1/a b",
        "/v1/\t",
        // Consul's CVE-2024-10005 bypassed path rules with these.
        "/v1/%2e%2e%2fadmin",
        "/v1/..%2fadmin",
        "/admin/..",
    ] {
        assert!(normalize_path(path).is_err(), "{path}");
    }
}

fn rule(path: &str) -> testing::Result<HttpRule> {
    Ok(HttpRule {
        service: "api:8080".parse()?,
        path: path.into(),
        methods: Vec::new(),
        callers: Vec::new(),
        headers: BTreeMap::new(),
        upgrade: false,
    })
}

fn admits(rule: &HttpRule, method: &str, path: &str, caller: &Identity) -> bool {
    let headers = |name: &str| (name == "x-tenant").then_some("blue");
    rule.admits(
        &HttpRequest {
            method,
            path,
            header: &headers,
            upgrade: false,
        },
        caller,
    )
}

#[test]
fn test_rules_match_paths_methods_callers_and_headers() -> testing::Result {
    let web = Identity {
        instance: "web-0".parse()?,
        workload: Some(valid_name("web")),
    };
    let job = Identity {
        instance: "job".parse()?,
        workload: None,
    };
    let prefix = HttpRule {
        methods: vec!["GET".into()],
        ..rule("/v1/*")?
    };
    prefix.validate()?;
    assert!(admits(&prefix, "GET", "/v1/orders", &web));
    assert!(admits(&prefix, "GET", "/v1/", &web));
    assert!(admits(&prefix, "GET", "/v1", &web));
    assert!(!admits(&prefix, "GET", "/v10", &web));
    assert!(!admits(&prefix, "POST", "/v1/orders", &web));
    assert!(!admits(&prefix, "GET", "/admin", &web));

    let exact = rule("/health")?;
    assert!(admits(&exact, "DELETE", "/health", &job));
    assert!(!admits(&exact, "GET", "/health/x", &job));

    let narrowed = HttpRule {
        callers: vec!["workload/web".parse()?],
        headers: [("x-tenant".to_owned(), "*".to_owned())].into(),
        ..rule("/*")?
    };
    narrowed.validate()?;
    assert!(admits(&narrowed, "GET", "/anything", &web));
    assert!(!admits(&narrowed, "GET", "/anything", &job));
    let exact_header = HttpRule {
        headers: [("x-tenant".to_owned(), "red".to_owned())].into(),
        ..rule("/*")?
    };
    assert!(!admits(&exact_header, "GET", "/anything", &web));
    assert_eq!(web.to_string(), "workload/web");
    assert_eq!(job.to_string(), "instance/job");
    Ok(())
}

#[test]
fn test_rules_validate_paths_methods_and_headers_and_parse_the_flag() -> testing::Result {
    for path in ["v1", "/v1//x", "/v1/../x", "/v1/*/x", "/v1*"] {
        assert!(rule(path)?.validate().is_err(), "{path}");
    }

    assert!(
        HttpRule {
            methods: vec!["get".into()],
            ..rule("/")?
        }
        .validate()
        .is_err()
    );
    assert!(
        HttpRule {
            methods: vec!["CONNECT".into()],
            ..rule("/")?
        }
        .validate()
        .is_err()
    );
    assert!(
        HttpRule {
            headers: [(CALLER_HEADER.to_owned(), "*".to_owned())].into(),
            ..rule("/")?
        }
        .validate()
        .is_err()
    );

    let parsed = HttpRule::parse_flag("api:8080 GET,POST /v1/orders/*")?;
    assert_eq!(parsed.methods, ["GET", "POST"]);
    assert_eq!(parsed.path, "/v1/orders/*");
    assert_eq!(HttpRule::parse_flag("api:8080 /")?.methods.len(), 0);
    let narrowed = HttpRule::parse_flag("api:8080 /admin/* instance/ops,workload/web")?;
    assert_eq!(narrowed.methods, [] as [String; 0]);
    assert_eq!(narrowed.callers.len(), 2);
    assert!(HttpRule::parse_flag("api:8080").is_err());
    assert!(HttpRule::parse_flag("api:8080 GET POST /").is_err());
    Ok(())
}
