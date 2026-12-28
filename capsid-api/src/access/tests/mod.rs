mod page;

use std::sync::LazyLock;

use axum::http::Method;
use capsid_model::{
    access::{Action, ObjectKind, Verb},
    api::route,
};

use super::{Check, Param, Rule, Rules};
use crate::server;

static RULES: LazyLock<Rules> = LazyLock::new(|| server::routes().into_parts().1);

fn rule(method: &Method, pattern: &str) -> Option<Rule> {
    RULES.rule(method, pattern)
}

fn act(kind: ObjectKind, verb: Verb, object: Option<Param>) -> Rule {
    Rule::Act(Check {
        action: Action::new(kind, verb),
        cluster: false,
        leader: false,
        object,
    })
}

fn on_cluster(kind: ObjectKind, verb: Verb) -> Rule {
    Rule::Act(Check {
        action: Action::new(kind, verb),
        cluster: true,
        leader: false,
        object: None,
    })
}

#[test]
fn test_routes_need_the_action_their_method_implies() {
    let instance = Some(Param::Record(ObjectKind::Instance));
    assert_eq!(
        rule(&Method::GET, route::INSTANCE),
        Some(act(ObjectKind::Instance, Verb::Read, instance))
    );
    assert_eq!(
        rule(&Method::POST, route::INSTANCES),
        Some(act(ObjectKind::Instance, Verb::Write, None))
    );
    // Reading what a sandbox wrote doesn't let anyone run something in it.
    for (method, pattern, verb) in [
        (Method::GET, route::INSTANCE_LOGS, Verb::Output),
        (Method::GET, route::INSTANCE_EXEC_STATUS, Verb::Output),
        (Method::POST, route::INSTANCE_EXEC, Verb::Exec),
        (Method::POST, route::INSTANCE_EXEC_SESSIONS, Verb::Exec),
        (Method::GET, route::INSTANCE_EXEC_SESSION_ATTACH, Verb::Exec),
    ] {
        assert_eq!(
            rule(&method, pattern),
            Some(act(ObjectKind::Instance, verb, instance)),
            "{method} {pattern}"
        );
    }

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
        Some(on_cluster(ObjectKind::Cluster, Verb::Read))
    );
    assert_eq!(
        rule(&Method::POST, route::CLAIM_RELEASE),
        Some(act(ObjectKind::Pool, Verb::Act, Some(Param::Claim)))
    );
    for pattern in [
        route::FUNCTION_CALLS,
        route::FUNCTION_ANSWERS,
        route::FUNCTION_STREAM,
        route::FUNCTION_PARTS,
        route::FUNCTION_RESULT,
        route::FUNCTION_CANCEL,
        route::FUNCTION_MESSAGES,
    ] {
        assert_eq!(
            rule(&Method::POST, pattern),
            Some(act(ObjectKind::Function, Verb::Act, Some(Param::Callable)))
        );
    }
    assert_eq!(
        rule(&Method::POST, route::CLUSTER_RECOVER),
        Some(Rule::Internal)
    );
    assert_eq!(rule(&Method::GET, route::HEALTH), Some(Rule::Open));
    assert_eq!(rule(&Method::GET, route::IDENTITY_JWKS), Some(Rule::Open));
    assert_eq!(
        rule(&Method::GET, route::IDENTITY_DISCOVERY),
        Some(Rule::Open)
    );
    assert_eq!(
        rule(&Method::POST, route::IDENTITY_ROTATE),
        Some(on_cluster(ObjectKind::Cluster, Verb::Write))
    );
    assert_eq!(rule(&Method::GET, "/v1/unlisted"), None);
}
