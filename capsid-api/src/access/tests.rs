use std::{collections::BTreeSet, sync::LazyLock};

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
fn test_only_the_leader_serves_the_image_catalog() {
    let leader = |method: &Method, pattern| matches!(rule(method, pattern), Some(Rule::Act(check)) if check.leader);
    for (method, pattern) in [
        (Method::POST, route::IMAGE_PULLS),
        (Method::GET, route::IMAGE_PULL),
        (Method::POST, route::IMAGE_IMPORTS),
        (Method::GET, route::IMAGE_CATALOG),
        (Method::PUT, route::ARTIFACT),
        (Method::POST, route::PREPARED_IMAGE),
        (Method::POST, route::CACHE_PRUNES),
        (Method::POST, route::INSTANCE_COMMIT),
    ] {
        assert!(leader(&method, pattern), "{method} {pattern}");
    }

    assert!(!leader(&Method::GET, route::INSTANCE));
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
            Some(act(ObjectKind::Instance, Verb::Output, instance))
        );
    }
    for pattern in [route::INSTANCE_TCP, route::INSTANCE_EXEC_SESSION_ATTACH] {
        assert_eq!(
            rule(&Method::GET, pattern),
            Some(act(ObjectKind::Instance, Verb::Exec, instance))
        );
    }
    assert_eq!(
        rule(&Method::GET, route::LEDGER_ENTRIES),
        Some(act(
            ObjectKind::Ledger,
            Verb::Read,
            Some(Param::Record(ObjectKind::Ledger))
        ))
    );
    let ledger = Some(Param::Record(ObjectKind::Ledger));
    for (method, pattern, verb) in [
        (Method::GET, route::LEDGER_TAIL, Verb::Read),
        (Method::GET, route::LEDGER_SNAPSHOT, Verb::Read),
        (Method::POST, route::LEDGER_ENTRIES, Verb::Write),
        (Method::POST, route::LEDGER_CLAIM, Verb::Write),
        (Method::POST, route::LEDGER_RELEASE, Verb::Write),
        (Method::POST, route::LEDGER_TRIM, Verb::Write),
        (Method::PUT, route::LEDGER_SNAPSHOT, Verb::Write),
    ] {
        assert_eq!(
            rule(&method, pattern),
            Some(act(ObjectKind::Ledger, verb, ledger)),
            "{method} {pattern}"
        );
    }
    // A workload's declared actions, and their output, need `act` on the
    // workload rather than exec on its instances.
    let workload = Some(Param::Record(ObjectKind::Workload));
    for (method, pattern) in [
        (Method::POST, route::WORKLOAD_ACTION),
        (Method::GET, route::WORKLOAD_ACTION_STATUS),
    ] {
        assert_eq!(
            rule(&method, pattern),
            Some(act(ObjectKind::Workload, Verb::Act, workload))
        );
    }
}

// The route table and the mounted routes are the same list, so a client
// never builds a path the daemon does not serve.
#[test]
fn test_every_route_in_the_table_is_mounted() {
    let mounted: BTreeSet<_> = RULES.patterns().collect();
    let table: BTreeSet<_> = route::ALL.iter().copied().collect();
    assert_eq!(mounted, table);
}
