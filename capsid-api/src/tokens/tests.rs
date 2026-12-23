use capsid_core::{Category, testing::Result};
use capsid_error::Error;
use capsid_model::{
    CallId, Instance, Name, ProjectId, RequestId, ScriptId, TokenId, Valid,
    access::{
        Action, Bearer, CALLER, CLUSTER_ADMIN, MEMBER, OPERATOR, Object, ObjectKind, Principal,
        Relationship, Subject, Token, Verb,
    },
    function, ledger,
    script::{Module, ModuleKind, Spec},
    testing::valid_name,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_store::{
    ChildDefinition, ControllerStore, Parent, Scope,
    testing::{children, project, sleepers, spec, store},
};
use serde_json::json;

use super::{
    Caller, authenticate, authenticate_script, authenticate_workload, creates, require_call,
    secret_digest,
};
use crate::{
    access::{Check, Param},
    testing,
};

const NOW: UnixMillis = UnixMillis::from_ms(1_000);

// A sandbox that may start children, with the ledger its spec binds.
fn parent(store: &mut ControllerStore) -> Result<Instance> {
    store.create_ledger(
        RequestId::new(),
        Valid::create(ledger::Spec {
            name: "results".parse()?,
            max_mib: None,
            spread: None,
            keep_snapshots: None,
        })?,
        NOW,
    )?;
    Ok(children::parent(store, Some(children::budget()))?)
}

// A token holding `role` on `project`, or on the cluster without one.
fn issue(
    store: &mut ControllerStore,
    project: Option<ProjectId>,
    role: &str,
    expires_at: u64,
) -> Result<Bearer> {
    let id = TokenId::new();
    let bearer = Bearer::Token {
        id,
        secret: "s3cret".into(),
    };
    let token = Token {
        id,
        name: valid_name("ci"),
        project,
        project_name: None,
        created_at: UnixMillis::from_ms(0),
        expires_at: UnixMillis::from_ms(expires_at),
        created_by: Principal::Root,
        revoked_at: None,
    };
    let relationship = Relationship {
        object: project.map_or_else(Object::cluster, Object::project),
        project,
        object_name: None,
        role: valid_name(role),
        subject: Subject::Token { id },
        subject_name: None,
        created_at: UnixMillis::from_ms(0),
        created_by: Principal::Root,
        expires_at: None,
    };
    store.create_token(
        RequestId::new(),
        &token,
        &secret_digest(bearer.secret()),
        Some(&relationship),
    )?;
    Ok(bearer)
}

#[test]
fn test_the_socket_owner_is_root_in_the_default_project_unless_it_selects_another() -> Result {
    let mut store = store()?;
    let team = project(&mut store, "team-a")?;
    let root = authenticate(&mut store, None, None, None, NOW)?;
    assert_eq!(root, testing::root());
    assert_eq!(root.acting(), Some(ProjectId::DEFAULT));
    assert_eq!(
        authenticate(&mut store, None, Some("team-a"), None, NOW)?.acting(),
        Some(team)
    );
    assert_eq!(
        authenticate(&mut store, None, Some("*"), None, NOW)?.acting(),
        None
    );
    assert!(authenticate(&mut store, None, Some("missing"), None, NOW).is_err());
    Ok(())
}

#[test]
fn test_a_token_selects_only_projects_it_holds_a_role_in() -> Result {
    let mut store = store()?;
    let team = project(&mut store, "team-a")?;
    project(&mut store, "team-b")?;
    let bearer = issue(&mut store, Some(team), MEMBER, 5_000)?;
    let caller = authenticate(&mut store, Some(&bearer), None, None, NOW)?;
    assert_eq!(caller.acting(), Some(team));
    let write = Action::new(ObjectKind::Instance, Verb::Write);
    assert!(caller.holds_here(&store, write, NOW)?);
    let grant = Action::new(ObjectKind::Access, Verb::Write);
    assert!(!caller.holds_here(&store, grant, NOW)?);
    assert_eq!(
        authenticate(&mut store, Some(&bearer), Some("team-a"), None, NOW)?.acting(),
        Some(team)
    );
    // A project beside the token's own does not exist for it.
    assert!(authenticate(&mut store, Some(&bearer), Some("team-b"), None, NOW).is_err());
    // Every project, for a token of one project, is that project's subtree.
    assert_eq!(
        authenticate(&mut store, Some(&bearer), Some("*"), None, NOW)?.scope,
        Scope::Subtree(team)
    );
    Ok(())
}

// A call of `square` that `caller` sends from the project it acts in.
fn send_call(store: &mut ControllerStore, caller: &Caller) -> Result<String> {
    let id = CallId::new();
    store.set_scope(caller.scope);
    store.set_actor(Some(caller.principal.clone()));
    store.submit_calls(
        "square",
        &function::SubmitRequest {
            calls: vec![function::NewCall {
                id,
                input: function::Stored {
                    format: function::Format::Json,
                    content: function::Content::Inline(b"{}".to_vec()),
                },
                parameters: Default::default(),
                stream: false,
            }],
            keep_ms: None,
            batch: false,
        },
        NOW,
    )?;
    Ok(id.to_string())
}

#[test]
fn test_a_caller_reaches_only_the_calls_it_sent() -> Result {
    let mut store = store()?;
    let provider = project(&mut store, "provider")?;
    let customer = project(&mut store, "provider/customer")?;
    store.set_scope(Scope::Project(provider));
    store.deploy_function(
        &Valid::create(function::DeployRequest {
            spec: serde_json::from_value(json!({
                "name": "square", "image": "python", "shared": true,
                "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32}
            }))?,
            lease_ms: None,
        })?,
        ContentDigest::of(b"manifest"),
        spec("square"),
        NOW,
    )?;
    let read = Action::new(ObjectKind::Function, Verb::Read);
    // From the function's own project, and from one below that it shares the
    // function with.
    for project in [provider, customer] {
        let mut caller = |role| -> Result<Caller> {
            let bearer = issue(&mut store, Some(project), role, 5_000)?;
            Ok(authenticate(&mut store, Some(&bearer), None, None, NOW)?)
        };
        let (sender, other, member) = (caller(CALLER)?, caller(CALLER)?, caller(MEMBER)?);
        let call = send_call(&mut store, &sender)?;
        require_call(&store, &sender, read, &call, NOW)?;
        require_call(&store, &member, read, &call, NOW)?;
        let refused = require_call(&store, &other, read, &call, NOW);
        assert_eq!(
            refused.err().map(|error| error.category()),
            Some(Category::PermissionDenied)
        );
    }
    Ok(())
}

#[test]
fn test_wrong_expired_and_revoked_tokens_are_refused_alike() -> Result {
    let mut store = store()?;
    let bearer = issue(&mut store, None, CLUSTER_ADMIN, 5_000)?;
    let cluster = authenticate(&mut store, Some(&bearer), Some("*"), None, NOW)?;
    assert_eq!(cluster.acting(), None);
    let Bearer::Token { id, .. } = bearer else {
        panic!("issued a session");
    };
    let wrong = Bearer::Token {
        id,
        secret: "other".into(),
    };
    let unknown = Bearer::Token {
        id: TokenId::new(),
        secret: bearer.secret().into(),
    };
    let mut refusals = vec![
        authenticate(&mut store, Some(&wrong), None, None, NOW),
        authenticate(&mut store, Some(&unknown), None, None, NOW),
        authenticate(
            &mut store,
            Some(&bearer),
            None,
            None,
            UnixMillis::from_ms(5_000),
        ),
    ];
    store.revoke_token(id, Scope::All, NOW)?;
    refusals.push(authenticate(&mut store, Some(&bearer), None, None, NOW));
    // Each failure is the same 401, whatever the reason.
    for refusal in refusals {
        let Err(error) = refusal else {
            return Err("a bad token was accepted".into());
        };
        assert_eq!(error.category(), Category::Unauthenticated);
        assert_eq!(error.to_string(), Error::invalid_token().to_string());
    }
    Ok(())
}

#[test]
fn test_a_write_to_a_name_the_project_lacks_is_checked_as_a_create() -> Result {
    let mut store = store()?;
    let team = project(&mut store, "team-a")?;
    store.set_scope(Scope::Project(team));
    let check = |verb| Check {
        action: Action::new(ObjectKind::Secret, verb),
        cluster: false,
        leader: false,
        object: Some(Param::Record(ObjectKind::Secret)),
    };
    let secret = Param::Record(ObjectKind::Secret);
    assert!(creates(&store, check(Verb::Write), secret, "registry"));
    assert!(!creates(&store, check(Verb::Read), secret, "registry"));
    assert!(!creates(
        &store,
        check(Verb::Write),
        Param::Claim,
        "registry"
    ));
    Ok(())
}

#[test]
fn test_a_token_names_projects_from_its_own_and_selects_its_subtree() -> Result {
    let mut store = store()?;
    project(&mut store, "x")?;
    let acme = project(&mut store, "x/acme")?;
    let shop = project(&mut store, "x/acme/shop")?;
    project(&mut store, "y")?;
    let bearer = issue(&mut store, Some(acme), MEMBER, 5_000)?;
    let caller = authenticate(&mut store, Some(&bearer), Some("acme/shop"), None, NOW)?;
    assert_eq!(caller.acting(), Some(shop));
    assert_eq!(caller.home, Some(acme));
    assert_eq!(
        caller.project.as_ref().map(|project| project.path.as_str()),
        Some("acme/shop")
    );
    let all = authenticate(&mut store, Some(&bearer), Some("*"), None, NOW)?;
    assert_eq!(all.scope, Scope::Subtree(acme));
    assert!(authenticate(&mut store, Some(&bearer), Some("x"), None, NOW).is_err());
    assert!(authenticate(&mut store, Some(&bearer), Some("y"), None, NOW).is_err());
    Ok(())
}

// A script deployed in `project`, as a script host would load it.
fn script(store: &mut ControllerStore, project: ProjectId, name: &str) -> Result<ScriptId> {
    let spec: Spec = serde_json::from_value(serde_json::json!({"name": name, "main": "index.js"}))?;
    let module = Module {
        name: "index.js".to_owned(),
        kind: ModuleKind::Esm,
        source: "export default { fetch() { return new Response('hi'); } }".to_owned(),
    };
    store.set_scope(Scope::Project(project));
    let version = store.deploy_script(RequestId::new(), Valid::create(spec)?, vec![module], NOW)?;
    Ok(version.script)
}

#[test]
fn test_a_script_acts_with_only_the_roles_granted_to_it_in_its_project_and_below() -> Result {
    let mut store = store()?;
    let platform = project(&mut store, "platform")?;
    let customer = project(&mut store, "platform/acme")?;
    project(&mut store, "other")?;
    let id = script(&mut store, platform, "backend")?;

    let caller = authenticate_script(&mut store, id, None, NOW)?;
    assert_eq!(caller.home, Some(platform));
    assert_eq!(caller.acting(), Some(platform));
    assert_eq!(caller.subject, Some(Subject::Script { id }));
    let write = Action::new(ObjectKind::Project, Verb::Write);
    assert!(!caller.holds_here(&store, write, NOW)?);
    assert!(authenticate_script(&mut store, id, Some("platform/acme"), NOW).is_err());

    let relationship = Relationship {
        object: Object::project(platform),
        project: Some(platform),
        object_name: None,
        role: Name::built_in(OPERATOR),
        subject: Subject::Script { id },
        subject_name: None,
        created_at: NOW,
        created_by: Principal::Root,
        expires_at: None,
    };
    store.set_scope(Scope::All);
    store.grant(RequestId::new(), &relationship)?;
    let caller = authenticate_script(&mut store, id, None, NOW)?;
    assert!(caller.holds_here(&store, write, NOW)?);
    let below = authenticate_script(&mut store, id, Some("platform/acme"), NOW)?;
    assert_eq!(below.acting(), Some(customer));
    assert!(authenticate_script(&mut store, id, Some("other"), NOW).is_err());

    store.set_scope(Scope::Project(platform));
    let (subject, name) = store.resolve_subject(&"script/backend".parse()?)?;
    assert_eq!(
        (subject, name.as_str()),
        (Subject::Script { id }, "backend")
    );
    store.remove_script("backend")?;
    assert!(store.resolve_subject(&"script/backend".parse()?).is_err());
    assert_eq!(
        store.list_relationships_of(&Subject::Script { id }, NOW)?,
        []
    );
    assert!(authenticate_script(&mut store, id, None, NOW).is_err());
    Ok(())
}

#[test]
fn test_a_sandbox_acts_with_its_workloads_roles_until_the_workload_goes() -> Result {
    let mut store = store()?;
    let spec = serde_json::from_value(serde_json::json!({
        "name": "operator", "kind": "service", "image": "hello", "egress": "none",
    }))?;
    let (workload, instance) = sleepers::service(&mut store, spec)?;
    let id = workload.id;
    let caller = authenticate_workload(&mut store, id, instance.id, None, NOW)?;
    assert_eq!(caller.subject, Some(Subject::Workload { id }));
    assert_eq!(
        caller.principal,
        Principal::Guest {
            instance: instance.id,
            workload: Some(id),
        }
    );
    let write = Action::new(ObjectKind::Project, Verb::Write);
    assert!(!caller.holds_here(&store, write, NOW)?);

    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    let (subject, _) = store.resolve_subject(&"workload/operator".parse()?)?;
    let relationship = Relationship {
        object: Object::project(ProjectId::DEFAULT),
        project: Some(ProjectId::DEFAULT),
        object_name: None,
        role: Name::built_in(OPERATOR),
        subject,
        subject_name: None,
        created_at: NOW,
        created_by: Principal::Root,
        expires_at: None,
    };
    store.set_scope(Scope::All);
    store.grant(RequestId::new(), &relationship)?;
    let caller = authenticate_workload(&mut store, id, instance.id, None, NOW)?;
    assert!(caller.holds_here(&store, write, NOW)?);

    // Another workload's sandbox can't act for this one.
    let parent = parent(&mut store)?;
    assert!(authenticate_workload(&mut store, id, parent.id, None, NOW).is_err());

    store.remove_workload(id, RequestId::new(), false, NOW)?;
    assert_eq!(
        store.list_relationships_of(&Subject::Workload { id }, NOW)?,
        []
    );
    assert!(authenticate_workload(&mut store, id, instance.id, None, NOW).is_err());
    Ok(())
}

#[test]
fn test_no_grant_reaches_a_sandbox_that_a_guest_started() -> Result {
    let mut store = store()?;
    let parent = parent(&mut store)?;
    let definition =
        ChildDefinition::create(Parent::Instance(&parent), children::child("worker")?)?;
    let child = store.spawn_child(Parent::Instance(&parent), RequestId::new(), definition, NOW)?;
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    let refused = store
        .resolve_subject(&format!("workload/{}", child.workload.id).parse()?)
        .err();
    assert!(refused.is_some_and(|error| error.to_string().contains("Capsid keeps")));
    Ok(())
}
