use capsid_error::Error;
use capsid_model::{
    ProjectId, RequestId, TokenId,
    access::{
        Action, Bearer, CLUSTER_ADMIN, MEMBER, Object, ObjectKind, Principal, Relationship,
        Subject, Token, Verb,
    },
    project::{CreateRequest, Quota},
    time::UnixMillis,
};
use capsid_store::ControllerStore;

use super::{Caller, authenticate, creates, secret_digest};
use crate::{
    access::{Check, Param},
    testing::Result,
};

const NOW: UnixMillis = UnixMillis::from_ms(1_000);

fn project(store: &mut ControllerStore, name: &str) -> Result<ProjectId> {
    let request = CreateRequest {
        request_id: RequestId::new(),
        name: name.into(),
        quota: Quota::default(),
        policy: None,
        labels: Default::default(),
    };
    Ok(store.create_project(&request, NOW)?.id)
}

// A token holding `role` on `project`, or on the cluster without one.
fn issue(
    store: &mut ControllerStore,
    project: Option<ProjectId>,
    role: &str,
    expires_at: u64,
) -> Result<Bearer> {
    let bearer = Bearer {
        id: TokenId::new(),
        secret: "s3cret".into(),
    };
    let token = Token {
        id: bearer.id,
        name: "ci".into(),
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
        role: role.into(),
        subject: Subject::Token { id: bearer.id },
        subject_name: None,
        created_at: UnixMillis::from_ms(0),
        created_by: Principal::Root,
        expires_at: None,
    };
    store.create_token(
        RequestId::new(),
        &token,
        &secret_digest(&bearer.secret),
        Some(&relationship),
    )?;
    Ok(bearer)
}

fn denied(result: capsid_error::Result<Caller>) -> bool {
    matches!(result, Err(error) if error.category() == capsid_model::Category::PermissionDenied)
}

#[test]
fn test_the_socket_owner_is_root_in_the_default_project_unless_it_selects_another() -> Result {
    let mut store = capsid_store::testing::store()?;
    let team = project(&mut store, "team-a")?;
    let root = authenticate(&store, None, None, NOW)?;
    assert_eq!(root, Caller::root());
    assert_eq!(root.scope(), Some(ProjectId::DEFAULT));
    assert_eq!(
        authenticate(&store, None, Some("team-a"), NOW)?.scope(),
        Some(team)
    );
    assert_eq!(authenticate(&store, None, Some("*"), NOW)?.scope(), None);
    assert!(authenticate(&store, None, Some("missing"), NOW).is_err());
    Ok(())
}

#[test]
fn test_a_token_selects_only_projects_it_holds_a_role_in() -> Result {
    let mut store = capsid_store::testing::store()?;
    let team = project(&mut store, "team-a")?;
    project(&mut store, "team-b")?;
    let bearer = issue(&mut store, Some(team), MEMBER, 5_000)?;
    let caller = authenticate(&store, Some(&bearer), None, NOW)?;
    assert_eq!(caller.scope(), Some(team));
    let write = Action::new(ObjectKind::Instance, Verb::Write);
    assert!(caller.holds_here(&store, write, NOW)?);
    let grant = Action::new(ObjectKind::Access, Verb::Write);
    assert!(!caller.holds_here(&store, grant, NOW)?);
    assert_eq!(
        authenticate(&store, Some(&bearer), Some("team-a"), NOW)?.scope(),
        Some(team)
    );
    assert!(denied(authenticate(
        &store,
        Some(&bearer),
        Some("team-b"),
        NOW
    )));
    assert!(denied(authenticate(&store, Some(&bearer), Some("*"), NOW)));
    Ok(())
}

#[test]
fn test_wrong_expired_and_revoked_tokens_are_refused_alike() -> Result {
    let mut store = capsid_store::testing::store()?;
    let bearer = issue(&mut store, None, CLUSTER_ADMIN, 5_000)?;
    let cluster = authenticate(&store, Some(&bearer), Some("*"), NOW)?;
    assert_eq!(cluster.scope(), None);
    let wrong = Bearer {
        secret: "other".into(),
        ..bearer.clone()
    };
    let unknown = Bearer {
        id: TokenId::new(),
        ..bearer.clone()
    };
    let mut refusals = vec![
        authenticate(&store, Some(&wrong), None, NOW),
        authenticate(&store, Some(&unknown), None, NOW),
        authenticate(&store, Some(&bearer), None, UnixMillis::from_ms(5_000)),
    ];
    store.revoke_token(bearer.id, None, NOW)?;
    refusals.push(authenticate(&store, Some(&bearer), None, NOW));
    // Each failure is the same 401, whatever the reason.
    for refusal in refusals {
        let Err(error) = refusal else {
            return Err("a bad token was accepted".into());
        };
        assert_eq!(error.category(), capsid_model::Category::Unauthenticated);
        assert_eq!(error.to_string(), Error::unauthenticated().to_string());
    }
    Ok(())
}

#[test]
fn test_a_write_to_a_name_the_project_lacks_is_checked_as_a_create() -> Result {
    let mut store = capsid_store::testing::store()?;
    let team = project(&mut store, "team-a")?;
    store.set_scope(Some(team));
    let check = |verb| Check {
        action: Action::new(ObjectKind::Secret, verb),
        cluster: false,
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
