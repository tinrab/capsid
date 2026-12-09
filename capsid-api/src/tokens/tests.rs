use capsid_core::testing::Result;
use capsid_error::Error;
use capsid_model::{
    ProjectId, RequestId, TokenId,
    access::{
        Action, Bearer, CLUSTER_ADMIN, MEMBER, Object, ObjectKind, Principal, Relationship,
        Subject, Token, Verb,
    },
    project::CreateRequest,
    time::UnixMillis,
};
use capsid_store::{ControllerStore, Scope};

use super::{authenticate, creates, secret_digest};
use crate::{
    access::{Check, Param},
    testing,
};

const NOW: UnixMillis = UnixMillis::from_ms(1_000);

fn project(store: &mut ControllerStore, name: &str) -> Result<ProjectId> {
    let request = CreateRequest {
        request_id: RequestId::new(),
        path: name.into(),
        kind: None,
        profile: None,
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

#[test]
fn test_the_socket_owner_is_root_in_the_default_project_unless_it_selects_another() -> Result {
    let mut store = capsid_store::testing::store()?;
    let team = project(&mut store, "team-a")?;
    let root = authenticate(&mut store, None, None, NOW)?;
    assert_eq!(root, testing::root());
    assert_eq!(root.acting(), Some(ProjectId::DEFAULT));
    assert_eq!(
        authenticate(&mut store, None, Some("team-a"), NOW)?.acting(),
        Some(team)
    );
    assert_eq!(
        authenticate(&mut store, None, Some("*"), NOW)?.acting(),
        None
    );
    assert!(authenticate(&mut store, None, Some("missing"), NOW).is_err());
    Ok(())
}

#[test]
fn test_a_token_selects_only_projects_it_holds_a_role_in() -> Result {
    let mut store = capsid_store::testing::store()?;
    let team = project(&mut store, "team-a")?;
    project(&mut store, "team-b")?;
    let bearer = issue(&mut store, Some(team), MEMBER, 5_000)?;
    let caller = authenticate(&mut store, Some(&bearer), None, NOW)?;
    assert_eq!(caller.acting(), Some(team));
    let write = Action::new(ObjectKind::Instance, Verb::Write);
    assert!(caller.holds_here(&store, write, NOW)?);
    let grant = Action::new(ObjectKind::Access, Verb::Write);
    assert!(!caller.holds_here(&store, grant, NOW)?);
    assert_eq!(
        authenticate(&mut store, Some(&bearer), Some("team-a"), NOW)?.acting(),
        Some(team)
    );
    // A project beside the token's own does not exist for it.
    assert!(authenticate(&mut store, Some(&bearer), Some("team-b"), NOW).is_err());
    // Every project, for a token of one project, is that project's subtree.
    assert_eq!(
        authenticate(&mut store, Some(&bearer), Some("*"), NOW)?.scope,
        Scope::Subtree(team)
    );
    Ok(())
}

#[test]
fn test_wrong_expired_and_revoked_tokens_are_refused_alike() -> Result {
    let mut store = capsid_store::testing::store()?;
    let bearer = issue(&mut store, None, CLUSTER_ADMIN, 5_000)?;
    let cluster = authenticate(&mut store, Some(&bearer), Some("*"), NOW)?;
    assert_eq!(cluster.acting(), None);
    let wrong = Bearer {
        secret: "other".into(),
        ..bearer.clone()
    };
    let unknown = Bearer {
        id: TokenId::new(),
        ..bearer.clone()
    };
    let mut refusals = vec![
        authenticate(&mut store, Some(&wrong), None, NOW),
        authenticate(&mut store, Some(&unknown), None, NOW),
        authenticate(&mut store, Some(&bearer), None, UnixMillis::from_ms(5_000)),
    ];
    store.revoke_token(bearer.id, Scope::All, NOW)?;
    refusals.push(authenticate(&mut store, Some(&bearer), None, NOW));
    // Each failure is the same 401, whatever the reason.
    for refusal in refusals {
        let Err(error) = refusal else {
            return Err("a bad token was accepted".into());
        };
        assert_eq!(error.category(), capsid_core::Category::Unauthenticated);
        assert_eq!(error.to_string(), Error::unauthenticated().to_string());
    }
    Ok(())
}

#[test]
fn test_a_write_to_a_name_the_project_lacks_is_checked_as_a_create() -> Result {
    let mut store = capsid_store::testing::store()?;
    let team = project(&mut store, "team-a")?;
    store.set_scope(Scope::Project(team));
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

#[test]
fn test_a_token_names_projects_from_its_own_and_selects_its_subtree() -> Result {
    let mut store = capsid_store::testing::store()?;
    project(&mut store, "x")?;
    let acme = project(&mut store, "x/acme")?;
    let shop = project(&mut store, "x/acme/shop")?;
    project(&mut store, "y")?;
    let bearer = issue(&mut store, Some(acme), MEMBER, 5_000)?;
    let caller = authenticate(&mut store, Some(&bearer), Some("acme/shop"), NOW)?;
    assert_eq!(caller.acting(), Some(shop));
    assert_eq!(caller.home, Some(acme));
    assert_eq!(
        caller.project.as_ref().map(|project| project.path.as_str()),
        Some("acme/shop")
    );
    let all = authenticate(&mut store, Some(&bearer), Some("*"), NOW)?;
    assert_eq!(all.scope, Scope::Subtree(acme));
    assert!(authenticate(&mut store, Some(&bearer), Some("x"), NOW).is_err());
    assert!(authenticate(&mut store, Some(&bearer), Some("y"), NOW).is_err());
    Ok(())
}
