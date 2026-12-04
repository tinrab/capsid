use capsid_model::{
    ProjectId, RequestId,
    access::{Bearer, Grant, Permission, Principal, Role, Token, TokenId},
    project::{CreateRequest, Quota},
    time::UnixMillis,
};
use capsid_store::ControllerStore;

use super::{Caller, authenticate, secret_digest};
use capsid_error::Error;

type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

const NOW: UnixMillis = UnixMillis::from_ms(1_000);

fn project(store: &mut ControllerStore, name: &str) -> Result<ProjectId> {
    let request = CreateRequest {
        request_id: RequestId::new(),
        name: name.into(),
        quota: Quota::default(),
        policy: None,
    };
    Ok(store.create_project(&request, NOW)?.id)
}

fn issue(store: &mut ControllerStore, grant: Grant, expires_at: u64) -> Result<Bearer> {
    let bearer = Bearer {
        id: TokenId::new(),
        secret: "s3cret".into(),
    };
    let token = Token {
        id: bearer.id,
        name: "ci".into(),
        grant,
        project_name: None,
        created_at: UnixMillis::from_ms(0),
        expires_at: UnixMillis::from_ms(expires_at),
        created_by: Principal::Root,
        revoked_at: None,
    };
    store.create_token(RequestId::new(), &token, &secret_digest(&bearer.secret))?;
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
fn test_a_project_token_is_held_to_its_project_and_role() -> Result {
    let mut store = capsid_store::testing::store()?;
    let team = project(&mut store, "team-a")?;
    project(&mut store, "team-b")?;
    let bearer = issue(
        &mut store,
        Grant::Project {
            project: team,
            role: Role::Member,
        },
        5_000,
    )?;
    let caller = authenticate(&store, Some(&bearer), None, NOW)?;
    assert_eq!(caller.scope(), Some(team));
    assert!(caller.allows(Permission::Write));
    assert!(!caller.allows(Permission::ProjectAdmin));
    assert!(!caller.allows(Permission::Internal));
    assert!(caller.require(Permission::ClusterAdmin).is_err());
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
    let bearer = issue(&mut store, Grant::Cluster, 5_000)?;
    let cluster = authenticate(&store, Some(&bearer), Some("*"), NOW)?;
    assert_eq!(cluster.scope(), None);
    assert!(cluster.allows(Permission::ClusterAdmin));
    assert!(!cluster.allows(Permission::Internal));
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
    store.revoke_token(&bearer.id.to_string(), None, NOW)?;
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
