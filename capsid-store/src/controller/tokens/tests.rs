use capsid_model::{
    access::{Principal, Role},
    project::CreateRequest,
};

use super::*;
use crate::testing::{self, Result};

fn team(store: &mut ControllerStore) -> Result<ProjectId> {
    let request = CreateRequest {
        request_id: RequestId::new(),
        name: "team".into(),
        quota: Default::default(),
        policy: None,
    };
    Ok(store.create_project(&request, UnixMillis::from_ms(0))?.id)
}

fn token(project: Option<ProjectId>, name: &str, expires_at: u64) -> Token {
    Token {
        id: TokenId::new(),
        name: name.into(),
        grant: project.map_or(Grant::Cluster, |project| Grant::Project {
            project,
            role: Role::Member,
        }),
        project_name: None,
        created_at: UnixMillis::from_ms(0),
        expires_at: UnixMillis::from_ms(expires_at),
        created_by: Principal::Root,
        revoked_at: None,
    }
}

#[test]
fn test_a_token_authenticates_only_with_its_digest_until_expiry_or_revocation() -> Result {
    let mut store = testing::store()?;
    let project = team(&mut store)?;
    let issued = token(Some(project), "ci", 1000);
    store.create_token(RequestId::new(), &issued, "aa")?;
    let now = UnixMillis::from_ms(10);
    assert_eq!(
        store.authenticate_token(issued.id, "aa", now)?,
        Some(issued.clone())
    );
    assert_eq!(store.authenticate_token(issued.id, "ab", now)?, None);
    assert_eq!(
        store.authenticate_token(issued.id, "aa", UnixMillis::from_ms(1000))?,
        None
    );
    assert!(store.find_token("ci", Some(ProjectId::new())).is_err());
    store.revoke_token("ci", Some(project), now)?;
    assert_eq!(store.authenticate_token(issued.id, "aa", now)?, None);
    Ok(())
}

#[test]
fn test_a_replayed_token_request_never_returns_a_second_secret() -> Result {
    let mut store = testing::store()?;
    let request = RequestId::new();
    store.create_token(request, &token(None, "admin", 1000), "aa")?;
    assert!(matches!(
        store.create_token(request, &token(None, "admin", 1000), "bb"),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(store.list_cluster_tokens()?.len(), 1);
    Ok(())
}
