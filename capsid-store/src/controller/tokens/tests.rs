use capsid_core::{Category, testing::Result};
use capsid_model::{access::Principal, project::CreateRequest};

use super::*;
use crate::{scope::Scope, testing};

fn team(store: &mut ControllerStore) -> Result<ProjectId> {
    let request = CreateRequest {
        request_id: RequestId::new(),
        path: "team".into(),
        kind: None,
        profile: None,
        labels: Default::default(),
    };
    Ok(store.create_project(&request, UnixMillis::from_ms(0))?.id)
}

fn token(project: Option<ProjectId>, name: &str, expires_at: u64) -> Token {
    Token {
        id: TokenId::new(),
        name: name.into(),
        project,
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
    store.create_token(RequestId::new(), &issued, "aa", None)?;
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
    assert!(
        store
            .find_token("ci", Scope::Project(ProjectId::new()))
            .is_err()
    );
    store.revoke_token("ci", Scope::Project(project), now)?;
    assert_eq!(store.authenticate_token(issued.id, "aa", now)?, None);
    Ok(())
}

#[test]
fn test_a_replayed_token_request_never_returns_a_second_secret() -> Result {
    let mut store = testing::store()?;
    let request = RequestId::new();
    store.create_token(request, &token(None, "admin", 1000), "aa", None)?;
    assert!(matches!(
        store.create_token(request, &token(None, "admin", 1000), "bb", None),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(store.list_tokens(Scope::All)?.len(), 1);
    Ok(())
}
