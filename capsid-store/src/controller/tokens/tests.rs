use capsid_core::testing::Result;
use capsid_model::access::Principal;

use super::*;
use crate::{scope::Scope, testing};

fn token(project: Option<ProjectId>, name: &str, expires_at: u64) -> Token {
    Token {
        id: TokenId::new(),
        name: testing::valid_name(name),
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
    let project = testing::project(&mut store, "team")?;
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
