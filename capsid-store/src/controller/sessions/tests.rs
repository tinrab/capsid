use std::slice;

use capsid_core::testing::Result;

use super::*;
use crate::{
    testing,
    testing::oidc::{provider, session},
};

const NOW: UnixMillis = UnixMillis::from_ms(1_800_000_000_000);

#[test]
fn test_sessions_authenticate_by_digest_until_revoked_or_expired() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    let okta = provider(Some(project))?;
    store.create_oidc(&keyring, &okta, None)?;
    let opened = session(okta.id, project, NOW);
    assert_eq!(store.open_session(&opened, "aaaa", None)?, []);
    assert_eq!(
        store.authenticate_session(opened.id, "aaaa", NOW)?,
        Some(opened.clone())
    );
    assert_eq!(store.authenticate_session(opened.id, "bbbb", NOW)?, None);
    assert_eq!(
        store.authenticate_session(opened.id, "aaaa", opened.expires_at)?,
        None
    );
    assert_eq!(store.list_sessions()?, slice::from_ref(&opened));
    let revoked = store.revoke_session(opened.id, NOW)?;
    assert_eq!(revoked.revoked_at, Some(NOW));
    assert_eq!(store.authenticate_session(opened.id, "aaaa", NOW)?, None);
    assert_eq!(store.live_session(opened.id, NOW)?, None);
    Ok(())
}
