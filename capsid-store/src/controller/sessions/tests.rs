use std::slice;

use capsid_core::{testing::Result, units::SECOND_MS};
use capsid_model::{ProjectId, oidc::DEFAULT_SESSION_TTL_MS};

use super::*;
use crate::{controller::oidc::tests::provider, testing};

const NOW: UnixMillis = UnixMillis::from_ms(1_800_000_000_000);

fn session(provider: OidcId, project: ProjectId, at: UnixMillis) -> Session {
    Session {
        id: SessionId::new(),
        provider,
        provider_name: "okta".to_owned(),
        project: Some(project),
        person: "alice@acme.example".to_owned(),
        groups: Vec::new(),
        created_at: at,
        expires_at: at.after(DEFAULT_SESSION_TTL_MS),
        revoked_at: None,
        peer: None,
    }
}

#[test]
fn test_sessions_authenticate_by_digest_until_revoked_or_expired() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    let okta = provider(Some(project))?;
    store.create_oidc(&keyring, &okta, None)?;
    let opened = session(okta.id, project, NOW);
    assert_eq!(store.open_session(&opened, "aaaa")?, []);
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

#[test]
fn test_a_sign_in_past_the_limit_revokes_the_oldest_and_prunes_expired() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    let okta = provider(Some(project))?;
    store.create_oidc(&keyring, &okta, None)?;
    let expired = session(okta.id, project, UnixMillis::from_ms(1));
    store.open_session(&expired, "x")?;
    let mut opened = Vec::new();
    for second in 0..MAX_SESSIONS_PER_PERSON {
        let at = NOW.after(u64::try_from(second)? * SECOND_MS);
        let session = session(okta.id, project, at);
        assert_eq!(store.open_session(&session, "x")?, []);
        opened.push(session);
    }
    assert!(store.find_session(expired.id).is_err());

    let last = session(okta.id, project, NOW.after(60 * SECOND_MS));
    let revoked = store.open_session(&last, "x")?;
    assert_eq!(
        revoked.iter().map(|session| session.id).collect::<Vec<_>>(),
        [opened[0].id]
    );
    assert_eq!(
        store
            .person_sessions(okta.id, "alice@acme.example")?
            .iter()
            .filter(|session| session.usable(NOW.after(60 * SECOND_MS)))
            .count(),
        MAX_SESSIONS_PER_PERSON
    );
    Ok(())
}
