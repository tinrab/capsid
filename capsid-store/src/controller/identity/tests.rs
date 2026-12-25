use capsid_core::{
    testing::Result,
    units::{MINUTE_MS, SECOND_MS},
};
use capsid_host::secret::Keyring;
use capsid_identity::workload::{Expected, verify_token};
use capsid_model::{RequestId, workload::WORKLOAD_ENVIRONMENT};

use super::*;
use crate::testing::{self, new_instance, spec};

const NOW: UnixMillis = UnixMillis::from_secs(1_700_000_000);

fn fixture() -> Result<(ControllerStore, SealingKey, Instance)> {
    let mut store = testing::store()?;
    let root = testing::keyring(&mut store)?.root()?;
    let mut spec = spec("api-1");
    // What an instance says in its environment names nothing.
    spec.environment
        .insert(WORKLOAD_ENVIRONMENT.to_owned(), "admin".to_owned());
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance;
    Ok((store, root, instance))
}

fn token(
    store: &ControllerStore,
    root: &SealingKey,
    instance: &Instance,
    at: UnixMillis,
) -> Result<Token> {
    let request = TokenRequest {
        audience: "sts.example".to_owned(),
        lifetime_ms: None,
    };
    Ok(store.issue_identity_token(root, instance, &request, at)?)
}

fn verify(store: &ControllerStore, token: &Token, at: UnixMillis) -> Result<Claims> {
    let settings = store.inspect_identity()?.settings;
    let issuer = settings.token_issuer();
    let expected = Expected {
        issuer: Some(&issuer),
        audience: Some("sts.example"),
    };
    Ok(verify_token(
        &token.token,
        &store.identity_jwks()?,
        &expected,
        at,
    )?)
}

// The JWS header, which names the signing key.
fn header(token: &Token) -> &str {
    token.token.split('.').next().unwrap_or_default()
}

fn states(store: &ControllerStore, kind: KeyKind) -> Result<Vec<KeyState>> {
    Ok(store
        .inspect_identity()?
        .keys
        .into_iter()
        .filter(|key| key.kind == kind)
        .map(|key| key.state)
        .collect())
}

#[test]
fn test_a_token_names_the_attempt_and_verifies() -> Result {
    let (mut store, root, instance) = fixture()?;
    store.maintain_identity(&root, NOW)?;
    let issued = token(&store, &root, &instance, NOW)?;
    let claims = verify(&store, &issued, NOW)?;
    let settings = store.inspect_identity()?.settings;
    assert_eq!(settings.trust_domain, store.authority_epoch().to_string());
    assert_eq!(claims.iss, format!("spiffe://{}", settings.trust_domain));
    assert_eq!(
        claims.sub,
        format!(
            "spiffe://{}/project/{}/instance/api-1",
            settings.trust_domain, claims.capsid.project_path
        )
    );
    assert_eq!(claims.capsid.instance, instance.id);
    assert_eq!(claims.capsid.attempt, instance.attempt);
    assert_eq!(claims.capsid.instance_name, "api-1");
    assert_eq!(
        claims.exp - claims.iat,
        settings.default_lifetime_ms / SECOND_MS
    );
    assert_eq!(issued.expires_at, UnixMillis::from_secs(claims.exp));

    let too_long = TokenRequest {
        audience: "sts.example".to_owned(),
        lifetime_ms: Some(settings.max_lifetime_ms + 1),
    };
    assert!(
        store
            .issue_identity_token(&root, &instance, &too_long, NOW)
            .is_err()
    );
    let after = NOW.after(settings.default_lifetime_ms + 2 * MINUTE_MS);
    assert!(verify(&store, &issued, after).is_err());
    Ok(())
}

#[test]
fn test_rotation_publishes_before_signing_and_keeps_old_tokens_verifiable() -> Result {
    let (mut store, root, instance) = fixture()?;
    store.maintain_identity(&root, NOW)?;
    let old = token(&store, &root, &instance, NOW)?;
    store.rotate_identity(&root, &RotateRequest::default(), NOW)?;
    assert_eq!(
        states(&store, KeyKind::Token)?,
        [KeyState::Active, KeyState::Next]
    );
    assert_eq!(store.identity_jwks()?.keys.len(), 2);
    assert!(
        store
            .rotate_identity(&root, &RotateRequest::default(), NOW)
            .is_err()
    );
    let again = token(&store, &root, &instance, NOW)?;
    assert_eq!(header(&again), header(&old));

    let activated = NOW + PUBLISH_DELAY;
    assert!(!store.maintain_identity(&root, activated - Duration::from_secs(1))?);
    assert!(store.maintain_identity(&root, activated)?);
    assert_eq!(
        states(&store, KeyKind::Token)?,
        [KeyState::Retired, KeyState::Active]
    );
    let new = token(&store, &root, &instance, activated)?;
    assert_ne!(header(&new), header(&old));
    verify(&store, &new, activated)?;
    verify(&store, &old, NOW + Duration::from_secs(60))?;

    let dropped = activated + PASS_TTL + RETIRED_MARGIN;
    assert!(store.maintain_identity(&root, dropped)?);
    assert_eq!(states(&store, KeyKind::Token)?, [KeyState::Active]);
    assert_eq!(store.identity_jwks()?.keys.len(), 1);
    Ok(())
}

#[test]
fn test_identity_keys_open_only_under_their_root_key() -> Result {
    let (mut store, root, instance) = fixture()?;
    store.maintain_identity(&root, NOW)?;
    let other = Keyring::unsealed(SealingKey::random()?).root()?;
    assert!(token(&store, &other, &instance, NOW).is_err());
    Ok(())
}
