use capsid_core::testing::Result;
use capsid_host::secret::Keyring;
use capsid_identity::workload::{Expected, verify_token};
use capsid_model::{RequestId, identity::MAX_LIFETIME_SECONDS, workload::WORKLOAD_ENVIRONMENT};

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
        lifetime_seconds: None,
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
fn test_maintenance_creates_each_key_once() -> Result {
    let (mut store, root, instance) = fixture()?;
    assert!(matches!(
        token(&store, &root, &instance, NOW),
        Err(error) if error.to_string().contains("not created yet")
    ));
    assert!(store.maintain_identity(&root, NOW)?);
    assert!(!store.maintain_identity(&root, NOW)?);
    assert_eq!(states(&store, KeyKind::Token)?, [KeyState::Active]);
    assert_eq!(states(&store, KeyKind::Certificate)?, [KeyState::Active]);
    assert_eq!(store.identity_jwks()?.keys.len(), 1);
    Ok(())
}

#[test]
fn test_a_token_names_the_attempt_and_verifies() -> Result {
    let (mut store, root, instance) = fixture()?;
    store.maintain_identity(&root, NOW)?;
    let issued = token(&store, &root, &instance, NOW)?;
    let claims = verify(&store, &issued, NOW)?;
    let settings = store.inspect_identity()?.settings;
    assert_eq!(
        settings.trust_domain,
        store.authority_epoch().uuid().to_string()
    );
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
        u64::from(settings.default_lifetime_seconds)
    );
    assert_eq!(issued.expires_at, UnixMillis::from_secs(claims.exp));

    let too_long = TokenRequest {
        audience: "sts.example".to_owned(),
        lifetime_seconds: Some(settings.max_lifetime_seconds + 1),
    };
    assert!(
        store
            .issue_identity_token(&root, &instance, &too_long, NOW)
            .is_err()
    );
    let after = NOW + Duration::from_secs(u64::from(settings.default_lifetime_seconds) + 120);
    assert!(verify(&store, &issued, after).is_err());
    Ok(())
}

#[test]
fn test_settings_change_the_issuer_and_trust_domain() -> Result {
    let (mut store, root, instance) = fixture()?;
    store.maintain_identity(&root, NOW)?;
    assert!(store.identity_discovery().is_err());
    for invalid in [
        "http://issuer.example",
        "https://issuer.example/",
        "https://",
    ] {
        let update = SettingsUpdate {
            issuer: Some(invalid.to_owned()),
            ..SettingsUpdate::default()
        };
        assert!(store.put_identity_settings(&update).is_err(), "{invalid}");
    }

    store.put_identity_settings(&SettingsUpdate {
        issuer: Some("https://issuer.example".to_owned()),
        trust_domain: Some("prod.example".to_owned()),
        default_lifetime_seconds: Some(60),
        ..SettingsUpdate::default()
    })?;
    let discovery = store.identity_discovery()?;
    assert_eq!(
        discovery.jwks_uri,
        "https://issuer.example/.well-known/jwks.json"
    );
    let claims = verify(&store, &token(&store, &root, &instance, NOW)?, NOW)?;
    assert_eq!(claims.iss, "https://issuer.example");
    assert!(claims.sub.starts_with("spiffe://prod.example/project/"));
    assert_eq!(claims.exp - claims.iat, 60);

    let longer_default = SettingsUpdate {
        default_lifetime_seconds: Some(MAX_LIFETIME_SECONDS + 1),
        ..SettingsUpdate::default()
    };
    assert!(store.put_identity_settings(&longer_default).is_err());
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
fn test_rotating_now_signs_with_the_new_key_at_once() -> Result {
    let (mut store, root, instance) = fixture()?;
    store.maintain_identity(&root, NOW)?;
    let old = token(&store, &root, &instance, NOW)?;
    let request = RotateRequest {
        kind: Some(KeyKind::Token),
        now: true,
    };
    store.rotate_identity(&root, &request, NOW)?;
    assert_eq!(
        states(&store, KeyKind::Token)?,
        [KeyState::Retired, KeyState::Active]
    );
    assert_eq!(states(&store, KeyKind::Certificate)?, [KeyState::Active]);
    let new = token(&store, &root, &instance, NOW)?;
    assert_ne!(header(&new), header(&old));
    verify(&store, &old, NOW)?;
    Ok(())
}

#[test]
fn test_an_old_key_rotates_on_its_own() -> Result {
    let (mut store, root, _) = fixture()?;
    store.maintain_identity(&root, NOW)?;
    store.maintain_identity(&root, NOW + ROTATION_INTERVAL)?;
    assert_eq!(
        states(&store, KeyKind::Token)?,
        [KeyState::Active, KeyState::Next]
    );
    assert_eq!(
        states(&store, KeyKind::Certificate)?,
        [KeyState::Active, KeyState::Next]
    );
    Ok(())
}

#[test]
fn test_a_certificate_names_the_spiffe_id_with_every_published_authority() -> Result {
    let (mut store, root, instance) = fixture()?;
    store.maintain_identity(&root, NOW)?;
    let certificate = store.issue_identity_certificate(
        &root,
        &instance,
        &CertificateRequest {
            lifetime_seconds: Some(60),
        },
        NOW,
    )?;
    let settings = store.inspect_identity()?.settings;
    assert!(certificate.spiffe_id.ends_with("/instance/api-1"));
    assert!(
        certificate
            .spiffe_id
            .starts_with(&format!("spiffe://{}/", settings.trust_domain))
    );
    assert_eq!(certificate.expires_at, NOW.after(60_000));
    assert_eq!(certificate.bundle.matches("BEGIN CERTIFICATE").count(), 1);
    store.rotate_identity(
        &root,
        &RotateRequest {
            kind: Some(KeyKind::Certificate),
            now: false,
        },
        NOW,
    )?;
    let rotated =
        store.issue_identity_certificate(&root, &instance, &CertificateRequest::default(), NOW)?;
    assert_eq!(rotated.bundle.matches("BEGIN CERTIFICATE").count(), 2);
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
