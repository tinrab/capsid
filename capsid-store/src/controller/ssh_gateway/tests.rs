use capsid_core::{testing::Result, units::HOUR_MS};
use capsid_model::{
    OidcId, SessionId, Valid,
    ca::{AuthoritySpec, Kind},
};

use super::*;
use crate::testing;

const NOW: UnixMillis = UnixMillis::from_ms(1_800_000_000_000);

#[test]
fn test_the_host_key_is_made_once_and_opens_with_the_keyring() -> Result {
    let (mut store, keyring, _) = testing::keyed_project()?;
    assert!(store.ssh_host_key(&keyring)?.is_none());
    let root = keyring.root()?;
    assert!(store.ensure_ssh_gateway_keys(&root)?);
    assert!(!store.ensure_ssh_gateway_keys(&root)?);
    let Some(host) = store.ssh_host_key(&keyring)? else {
        unreachable!("the host key was made");
    };
    assert!(host.public_key.starts_with("ssh-ed25519 "));
    assert_eq!(store.ssh_host_public_key()?, Some(host.public_key));
    ssh::seed(host.key.expose())?;
    Ok(())
}

#[test]
fn test_an_ssh_authority_is_found_by_a_trusted_root_key() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    let spec = |name: &str, kind| -> Result<Valid<AuthoritySpec>> {
        Ok(Valid::create(AuthoritySpec {
            name: name.parse()?,
            kind,
            domains: vec!["internal.acme.example".to_owned()],
            principals: match kind {
                Kind::Ssh => vec!["alice".to_owned()],
                Kind::Tls => Vec::new(),
            },
            default_lifetime_ms: None,
            max_lifetime_ms: None,
        })?)
    };
    store.create_ca(&keyring, spec("internal", Kind::Tls)?, NOW)?;
    let ops = store.create_ca(&keyring, spec("ops", Kind::Ssh)?, NOW)?;
    let first = ops.root()?.certificate.clone();
    let found = store.find_ssh_authority(&first, NOW)?;
    assert_eq!(
        found.map(|authority| (authority.id, authority.project)),
        Some((ops.id, project))
    );
    assert!(store.find_ssh_authority("ssh-ed25519 AAAA", NOW)?.is_none());

    let rotated = store.rotate_ca(&keyring, "ops", NOW)?;
    assert_ne!(rotated.root()?.certificate, first);
    assert!(store.find_ssh_authority(&first, NOW)?.is_some());
    let later = NOW.after(rotated.max_lifetime_ms);
    assert!(store.find_ssh_authority(&first, later)?.is_none());
    assert!(
        store
            .find_ssh_authority(&rotated.root()?.certificate, later)?
            .is_some()
    );
    Ok(())
}

#[test]
fn test_a_session_certificate_names_the_session_and_ends_with_it() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    store.ensure_ssh_gateway_keys(&keyring.root()?)?;
    let Some(authority) = store.sign_in_ssh_public_key()? else {
        unreachable!("the sign-in authority was made");
    };
    assert_ne!(Some(&authority), store.ssh_host_public_key()?.as_ref());
    assert!(store.is_sign_in_ssh_key(&authority)?);
    let host = store.ssh_host_public_key()?.unwrap_or_default();
    assert!(!store.is_sign_in_ssh_key(&host)?);

    let session = Session {
        id: SessionId::new(),
        provider: OidcId::new(),
        provider_name: "corp".to_owned(),
        project: Some(project),
        person: "alice@acme.example".to_owned(),
        groups: Vec::new(),
        created_at: NOW,
        expires_at: NOW.after(HOUR_MS),
        revoked_at: None,
        peer: None,
    };
    let user = ssh::generate_root("alice@laptop")?;
    let signed =
        store.sign_session_ssh_certificate(&keyring, &session, user.public_key.trim(), NOW)?;
    assert!(
        signed
            .certificate
            .starts_with("ssh-ed25519-cert-v01@openssh.com ")
    );
    assert!(
        signed
            .certificate
            .trim_end()
            .ends_with(&session.id.to_string())
    );
    assert_eq!(signed.expires_at_ms, session.expires_at.as_ms());
    Ok(())
}
