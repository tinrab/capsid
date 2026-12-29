use capsid_core::testing::Result;
use capsid_model::{
    RequestId, Valid,
    ca::{AuthoritySpec, Kind},
};

use super::*;
use crate::testing;

const NOW: UnixMillis = UnixMillis::from_ms(1_800_000_000_000);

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
    let found = store.get_ssh_authority(&first, NOW)?;
    assert_eq!(
        found.map(|authority| (authority.id, authority.project)),
        Some((ops.id, project))
    );
    assert!(store.get_ssh_authority("ssh-ed25519 AAAA", NOW)?.is_none());

    let rotated = store.rotate_ca(&keyring, "ops", RequestId::new(), NOW)?;
    assert_ne!(rotated.root()?.certificate, first);
    assert!(store.get_ssh_authority(&first, NOW)?.is_some());
    let later = NOW.after(rotated.max_lifetime_ms);
    assert!(store.get_ssh_authority(&first, later)?.is_none());
    assert!(
        store
            .get_ssh_authority(&rotated.root()?.certificate, later)?
            .is_some()
    );
    Ok(())
}
