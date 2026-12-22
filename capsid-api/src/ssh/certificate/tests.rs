use std::time::Duration;

use capsid_core::{testing::Result, units::HOUR_MS};
use capsid_identity::ssh::{self, CertificateSpec};
use capsid_model::{ca::CertificateKind, time::UnixMillis};

use super::*;

const NOW: UnixMillis = UnixMillis::from_ms(1_800_000_000_000);

struct Signed {
    authority: String,

    certificate: Certificate,
}

fn signed(kind: CertificateKind, principals: &[&str]) -> Result<Signed> {
    let authority = ssh::generate_root("capsid-ca-ops")?;
    let user = ssh::generate_root("alice@laptop")?;
    let principals: Vec<String> = principals.iter().map(|name| (*name).to_owned()).collect();
    let line = ssh::sign(
        &authority.key,
        &CertificateSpec {
            kind,
            public_key: &user.public_key,
            key_id: "ops:alice",
            principals: &principals,
            ttl: Duration::from_hours(1),
            now: NOW,
        },
    )?
    .line;
    Ok(Signed {
        authority: authority.public_key,
        certificate: Certificate::from_openssh(line.trim())?,
    })
}

fn key_fields(line: &str) -> Vec<&str> {
    line.split_whitespace().take(2).collect()
}

#[test]
fn test_a_user_certificate_presents_its_signer_and_principals() -> Result {
    let signed = signed(CertificateKind::User, &["alice", "bob"])?;
    let presented = check(&signed.certificate, NOW.as_secs())?;
    assert_eq!(presented.principals, ["alice", "bob"]);
    assert_eq!(
        key_fields(&presented.signing_key),
        key_fields(&signed.authority)
    );
    Ok(())
}

#[test]
fn test_host_expired_and_principal_free_certificates_are_refused() -> Result {
    let refused = |certificate: &Certificate, at: UnixMillis| {
        check(certificate, at.as_secs())
            .map_err(|error| error.category())
            .err()
    };
    let host = signed(CertificateKind::Host, &["db.internal.acme.example"])?;
    assert_eq!(
        refused(&host.certificate, NOW),
        Some(capsid_core::Category::Unauthenticated)
    );
    let user = signed(CertificateKind::User, &["alice"])?;
    assert_eq!(
        refused(&user.certificate, NOW.after(2 * HOUR_MS)),
        Some(capsid_core::Category::Unauthenticated)
    );
    let nobody = signed(CertificateKind::User, &[])?;
    assert_eq!(
        refused(&nobody.certificate, NOW),
        Some(capsid_core::Category::Unauthenticated)
    );
    Ok(())
}
