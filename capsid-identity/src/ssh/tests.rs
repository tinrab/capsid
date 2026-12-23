use aws_lc_rs::signature::{ED25519 as EDDSA, UnparsedPublicKey};
use capsid_core::{
    testing::Result,
    units::{HOUR_MS, MINUTE_MS},
};

use super::*;

const NOW: UnixMillis = UnixMillis::from_secs(1_800_000_000);

// Reads the SSH wire format back.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        if self.0.len() < count {
            return Err("the certificate ends early".into());
        }
        let (head, rest) = self.0.split_at(count);
        self.0 = rest;
        Ok(head)
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into()?))
    }

    fn string(&mut self) -> Result<&'a [u8]> {
        let length = usize::try_from(self.u32()?)?;
        self.take(length)
    }
}

fn user_key() -> Result<String> {
    Ok(generate_root("user@laptop")?.public_key)
}

fn blob(line: &str) -> Result<Vec<u8>> {
    let encoded = line.split_whitespace().nth(1).ok_or("no blob")?;
    Ok(STANDARD.decode(encoded)?)
}

#[test]
fn test_a_user_certificate_carries_the_key_principals_and_a_valid_signature() -> Result {
    let authority = generate_root("capsid-ca-ops")?;
    let user = user_key()?;
    let principals = vec!["alice".to_owned(), "deploy".to_owned()];
    let line = sign(
        &authority.key,
        &CertificateSpec {
            kind: CertificateKind::User,
            public_key: &user,
            key_id: "alice@ops",
            principals: &principals,
            ttl: Duration::from_hours(1),
            now: NOW,
        },
    )?
    .line;
    assert!(line.starts_with("ssh-ed25519-cert-v01@openssh.com "));
    let certificate = blob(&line)?;
    let mut reader = Reader(&certificate);
    assert_eq!(reader.string()?, b"ssh-ed25519-cert-v01@openssh.com");
    assert_eq!(reader.string()?.len(), NONCE_BYTES);
    let user_blob = blob(&user)?;
    assert_eq!(reader.string()?, &user_blob[4 + ED25519.len() + 4..]);
    reader.u64()?;
    assert_eq!(reader.u32()?, USER);
    assert_eq!(reader.string()?, b"alice@ops");
    let mut listed = Reader(reader.string()?);
    assert_eq!(listed.string()?, b"alice");
    assert_eq!(listed.string()?, b"deploy");
    assert_eq!(reader.u64()?, NOW.before(5 * MINUTE_MS).as_secs());
    assert_eq!(reader.u64()?, NOW.after(HOUR_MS).as_secs());
    assert_eq!(reader.string()?, b"");
    let mut extensions = Reader(reader.string()?);
    assert_eq!(extensions.string()?, b"permit-X11-forwarding");
    reader.string()?;
    let signer = reader.string()?;
    assert_eq!(signer, blob(&authority.public_key)?.as_slice());
    let signed = certificate.len() - reader.0.len();
    let mut signature = Reader(reader.string()?);
    assert_eq!(signature.string()?, ED25519.as_bytes());
    let signature = signature.string()?;
    assert_eq!(reader.0, b"");

    let mut key = Reader(signer);
    key.string()?;
    UnparsedPublicKey::new(&EDDSA, key.string()?)
        .verify(&certificate[..signed], signature)
        .map_err(|_| "the signature does not verify")?;
    Ok(())
}

#[test]
fn test_a_host_certificate_has_no_extensions() -> Result {
    let authority = generate_root("capsid-ca-hosts")?;
    let host = user_key()?;
    let names = vec!["db.internal.acme.example".to_owned()];
    let line = sign(
        &authority.key,
        &CertificateSpec {
            kind: CertificateKind::Host,
            public_key: &host,
            key_id: "db",
            principals: &names,
            ttl: Duration::from_hours(1),
            now: NOW,
        },
    )?
    .line;
    let certificate = blob(&line)?;
    let mut reader = Reader(&certificate);
    for _ in 0..3 {
        reader.string()?;
    }
    reader.u64()?;
    assert_eq!(reader.u32()?, HOST);
    reader.string()?;
    reader.string()?;
    reader.u64()?;
    reader.u64()?;
    reader.string()?;
    assert_eq!(reader.string()?, b"");
    Ok(())
}

#[test]
fn test_keys_of_unknown_types_mismatched_blobs_or_extra_fields_are_refused() -> Result {
    let authority = generate_root("capsid-ca-ops")?;
    let spec = |public_key| CertificateSpec {
        kind: CertificateKind::User,
        public_key,
        key_id: "x",
        principals: &[],
        ttl: Duration::from_hours(1),
        now: NOW,
    };
    let user = user_key()?;
    let renamed = user.replacen("ssh-ed25519", "ssh-rsa", 1);
    let mut extended = blob(&user)?;
    extended.extend_from_slice(&[0, 0, 0, 1, b'x']);
    let extended = format!("ssh-ed25519 {}", STANDARD.encode(&extended));
    for line in [
        "ssh-dss AAAAB3NzaC1kc3M= old",
        renamed.as_str(),
        "ssh-ed25519 !!!",
        extended.as_str(),
    ] {
        assert!(sign(&authority.key, &spec(line)).is_err(), "{line}");
    }
    Ok(())
}
