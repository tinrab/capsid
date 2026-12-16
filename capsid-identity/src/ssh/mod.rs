use aws_lc_rs::{
    rand::{SecureRandom as _, SystemRandom},
    signature::{Ed25519KeyPair, KeyPair as _},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_model::{ca::CertificateKind, time::UnixMillis};
use zeroize::Zeroizing;

use crate::{
    conversion::to_u32,
    error::{Error, Result},
};

const ED25519: &str = "ssh-ed25519";

const CERTIFICATE_SUFFIX: &str = "-cert-v01@openssh.com";

const NONCE_BYTES: usize = 32;

const MAX_KEY_BYTES: usize = 16 * 1024;

const USER: u32 = 1;

const HOST: u32 = 2;

// The key types whose certificates OpenSSH knows; a certificate copies the
// fields of the key's blob as they are, so the type is all it checks.
const KEY_TYPES: [&str; 7] = [
    "ssh-ed25519",
    "ecdsa-sha2-nistp256",
    "ecdsa-sha2-nistp384",
    "ecdsa-sha2-nistp521",
    "ssh-rsa",
    "sk-ssh-ed25519@openssh.com",
    "sk-ecdsa-sha2-nistp256@openssh.com",
];

// What a user certificate allows, as `ssh-keygen` grants by default.
const USER_EXTENSIONS: [&str; 5] = [
    "permit-X11-forwarding",
    "permit-agent-forwarding",
    "permit-port-forwarding",
    "permit-pty",
    "permit-user-rc",
];

// A new SSH authority's key in PKCS#8, and its public key as an
// `authorized_keys` line.
pub struct AuthorityKey {
    pub private: Zeroizing<Vec<u8>>,

    pub public: String,
}

pub fn generate_authority(comment: &str) -> Result<AuthorityKey> {
    let document = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|error| Error::internal("SSH key generation failed").with_source(error))?;
    let private = Zeroizing::new(document.as_ref().to_vec());
    let pair = pair(&private)?;
    let public = format!(
        "{ED25519} {} {comment}\n",
        STANDARD.encode(public_blob(&pair)?)
    );
    Ok(AuthorityKey { private, public })
}

fn pair(private: &[u8]) -> Result<Ed25519KeyPair> {
    Ed25519KeyPair::from_pkcs8(private)
        .map_err(|error| Error::internal("invalid SSH authority key").with_source(error))
}

fn public_blob(pair: &Ed25519KeyPair) -> Result<Vec<u8>> {
    let mut blob = Wire::default();
    blob.string(ED25519.as_bytes())?;
    blob.string(pair.public_key().as_ref())?;
    Ok(blob.0)
}

// The SSH wire encoding of RFC 4251: big-endian integers, and strings and
// lists with a 32-bit length first.
#[derive(Default)]
struct Wire(Vec<u8>);

impl Wire {
    fn string(&mut self, bytes: &[u8]) -> Result<()> {
        let length = to_u32(bytes.len(), "an SSH string")?;
        self.0.extend_from_slice(&length.to_be_bytes());
        self.0.extend_from_slice(bytes);
        Ok(())
    }
}

pub struct CertificateSpec<'a> {
    pub kind: CertificateKind,

    // A public key as an `authorized_keys` line.
    pub public_key: &'a str,

    pub key_id: &'a str,

    pub principals: &'a [String],

    pub valid_after: UnixMillis,

    pub valid_before: UnixMillis,
}

// A certificate of `spec.public_key` signed by the authority key `private`,
// as a line for `<key>-cert.pub`.
pub fn sign(private: &[u8], spec: &CertificateSpec<'_>) -> Result<String> {
    let (key_type, key) = parse_public_key(spec.public_key)?;
    let pair = pair(private)?;
    let random = SystemRandom::new();
    let mut nonce = [0; NONCE_BYTES];
    let mut serial = [0; 8];
    random
        .fill(&mut nonce)
        .and_then(|()| random.fill(&mut serial))
        .map_err(|error| {
            Error::internal("no randomness for an SSH certificate").with_source(error)
        })?;
    let certificate_type = format!("{key_type}{CERTIFICATE_SUFFIX}");

    let mut blob = Wire::default();
    blob.string(certificate_type.as_bytes())?;
    blob.string(&nonce)?;
    // The key's own fields, after its type.
    blob.0.extend_from_slice(&key[4 + key_type.len()..]);
    blob.0.extend_from_slice(&serial);
    let kind = match spec.kind {
        CertificateKind::User => USER,
        CertificateKind::Host => HOST,
    };
    blob.0.extend_from_slice(&kind.to_be_bytes());
    blob.string(spec.key_id.as_bytes())?;
    let mut principals = Wire::default();
    for principal in spec.principals {
        principals.string(principal.as_bytes())?;
    }

    blob.string(&principals.0)?;
    blob.0
        .extend_from_slice(&spec.valid_after.as_secs().to_be_bytes());
    blob.0
        .extend_from_slice(&spec.valid_before.as_secs().to_be_bytes());
    // No critical options.
    blob.string(&[])?;
    let mut extensions = Wire::default();
    if spec.kind == CertificateKind::User {
        for extension in USER_EXTENSIONS {
            extensions.string(extension.as_bytes())?;
            extensions.string(&[])?;
        }
    }

    blob.string(&extensions.0)?;
    // Reserved.
    blob.string(&[])?;
    blob.string(&public_blob(&pair)?)?;
    let mut signature = Wire::default();
    signature.string(ED25519.as_bytes())?;
    signature.string(pair.sign(&blob.0).as_ref())?;
    blob.string(&signature.0)?;
    Ok(format!(
        "{certificate_type} {} {}\n",
        STANDARD.encode(&blob.0),
        spec.key_id
    ))
}

// The type and blob of a public key in an `authorized_keys` line, checked
// to be one SSH certifies.
fn parse_public_key(line: &str) -> Result<(&str, Vec<u8>)> {
    let invalid = || Error::invalid("the public key is not an OpenSSH public key line");
    if line.len() > MAX_KEY_BYTES {
        return Err(invalid());
    }

    let mut fields = line.split_whitespace();
    let (Some(key_type), Some(encoded)) = (fields.next(), fields.next()) else {
        return Err(invalid());
    };
    if !KEY_TYPES.contains(&key_type) {
        return Err(Error::invalid(format!(
            "SSH certificates take keys of type {}",
            KEY_TYPES.join(", ")
        )));
    }

    let blob = STANDARD
        .decode(encoded)
        .map_err(|error| invalid().with_source(error))?;
    let named = blob
        .get(..4)
        .and_then(|length| <[u8; 4]>::try_from(length).ok())
        .map(u32::from_be_bytes)
        .and_then(|length| usize::try_from(length).ok())
        .and_then(|length| blob.get(4..4 + length));
    if named != Some(key_type.as_bytes()) {
        return Err(invalid());
    }
    Ok((key_type, blob))
}

#[cfg(test)]
mod tests;
