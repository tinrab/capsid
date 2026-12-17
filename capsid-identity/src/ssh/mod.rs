use aws_lc_rs::{
    encoding::{AsBigEndian as _, Curve25519SeedBin},
    rand::{SecureRandom as _, SystemRandom},
    signature::{Ed25519KeyPair, KeyPair as _},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_model::{ca::CertificateKind, time::UnixMillis};
use zeroize::Zeroizing;

use crate::{
    authority::CLOCK_SKEW,
    conversion::{to_u32, to_u64},
    error::{Error, Result},
};

const ED25519: &str = "ssh-ed25519";

const CERTIFICATE_SUFFIX: &str = "-cert-v01@openssh.com";

const NONCE_BYTES: usize = 32;

const MAX_KEY_BYTES: usize = 16 * 1024;

const USER: u32 = 1;

const HOST: u32 = 2;

// The key types whose certificates OpenSSH knows, with how many fields
// follow the type in a public key's blob. A certificate copies those fields
// as they are.
const KEY_TYPES: [(&str, usize); 7] = [
    (ED25519, 1),
    ("ecdsa-sha2-nistp256", 2),
    ("ecdsa-sha2-nistp384", 2),
    ("ecdsa-sha2-nistp521", 2),
    ("ssh-rsa", 2),
    ("sk-ssh-ed25519@openssh.com", 2),
    ("sk-ecdsa-sha2-nistp256@openssh.com", 3),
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
// `authorized_keys` line. It doesn't expire; a rotation retires it.
pub struct Root {
    pub public_key: String,

    pub key: Zeroizing<Vec<u8>>,
}

pub fn generate_root(comment: &str) -> Result<Root> {
    let document = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|error| Error::internal("SSH key generation failed").with_source(error))?;
    let key = Zeroizing::new(document.as_ref().to_vec());
    let pair = pair(&key)?;
    let public_key = format!(
        "{ED25519} {} {comment}\n",
        STANDARD.encode(public_blob(&pair)?)
    );
    Ok(Root { public_key, key })
}

// The 32-byte seed of an Ed25519 key in PKCS#8, the form other SSH libraries
// load a key from.
pub fn seed(key: &[u8]) -> Result<Zeroizing<[u8; 32]>> {
    let seed = pair(key)?
        .seed()
        .map_err(|error| Error::internal("invalid SSH key").with_source(error))?;
    let bytes: Curve25519SeedBin<'_> = seed
        .as_be_bytes()
        .map_err(|error| Error::internal("invalid SSH key").with_source(error))?;
    let seed = bytes
        .as_ref()
        .try_into()
        .map_err(|error| Error::internal("an Ed25519 seed is 32 bytes").with_source(error))?;
    Ok(Zeroizing::new(seed))
}

fn pair(key: &[u8]) -> Result<Ed25519KeyPair> {
    Ed25519KeyPair::from_pkcs8(key)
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
    fn u32(&mut self, value: u32) {
        self.0.extend_from_slice(&value.to_be_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.0.extend_from_slice(&value.to_be_bytes());
    }

    fn raw(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }

    fn string(&mut self, bytes: &[u8]) -> Result<()> {
        self.u32(to_u32(bytes.len(), "an SSH string")?);
        self.raw(bytes);
        Ok(())
    }
}

// Splits off the first length-prefixed string of `bytes`.
fn split_string(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = bytes.split_first_chunk::<4>()?;
    let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
    (length <= rest.len()).then(|| rest.split_at(length))
}

pub struct CertificateSpec<'a> {
    pub kind: CertificateKind,

    // A public key as an `authorized_keys` line.
    pub public_key: &'a str,

    pub key_id: &'a str,

    pub principals: &'a [String],

    pub lifetime_ms: u64,

    pub now: UnixMillis,
}

// A certificate as a line for `<key>-cert.pub`.
pub struct Certificate {
    pub line: String,

    pub expires_at: UnixMillis,
}

// A certificate of `spec.public_key` signed by the authority key `key`.
pub fn sign(key: &[u8], spec: &CertificateSpec<'_>) -> Result<Certificate> {
    let (key_type, fields) = parse_public_key(spec.public_key)?;
    let pair = pair(key)?;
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
    let skew = to_u64(CLOCK_SKEW.whole_milliseconds(), "the clock skew")?;
    let expires_at = spec.now.after(spec.lifetime_ms);

    let mut blob = Wire::default();
    blob.string(certificate_type.as_bytes())?;
    blob.string(&nonce)?;
    blob.raw(&fields);
    blob.raw(&serial);
    blob.u32(match spec.kind {
        CertificateKind::User => USER,
        CertificateKind::Host => HOST,
    });
    blob.string(spec.key_id.as_bytes())?;
    let mut principals = Wire::default();
    for principal in spec.principals {
        principals.string(principal.as_bytes())?;
    }

    blob.string(&principals.0)?;
    blob.u64(spec.now.before(skew).as_secs());
    blob.u64(expires_at.as_secs());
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
    Ok(Certificate {
        line: format!(
            "{certificate_type} {} {}\n",
            STANDARD.encode(&blob.0),
            spec.key_id
        ),
        expires_at,
    })
}

// The type of a public key in an `authorized_keys` line, and the fields of
// its blob after the type, checked to be as many as the type has.
fn parse_public_key(line: &str) -> Result<(&str, Vec<u8>)> {
    let invalid = || Error::invalid("the public key is not an OpenSSH public key line");
    if line.len() > MAX_KEY_BYTES {
        return Err(invalid());
    }

    let mut words = line.split_whitespace();
    let (Some(key_type), Some(encoded)) = (words.next(), words.next()) else {
        return Err(invalid());
    };
    let Some(&(_, count)) = KEY_TYPES.iter().find(|(name, _)| *name == key_type) else {
        let names: Vec<&str> = KEY_TYPES.iter().map(|(name, _)| *name).collect();
        return Err(Error::invalid(format!(
            "SSH certificates take keys of type {}",
            names.join(", ")
        )));
    };

    let blob = STANDARD
        .decode(encoded)
        .map_err(|error| invalid().with_source(error))?;
    let Some((named, fields)) = split_string(&blob) else {
        return Err(invalid());
    };
    if named != key_type.as_bytes() {
        return Err(invalid());
    }

    let mut rest = fields;
    for _ in 0..count {
        let Some((_, after)) = split_string(rest) else {
            return Err(invalid());
        };
        rest = after;
    }

    if !rest.is_empty() {
        return Err(invalid());
    }
    Ok((key_type, fields.to_vec()))
}

#[cfg(test)]
mod tests;
