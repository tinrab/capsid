use std::{collections::BTreeSet, str::FromStr};

use capsid_core::{
    is_default, len_u64, named_enum,
    units::{DAY_MS, KIB},
};
use serde::{Deserialize, Serialize};

use crate::{
    KmsKeyId, Name, ProjectId, Validate,
    error::{Error, Result},
    time::UnixMillis,
};

// Keys of one project; they hold no capacity, so a fixed cap is enough.
pub const MAX_KMS_KEYS: u64 = 256;

// Versions a key keeps until its minimum is raised.
pub const MAX_VERSIONS: u32 = 64;

// What one operation takes in; larger data goes through a data key.
const MAX_INPUT_BYTES: u64 = 64 * KIB;

const MAX_CONTEXT_BYTES: u64 = KIB;

// A ciphertext or signature of the largest input, in base64 with its prefix.
pub const MAX_SEALED_BYTES: u64 = 96 * KIB;

const MIN_ROTATION_MS: u64 = DAY_MS;

const MAX_ROTATION_MS: u64 = 3_650 * DAY_MS;

const MAX_BINDINGS: usize = 16;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum KeyType {
        Aes256Gcm = "aes256-gcm",
        EcdsaP256 = "ecdsa-p256",
        Ed25519 = "ed25519",
        HmacSha256 = "hmac-sha256",
    }
}

impl KeyType {
    fn encrypts(self) -> bool {
        self == Self::Aes256Gcm
    }

    // Signs with a private key whose public half anyone may have.
    fn asymmetric(self) -> bool {
        matches!(self, Self::EcdsaP256 | Self::Ed25519)
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Access {
        // Only what reveals nothing: encrypt, data keys, rewrap, verify, and
        // the public key.
        Encrypt = "encrypt",
        All = "all",
    }
}

// A key that an instance's launch or a script may use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub name: Name,

    #[serde(default = "full_access")]
    pub access: Access,
}

fn full_access() -> Access {
    Access::All
}

impl FromStr for Binding {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (name, access) = match value.split_once(':') {
            None => (value, Access::All),
            Some((name, access)) => (
                name,
                Access::from_name(access)
                    .ok_or_else(|| Error::invalid("KMS key access must be encrypt or all"))?,
            ),
        };
        Ok(Self {
            name: name.parse()?,
            access,
        })
    }
}

impl Binding {
    pub fn validate_all<'a>(bindings: impl ExactSizeIterator<Item = &'a Self>) -> Result<()> {
        if bindings.len() > MAX_BINDINGS {
            return Err(Error::invalid(format!(
                "at most {MAX_BINDINGS} KMS keys may be bound"
            )));
        }

        let mut seen = BTreeSet::new();
        for binding in bindings {
            if !seen.insert(binding.name.as_str()) {
                return Err(Error::invalid("duplicate KMS key binding"));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct KeySpec {
    pub name: Name,

    #[serde(rename = "type")]
    pub key_type: KeyType,

    // The leader adds a version this often.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotate_every_ms: Option<u64>,
}

impl Validate for KeySpec {
    fn validate(&self) -> Result<()> {
        validate_rotation(self.rotate_every_ms)
    }
}

fn validate_rotation(every_ms: Option<u64>) -> Result<()> {
    if every_ms.is_some_and(|ms| !(MIN_ROTATION_MS..=MAX_ROTATION_MS).contains(&ms)) {
        return Err(Error::invalid(
            "a KMS key rotates at most once a day and at least once in ten years",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct KeyUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotate_every_ms: Option<u64>,

    // Stops rotating on a period.
    #[serde(default, skip_serializing_if = "is_default")]
    pub manual_rotation: bool,

    // Deletes the versions below it, and what they sealed with them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_decrypt_version: Option<u32>,
}

impl Validate for KeyUpdate {
    fn validate(&self) -> Result<()> {
        if self.manual_rotation && self.rotate_every_ms.is_some() {
            return Err(Error::invalid(
                "a KMS key rotates either on a period or by hand",
            ));
        }

        if self.min_decrypt_version == Some(0) {
            return Err(Error::invalid("KMS key versions start at 1"));
        }
        validate_rotation(self.rotate_every_ms)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct KmsKey {
    pub id: KmsKeyId,

    pub project: ProjectId,

    pub name: Name,

    #[serde(rename = "type")]
    pub key_type: KeyType,

    // The newest version, which new operations use.
    pub version: u32,

    pub min_decrypt_version: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotate_every_ms: Option<u64>,

    pub created_at: UnixMillis,

    pub rotated_at: UnixMillis,
}

impl KmsKey {
    pub fn rotation_due(&self, now: UnixMillis) -> bool {
        self.rotate_every_ms
            .is_some_and(|every| self.rotated_at.after(every).reached_by(now))
    }

    pub fn at_version_cap(&self) -> bool {
        self.version - self.min_decrypt_version + 1 >= MAX_VERSIONS
    }
}

// One use of a key. A `context` is bound into a ciphertext, and decrypting
// needs the same one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    Encrypt {
        #[serde(with = "capsid_core::encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        plaintext: Vec<u8>,

        #[serde(
            default,
            with = "capsid_core::encoding",
            skip_serializing_if = "Vec::is_empty"
        )]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        context: Vec<u8>,
    },

    Decrypt {
        ciphertext: String,

        #[serde(
            default,
            with = "capsid_core::encoding",
            skip_serializing_if = "Vec::is_empty"
        )]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        context: Vec<u8>,
    },

    // Encrypts again under the newest version, without returning the
    // plaintext.
    Rewrap {
        ciphertext: String,

        #[serde(
            default,
            with = "capsid_core::encoding",
            skip_serializing_if = "Vec::is_empty"
        )]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        context: Vec<u8>,
    },

    // A new 256-bit key, with its ciphertext under this one.
    DataKey {
        #[serde(
            default,
            with = "capsid_core::encoding",
            skip_serializing_if = "Vec::is_empty"
        )]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        context: Vec<u8>,
    },

    Sign {
        #[serde(with = "capsid_core::encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        message: Vec<u8>,
    },

    Verify {
        #[serde(with = "capsid_core::encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        message: Vec<u8>,

        signature: String,
    },

    PublicKey,
}

impl Operation {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Encrypt { .. } => "encrypt",
            Self::Decrypt { .. } => "decrypt",
            Self::Rewrap { .. } => "rewrap",
            Self::DataKey { .. } => "data-key",
            Self::Sign { .. } => "sign",
            Self::Verify { .. } => "verify",
            Self::PublicKey => "public-key",
        }
    }

    pub fn access(&self) -> Access {
        match self {
            Self::Decrypt { .. } | Self::Sign { .. } => Access::All,
            Self::Encrypt { .. }
            | Self::Rewrap { .. }
            | Self::DataKey { .. }
            | Self::Verify { .. }
            | Self::PublicKey => Access::Encrypt,
        }
    }

    // Whether a key of `key_type` does this operation.
    pub fn check(&self, key_type: KeyType) -> Result<()> {
        let fits = match self {
            Self::Encrypt { .. }
            | Self::Decrypt { .. }
            | Self::Rewrap { .. }
            | Self::DataKey { .. } => key_type.encrypts(),
            Self::Sign { .. } | Self::Verify { .. } => !key_type.encrypts(),
            Self::PublicKey => key_type.asymmetric(),
        };
        if !fits {
            return Err(Error::invalid(format!(
                "a key of type {key_type} doesn't {}",
                self.name()
            )));
        }
        Ok(())
    }
}

impl Validate for Operation {
    fn validate(&self) -> Result<()> {
        let (input, context, sealed) = match self {
            Self::Encrypt { plaintext, context } => (plaintext.len(), context.len(), 0),
            Self::Decrypt {
                ciphertext,
                context,
            }
            | Self::Rewrap {
                ciphertext,
                context,
            } => (0, context.len(), ciphertext.len()),
            Self::DataKey { context } => (0, context.len(), 0),
            Self::Sign { message } => (message.len(), 0, 0),
            Self::Verify { message, signature } => (message.len(), 0, signature.len()),
            Self::PublicKey => (0, 0, 0),
        };
        if len_u64(input) > MAX_INPUT_BYTES || len_u64(context) > MAX_CONTEXT_BYTES {
            return Err(Error::invalid(format!(
                "a KMS operation takes at most {MAX_INPUT_BYTES} bytes of data and {MAX_CONTEXT_BYTES} of context; encrypt more through a data key"
            )));
        }

        if len_u64(sealed) > MAX_SEALED_BYTES {
            return Err(Error::invalid(format!(
                "a ciphertext or signature takes at most {MAX_SEALED_BYTES} bytes"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Answer {
    Ciphertext {
        ciphertext: String,
    },

    Plaintext {
        #[serde(with = "capsid_core::encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        plaintext: Vec<u8>,
    },

    DataKey {
        #[serde(with = "capsid_core::encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        plaintext: Vec<u8>,

        ciphertext: String,
    },

    Signature {
        signature: String,
    },

    Verified {
        valid: bool,
    },

    // In PEM, for the newest version.
    PublicKey {
        public_key: String,

        version: u32,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bindings_parse_with_their_access() -> Result<()> {
        let all: Binding = "orders".parse()?;
        assert_eq!(all.access, Access::All);
        let write_only: Binding = "orders:encrypt".parse()?;
        assert_eq!(write_only.access, Access::Encrypt);
        assert!("orders:read".parse::<Binding>().is_err());
        assert!(Binding::validate_all([all, write_only].iter()).is_err());
        Ok(())
    }

    #[test]
    fn test_operations_fit_their_key_types() {
        let encrypt = Operation::Encrypt {
            plaintext: b"x".to_vec(),
            context: Vec::new(),
        };
        assert!(encrypt.check(KeyType::Aes256Gcm).is_ok());
        assert!(encrypt.check(KeyType::Ed25519).is_err());
        assert!(Operation::PublicKey.check(KeyType::HmacSha256).is_err());
        assert_eq!(
            Operation::Sign {
                message: Vec::new()
            }
            .access(),
            Access::All
        );
        let large = Operation::Encrypt {
            plaintext: vec![0; 64 * 1024 + 1],
            context: Vec::new(),
        };
        assert!(large.validate().is_err());
    }
}
