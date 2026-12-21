use capsid_core::named_enum;
use serde::{Deserialize, Serialize};

use crate::{ProjectId, time::UnixMillis};

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum SealKind {
        File = "file",
        Shamir = "shamir",
    }
}

#[cfg(feature = "sql")]
capsid_core::sql_text!(SealKind);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Seal {
    pub kind: SealKind,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold: Option<u8>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shares: Option<u8>,

    pub created_at: UnixMillis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Term {
    pub number: u64,

    pub project_keys: u64,

    pub created_at: UnixMillis,
}

// The answering controller's view of the cluster's keyring.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Status {
    pub sealed: bool,

    // Shamir shares this controller holds toward unsealing.
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub shares_held: u8,

    pub seals: Vec<Seal>,

    pub terms: Vec<Term>,

    // Secret revisions still sealed under an older project key.
    pub values_to_rewrap: u64,

    // Checkpoint keys stored plain, from before the keyring, or sealed under
    // an older project key.
    pub checkpoint_keys_to_rewrap: u64,

    // Volume keys stored plain, from before the keyring, or sealed under an
    // older project key.
    pub volume_keys_to_rewrap: u64,

    // Ledger keys stored plain, from before the keyring, or sealed under an
    // older project key.
    pub ledger_keys_to_rewrap: u64,

    // Versions of KMS keys sealed under an older project key.
    pub kms_versions_to_rewrap: u64,

    // Root keys of certificate authorities sealed under an older project key.
    pub authority_keys_to_rewrap: u64,
}

// A seal to add: this controller's seal file, or a new split of the root key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SealRequest {
    File,
    Shamir { shares: u8, threshold: u8 },
}

// A seal just added, with the shares of a Shamir seal, which are shown once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Added {
    pub kind: SealKind,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shares: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UnsealRequest {
    pub share: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ProjectKey {
    pub project: ProjectId,

    pub generation: u64,
}
