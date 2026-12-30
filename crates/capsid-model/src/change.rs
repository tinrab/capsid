use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{
    Egress, RequestId, Validate,
    egress::{AllowedHost, SecretHost},
    error::{Error, Result},
};

// What to change about a sandbox that may run already.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ChangeRequest {
    pub request_id: RequestId,

    pub change: Change,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "SandboxChange"))]
#[serde(default, deny_unknown_fields)]
pub struct Change {
    // How long the sandbox runs on from now, and after each start.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lifetime: Option<Delay>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub sleep_after: Option<Delay>,

    // `None` removes a tag.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, Option<String>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub egress: Option<EgressChange>,
}

impl Change {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

impl Validate for Change {
    fn validate(&self) -> Result<()> {
        if self.is_empty() {
            return Err(Error::invalid("nothing to change was named"));
        }

        match &self.egress {
            Some(EgressChange::Set(egress)) => egress.validate(),
            Some(EgressChange::Edit(edit)) if edit.is_empty() => {
                Err(Error::invalid("the change of the egress names no host"))
            }
            Some(EgressChange::Edit(_)) | None => Ok(()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Delay {
    Never,

    AfterMs(u64),
}

impl Delay {
    pub fn ms(self) -> Option<u64> {
        match self {
            Self::Never => None,
            Self::AfterMs(ms) => Some(ms),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum EgressChange {
    Set(Egress),

    Edit(EgressEdit),
}

// Hosts to add to those that the sandbox reaches, and to take away with the
// secrets at them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct EgressEdit {
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub allow: BTreeSet<AllowedHost>,

    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub secrets: BTreeSet<SecretHost>,

    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub deny: BTreeSet<AllowedHost>,
}

impl EgressEdit {
    // The variables that the secrets name, which must have a placeholder.
    pub fn variables(&self) -> impl Iterator<Item = &str> {
        self.secrets
            .iter()
            .filter_map(|secret| secret.variable.as_deref())
    }

    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}
