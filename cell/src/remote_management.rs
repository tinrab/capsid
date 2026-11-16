use std::io::{Error, ErrorKind, Result};

use serde::{Deserialize, Serialize};

use crate::domain::{AttemptId, InstanceId, RequestId};

pub const CAPACITY: usize = cell_protocol::copy::MAX_ACTIVE;

pub const MEMORY_MIB: u32 = 256;

#[derive(Debug, Clone)]
pub struct Request {
    pub instance: InstanceId,

    pub expected_attempt: AttemptId,

    pub request: RequestId,

    pub action: cell_protocol::copy::Action,

    pub runtime_image: Option<String>,

    pub temporary_bytes: u64,

    pub now_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Desired {
    Open,

    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intent {
    pub id: AttemptId,

    pub instance: InstanceId,

    pub source_attempt: AttemptId,

    pub request: RequestId,

    pub action_digest: String,

    pub created_ms: u64,

    pub expires_ms: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_image: Option<String>,

    pub temporary_bytes: u64,

    pub desired: Desired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Reserved,

    Ready,

    Terminated {
        error: Option<String>,

        receipt: Option<cell_protocol::copy::Receipt>,
    },

    Released {
        error: Option<String>,

        receipt: Option<cell_protocol::copy::Receipt>,
    },
}

impl State {
    pub fn receipt(&self) -> Option<&cell_protocol::copy::Receipt> {
        match self {
            Self::Terminated { receipt, .. } | Self::Released { receipt, .. } => receipt.as_ref(),
            _ => None,
        }
    }

    pub fn terminated(&self) -> bool {
        matches!(self, Self::Terminated { .. } | Self::Released { .. })
    }

    pub fn released(&self) -> bool {
        matches!(self, Self::Released { .. })
    }

    pub fn advances(&self, next: &Self) -> bool {
        let rank = |state: &Self| match state {
            Self::Reserved => 0,
            Self::Ready => 1,
            Self::Terminated { .. } => 2,
            Self::Released { .. } => 3,
        };
        rank(next) >= rank(self)
            && match (self, next) {
                (
                    Self::Terminated { error, receipt },
                    Self::Terminated {
                        error: next_error,
                        receipt: next_receipt,
                    }
                    | Self::Released {
                        error: next_error,
                        receipt: next_receipt,
                    },
                )
                | (
                    Self::Released { error, receipt },
                    Self::Released {
                        error: next_error,
                        receipt: next_receipt,
                    },
                ) => error == next_error && receipt == next_receipt,
                _ => true,
            }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub id: AttemptId,

    pub state: State,
}

pub fn action_digest(action: &cell_protocol::copy::Action) -> Result<String> {
    use sha2::{Digest, Sha256};
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(action)?)))
}

impl Intent {
    pub fn validate(&self) -> Result<()> {
        let digest = |value: &str| {
            value.len() == 64
                && value
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        if self.id == self.source_attempt
            || self.request.is_internal()
            || self.temporary_bytes < cell_files::MAX_BYTES
            || !digest(&self.action_digest)
            || self.runtime_image.as_ref().is_some_and(|id| !digest(id))
            || self
                .expires_ms
                .checked_sub(self.created_ms)
                .is_none_or(|duration| {
                    duration == 0 || duration > cell_protocol::copy::DEADLINE_SECS * 1000
                })
        {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid management identity, action, assets, or expiry",
            ));
        }
        Ok(())
    }

    pub fn accepts(&self, incoming: &Self) -> bool {
        let mut original = self.clone();
        original.desired = incoming.desired;
        original == *incoming
            && !(self.desired == Desired::Closed && incoming.desired == Desired::Open)
    }
}

impl Observation {
    pub fn validate(&self, intent: &Intent) -> Result<()> {
        let result = match &self.state {
            State::Terminated { error, receipt } | State::Released { error, receipt } => {
                Some((error, receipt))
            }
            _ => None,
        };
        if self.id != intent.id
            || result.is_some_and(|(error, receipt)| {
                error.as_ref().is_some_and(|s| s.chars().count() > 512)
                    || receipt.as_ref().is_some_and(|r| {
                        r.request_id != intent.request.to_string()
                            || r.identity.len() != 64
                            || !r
                                .identity
                                .bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                            || r.entries > cell_files::MAX_ENTRIES
                            || r.bytes > cell_files::MAX_BYTES
                    })
            })
        {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "management proof identity, diagnostic, or receipt is invalid",
            ));
        }
        Ok(())
    }
}
