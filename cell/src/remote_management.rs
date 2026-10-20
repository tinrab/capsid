//! Durable, bounded file-management boots separate from application execution.

use serde::{Deserialize, Serialize};

use crate::domain::{AttemptId, InstanceId, RequestId};

/// Controller and worker management-intent capability.
pub const VERSION: u32 = 1;
/// Helpers, including transfers retaining scratch data, admitted per worker.
pub const CAPACITY: usize = cell_protocol::copy::MAX_ACTIVE;
/// Guest memory used by a management boot.
pub const MEMORY_MIB: u32 = 256;

/// Input to atomic controller admission. The caller supplies an authenticated
/// current worker report separately from this operation's immutable identity.
#[derive(Debug, Clone)]
pub struct Request {
    /// Immutable instance identity, resolved before capturing local files.
    pub instance: InstanceId,
    /// Application attempt selected by the client.
    pub expected_attempt: AttemptId,
    /// External copy request identity.
    pub request: RequestId,
    /// Typed copy action and, for upload, content identity.
    pub action: cell_protocol::copy::Action,
    /// Optional verified prepared-image variant with management assets.
    pub runtime_image: Option<String>,
    /// Reserved worker scratch bytes, including copied runtime assets.
    pub temporary_bytes: u64,
    /// Controller admission time in Unix milliseconds.
    pub now_ms: u64,
}

/// A helper may be requested or durably asked to stop. Closing is irreversible.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Desired {
    /// Await the authorized copy attachment, then boot a bounded helper.
    Open,
    /// Stop and collect the helper, including partially bootstrapped work.
    Closed,
}

/// One immutable helper identity in a parent's accepted execution graph.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intent {
    /// Independent management supervisor and boot identity.
    pub id: AttemptId,
    /// Instance whose private disk this helper may own.
    pub instance: InstanceId,
    /// Application attempt confirmed stopped before granting management access.
    pub source_attempt: AttemptId,
    /// External copy identity, retained by the guest on its private disk.
    pub request: RequestId,
    /// SHA-256 of the typed copy action, including its path and content identity.
    pub action_digest: String,
    /// Original grant time; retry never extends the grant.
    pub created_ms: u64,
    /// Fixed expiry with at most the copy protocol's lifetime after creation.
    pub expires_ms: u64,
    /// Pinned prepared-image variant providing trusted management assets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_image: Option<String>,
    /// Snapshot staging and any copied management assets, charged separately.
    pub temporary_bytes: u64,
    /// Monotonic controller-owned intent.
    pub desired: Desired,
}

/// A helper's facts do not replace the application's observed state or result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    /// Accepted reservation; no usable guest endpoint has been reported.
    Reserved,
    /// The management guest is ready for the authorized transfer.
    Ready,
    /// Actual VM termination, disk release, and attempt cleanup are durable.
    Terminated {
        /// Bounded cleanup or helper failure. Missing data is not success proof.
        error: Option<String>,
        /// Verified transfer result recorded before helper shutdown.
        receipt: Option<cell_protocol::copy::Receipt>,
    },
    /// The body owner has also released its scratch snapshot and recovery job.
    Released {
        /// Bounded cleanup or helper failure.
        error: Option<String>,
        /// Same verified result, when available.
        receipt: Option<cell_protocol::copy::Receipt>,
    },
}

impl State {
    /// Verified transfer result, available only alongside durable resource proof.
    pub fn receipt(&self) -> Option<&cell_protocol::copy::Receipt> {
        match self {
            Self::Terminated { receipt, .. } | Self::Released { receipt, .. } => receipt.as_ref(),
            _ => None,
        }
    }
    /// Resource proof permits the application disk to acquire another owner.
    pub fn terminated(&self) -> bool {
        matches!(self, Self::Terminated { .. } | Self::Released { .. })
    }

    /// Scratch and recovery metadata may be retired only after release.
    pub fn released(&self) -> bool {
        matches!(self, Self::Released { .. })
    }

    /// Reject observations that would resurrect a terminated helper.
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

/// Cumulative helper observation carried beside the parent's ordinary facts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    /// Exact controller-granted helper identity.
    pub id: AttemptId,
    /// Monotonic worker-owned lifecycle and result.
    pub state: State,
}

/// Bind a copy operation without putting file contents into the control log.
pub fn action_digest(action: &cell_protocol::copy::Action) -> std::io::Result<String> {
    use sha2::{Digest, Sha256};
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(action)?)))
}

impl Intent {
    /// Validate the bounded wire descriptor before accepting or publishing it.
    pub fn validate(&self) -> std::io::Result<()> {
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
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid management identity, action, assets, or expiry",
            ));
        }
        Ok(())
    }

    /// Only closing may change after accepting this helper identity.
    pub fn accepts(&self, incoming: &Self) -> bool {
        let mut original = self.clone();
        original.desired = incoming.desired;
        original == *incoming
            && !(self.desired == Desired::Closed && incoming.desired == Desired::Open)
    }
}

impl Observation {
    /// Validate identity, diagnostics, and receipt bounds before changing state.
    pub fn validate(&self, intent: &Intent) -> std::io::Result<()> {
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
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "management proof identity, diagnostic, or receipt is invalid",
            ));
        }
        Ok(())
    }
}
