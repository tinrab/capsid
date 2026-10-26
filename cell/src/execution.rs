//! Durable worker command identities, independent of transport retries.

use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};

use crate::{
    domain::{AgentTag, Attempt, AttemptId, ClusterId, Instance, NodeId, WorkerRecord},
    logs::RetainedLog,
};

/// Current emitted command format; workers also accept retained v1 commands without groups.
pub const VERSION: u32 = 2;
/// Maximum encoded command size at the worker boundary.
pub const MAX_COMMAND_BYTES: usize = 64 * 1024;
/// Maximum retained active intents on one worker; removal frees a slot.
pub const ACTIVE_CAPACITY: i64 = 128;

/// Digest used by both ends of a command receipt.
pub fn command_receipt(command: &Command) -> std::io::Result<Receipt> {
    use sha2::{Digest, Sha256};
    Ok(Receipt {
        sequence: command.sequence,
        digest: format!("{:x}", Sha256::digest(serde_json::to_vec(command)?)),
    })
}

/// One immutable command in a worker's ordered controller-owned log.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    /// Independent, bounded management-guest ownership.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub management: Vec<crate::remote_management::Intent>,
    /// Explicit grants to collect unpinned historical attempts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collect: Vec<AttemptId>,
    /// Format version, checked before accepting intent.
    pub protocol: u32,
    /// Durable per-worker order, retained across controller reconnects.
    pub sequence: NonZeroU64,
    /// Authoritative current intent, including its original attempt identity.
    pub instance: Instance,
    /// Complete retained attempts for this instance, including the current one.
    pub attempts: Vec<Attempt>,
}

/// Authenticated controller session carrying a stable command.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    /// Cluster already bound in the worker journal.
    pub cluster: ClusterId,
    /// Persistent recipient, never inferred from the local kernel.
    pub node: NodeId,
    /// Recipient process incarnation that established this connection.
    pub agent: AgentTag,
    /// Controller incarnation already accepted by the worker session.
    pub controller_epoch: NonZeroU64,
    /// Stable command payload. A reconnect changes the envelope, not this value.
    pub command: Command,
}

/// Durable acknowledgement of an accepted command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    /// Last accepted command order.
    pub sequence: NonZeroU64,
    /// SHA-256 of its canonical typed payload, excluding the session envelope.
    pub digest: String,
}

/// Completion facts waiting for controller-authorized automatic removal.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Completion {
    /// Bounded application tail with original offsets.
    pub application: RetainedLog,
    /// Bounded serial tail with original offsets.
    pub serial: RetainedLog,
}

/// Worker observation retained until a controller acknowledges this exact version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    /// Cumulative management termination and scratch-release proof.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub management: Vec<crate::remote_management::Observation>,
    /// Durable resource removal for granted historical attempts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collected: Vec<WorkerRecord>,
    /// Per-instance increasing local observation order.
    pub sequence: NonZeroU64,
    /// Last accepted command that established this desired state.
    pub command_sequence: NonZeroU64,
    /// Current attempt and observed state. Desired state remains controller-owned.
    pub instance: Instance,
    /// Actual worker ownership and cleanup proof, separate from application exit.
    pub ownership: Option<WorkerRecord>,
    /// Completion logs do not themselves grant permission to remove resources.
    pub completion: Option<Completion>,
}
