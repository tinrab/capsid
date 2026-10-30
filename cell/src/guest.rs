//! What a program inside a sandbox may ask of Cell, through its local socket.
//!
//! The Cell process running the sandbox's VM serves the socket and attaches
//! the sandbox's identity to every call, so a guest cannot act as another.
//! Calls that change cluster state are decided where controller state lives:
//! the local daemon, or the leading controller for an enrolled worker.

use std::io;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    domain::{AttemptId, InstanceId, LedgerId, RequestId},
    egress::EgressPolicy,
    ledger::{LedgerOperation, LedgerReply},
    workload::{Spec, mib},
};

#[cfg(target_os = "linux")]
pub(crate) mod children;
#[cfg(target_os = "linux")]
pub(crate) mod gateway;

/// One call from a guest, with the identity its host attached.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestCall {
    /// Sandbox that made the call, taken from the VM's supervisor state.
    pub instance: InstanceId,
    /// Attempt that made the call. Only the current running attempt is admitted.
    pub attempt: AttemptId,
    /// Requested operation.
    pub operation: GuestOperation,
}

/// Operations a guest may request.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestOperation {
    /// An operation on a ledger the sandbox binds.
    Ledger {
        /// Pinned ledger selected through the sandbox's binding.
        ledger: LedgerId,
        /// Requested ledger operation.
        operation: LedgerOperation,
    },
    /// Start, inspect, or remove a child workload within the sandbox's budget.
    Child(ChildOperation),
}

/// Reply to a [`GuestCall`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestReply {
    /// Reply to a ledger operation.
    Ledger(LedgerReply),
    /// Reply to a child operation: the child's or children's inspection.
    Child(Value),
}

/// What a sandbox may start as children, declared with the sandbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Budget {
    /// Most children at once.
    pub max: u16,
    /// Most virtual CPUs across children.
    pub cpu: u16,
    /// Most guest memory across children, in integral MiB or GiB.
    #[serde(with = "mib")]
    pub memory: u32,
    /// Image references children may use, exactly as written.
    pub images: Vec<String>,
}

impl Budget {
    /// Most children any budget may allow.
    pub const MAX_CHILDREN: u16 = 256;

    /// Reject budgets that cannot admit a child.
    pub fn validate(&self) -> io::Result<()> {
        if self.max == 0
            || self.max > Self::MAX_CHILDREN
            || self.cpu == 0
            || self.memory == 0
            || self.images.is_empty()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a children budget needs max between 1 and 256, cpu, memory, and at least one image",
            ));
        }
        Ok(())
    }
}

/// Operations on a sandbox's children. A child is named by its parent.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ChildOperation {
    /// Start a child from a workload definition. Retrying with the same
    /// request ID returns the original child.
    Spawn {
        /// Idempotency identity.
        request: RequestId,
        /// Definition; its name is the child's name.
        spec: Box<Spec>,
    },
    /// List current children.
    List,
    /// Inspect one child.
    Inspect {
        /// Child name.
        name: String,
    },
    /// Read retained output of one child replica's attempt.
    Logs {
        /// Child name.
        name: String,
        /// Replica ordinal.
        #[serde(default)]
        replica: u16,
        /// An earlier attempt of the replica; the current one when absent.
        #[serde(default)]
        attempt: Option<AttemptId>,
        /// Read the console instead of the application's output.
        #[serde(default)]
        serial: bool,
        /// First byte offset to read.
        #[serde(default)]
        offset: u64,
    },
    /// Remove one child and its instances.
    Remove {
        /// Idempotency identity.
        request: RequestId,
        /// Child name.
        name: String,
    },
}

/// Whether `child` may reach no further than `parent`.
pub(crate) fn egress_within(child: &EgressPolicy, parent: &EgressPolicy) -> bool {
    match parent {
        EgressPolicy::Public => true,
        EgressPolicy::None => *child == EgressPolicy::None,
        restricted => *child == EgressPolicy::None || child == restricted,
    }
}

/// Decide `call` for the sandbox's current running attempt. `node` is the
/// worker the call came through, or `None` for this daemon's own sandboxes.
#[cfg(target_os = "linux")]
pub(crate) fn execute(
    root: &std::path::Path,
    store: &mut crate::store::ControllerStore,
    node: Option<crate::domain::NodeId>,
    call: &GuestCall,
    now_millis: u64,
) -> Result<GuestReply, crate::runs::RunError> {
    let instance = store.get(&call.instance.to_string())?;
    if instance.worker != node
        || instance.attempt != call.attempt
        || instance.desired != crate::domain::DesiredState::Running
    {
        return Err(crate::store::StoreError::Conflict(
            "guest call does not belong to the current running attempt".into(),
        )
        .into());
    }
    match &call.operation {
        GuestOperation::Ledger { ledger, operation } => Ok(GuestReply::Ledger(
            store.ledger_guest(&instance, *ledger, operation, now_millis)?,
        )),
        GuestOperation::Child(operation) => {
            children::execute(root, store, &instance, operation).map(GuestReply::Child)
        }
    }
}
