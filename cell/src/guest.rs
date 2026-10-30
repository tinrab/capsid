//! What a program inside a sandbox may ask of Cell, through its local socket.
//!
//! The Cell process running the sandbox's VM serves the socket and attaches
//! the sandbox's identity to every call, so a guest cannot act as another.
//! Calls that change cluster state are decided where controller state lives:
//! the local daemon, or the leading controller for an enrolled worker.

use std::{future::Future, io, time::Duration};

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[cfg(target_os = "linux")]
use crate::{
    domain::Instance,
    egress::gateway::PROXY_ADDRESS,
    runs::RunError,
    store::{ControllerStore, StoreError},
};
use crate::{
    domain::{AttemptId, InstanceId, LedgerId, RequestId},
    egress::EgressPolicy,
    ledger::{LedgerOperation, LedgerReply, commits},
    workload::{Spec, mib},
};
#[cfg(target_os = "linux")]
use serde_json::json;
use tokio::time::Instant;

#[cfg(target_os = "linux")]
pub(crate) mod children;
#[cfg(target_os = "linux")]
pub(crate) mod gateway;
#[cfg(test)]
mod tests;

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
    /// For a ledger read that finds no entries, how long the deciding
    /// controller may wait for an append before replying, up to `MAX_DECISION_WAIT`.
    #[serde(default)]
    pub wait_millis: u64,
}

/// Longest one decision waits for an append, within transport deadlines.
pub const MAX_DECISION_WAIT: Duration = Duration::from_secs(5);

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
    /// List the sandbox's broker routes with their remaining allowance.
    Brokers,
}

/// Reply to a [`GuestCall`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum GuestReply {
    /// Reply to a ledger operation.
    Ledger(LedgerReply),
    /// Reply to a child or broker operation.
    Value(Value),
    /// Guest I/O the controller selected in its state actor. The controller
    /// performs it before replying, so a guest never receives this variant.
    #[cfg(target_os = "linux")]
    Attach(Box<children::Attachment>),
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
    /// Run a command in a running child replica, or query one started earlier.
    Exec {
        /// Child name.
        name: String,
        /// Replica ordinal.
        #[serde(default)]
        replica: u16,
        /// The replica's attempt when the command was started; a query for a
        /// replica that restarted since is refused rather than rerun.
        #[serde(default)]
        attempt: Option<AttemptId>,
        /// Idempotency identity, also the command's identity in the child.
        request: RequestId,
        /// Command to start; absent to query the command started with `request`.
        #[serde(default)]
        argv: Option<Vec<String>>,
    },
    /// Remove one child and its instances.
    Remove {
        /// Idempotency identity.
        request: RequestId,
        /// Child name.
        name: String,
    },
}

/// Whether `child` may reach no further than `parent`. A child only uses its
/// parent's own policy, so it never gains broker routes its parent lacks.
pub(crate) fn egress_within(child: &EgressPolicy, parent: &EgressPolicy) -> bool {
    match child {
        EgressPolicy::None => true,
        EgressPolicy::Public => parent.public(),
        EgressPolicy::Restricted(reference) => parent.policy() == Some(*reference),
        EgressPolicy::Brokered(_) => child == parent,
    }
}

/// Decide `call` for the sandbox's current running attempt. `node` is the
/// worker the call came through, or `None` for this daemon's own sandboxes.
#[cfg(target_os = "linux")]
pub(crate) fn execute(
    root: &std::path::Path,
    store: &mut ControllerStore,
    node: Option<crate::domain::NodeId>,
    call: &GuestCall,
    now_millis: u64,
) -> Result<GuestReply, RunError> {
    let instance = store.get(&call.instance.to_string())?;
    if instance.worker != node
        || instance.attempt != call.attempt
        || instance.desired != crate::domain::DesiredState::Running
    {
        return Err(StoreError::Conflict(
            "guest call does not belong to the current running attempt".into(),
        )
        .into());
    }
    match &call.operation {
        GuestOperation::Ledger { ledger, operation } => Ok(GuestReply::Ledger(
            store.ledger_guest(&instance, *ledger, operation, now_millis)?,
        )),
        GuestOperation::Child(operation) => children::execute(root, store, &instance, operation),
        GuestOperation::Brokers => brokers(store, &instance, now_millis).map(GuestReply::Value),
    }
}

/// Decide a call with `decide`. While it reads a ledger and finds no entries,
/// wait for an append in this process and decide again, up to `wait_millis`.
pub(crate) async fn decide_waiting<E, F, D>(
    wait_millis: u64,
    mut decide: D,
) -> Result<GuestReply, E>
where
    D: FnMut() -> F,
    F: Future<Output = Result<GuestReply, E>>,
{
    let deadline = Instant::now() + Duration::from_millis(wait_millis).min(MAX_DECISION_WAIT);
    loop {
        // Subscribe first, so an append between the read and the wait still wakes it.
        let mut commits = commits();
        let reply = decide().await?;
        let empty = matches!(
            &reply,
            GuestReply::Ledger(LedgerReply::Page(page))
                if page.entries.is_empty() && page.snapshot.is_none()
        );
        if !empty || Instant::now() >= deadline {
            return Ok(reply);
        }
        let _ = tokio::time::timeout_at(deadline, commits.changed()).await;
    }
}

/// Perform the guest I/O an `Attach` reply selected, outside the state actor.
#[cfg(target_os = "linux")]
pub(crate) async fn attach(
    reply: GuestReply,
    broker: &std::sync::Arc<crate::cluster::attachments::Broker>,
) -> io::Result<GuestReply> {
    match reply {
        GuestReply::Attach(attachment) => children::attach(*attachment, broker)
            .await
            .map(GuestReply::Value),
        reply => Ok(reply),
    }
}

/// The broker routes of the sandbox's pinned policy, as its guest addresses
/// them, with the current attempt's usage. Never includes a credential.
#[cfg(target_os = "linux")]
fn brokers(
    store: &ControllerStore,
    instance: &Instance,
    now_millis: u64,
) -> Result<Value, RunError> {
    if instance.spec.egress.policy().is_none() {
        return Ok(json!([]));
    }
    let grant = store
        .egress_grant_for_attempt(instance.attempt)?
        .ok_or_else(|| StoreError::Conflict("this attempt has no network grant yet".into()))?;
    let now = i64::try_from(now_millis).map_err(io::Error::other)?;
    let inspection = store.inspect_egress_grant(grant.id, now)?;
    Ok(inspection
        .brokers
        .iter()
        .map(|(name, broker)| {
            json!({
                "name": name,
                "url": format!("http://{PROXY_ADDRESS}/broker/{name}"),
                "upstream": broker.route.upstream,
                "methods": broker.route.methods,
                "paths": broker.route.paths,
                "usage": broker.usage,
                "remaining": broker.remaining,
            })
        })
        .collect())
}
