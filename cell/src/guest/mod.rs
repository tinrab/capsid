use std::{future::Future, io, path::Path, sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[cfg(target_os = "linux")]
use crate::{
    domain::DesiredState,
    domain::Instance,
    domain::NodeId,
    egress::gateway::proxy_address,
    runs::RunError,
    store::{ControllerStore, StoreError},
};
use crate::{
    domain::{AttemptId, InstanceId, LedgerId, RequestId},
    ledger::{Commits, LedgerOperation, LedgerReply},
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestCall {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub operation: GuestOperation,
}

pub const MAX_DECISION_WAIT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestOperation {
    Ledger {
        ledger: LedgerId,

        operation: LedgerOperation,
    },

    Child(ChildOperation),

    Brokers,
}

impl GuestOperation {
    pub(crate) fn wait(&self) -> Duration {
        match self {
            Self::Ledger {
                operation: LedgerOperation::Read { wait_millis, .. },
                ..
            } => Duration::from_millis(*wait_millis).min(MAX_DECISION_WAIT),
            _ => Duration::ZERO,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum GuestReply {
    Ledger(LedgerReply),

    Value(Value),

    #[cfg(target_os = "linux")]
    Attach(Box<children::Attachment>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Budget {
    pub max: u16,

    pub cpu: u16,

    #[serde(with = "mib")]
    pub memory: u32,

    pub images: Vec<String>,
}

impl Budget {
    pub const MAX_CHILDREN: u16 = 256;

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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ChildOperation {
    Spawn {
        request: RequestId,

        spec: Box<Spec>,
    },

    List,

    Inspect {
        name: String,
    },

    Logs {
        name: String,

        #[serde(default)]
        replica: u16,

        #[serde(default)]
        attempt: Option<AttemptId>,

        #[serde(default)]
        serial: bool,

        #[serde(default)]
        offset: u64,
    },

    Exec {
        name: String,

        #[serde(default)]
        replica: u16,

        #[serde(default)]
        attempt: Option<AttemptId>,

        request: RequestId,

        #[serde(default)]
        argv: Option<Vec<String>>,
    },

    Remove {
        request: RequestId,

        name: String,
    },
}

#[cfg(target_os = "linux")]
pub(crate) fn execute(
    root: &Path,
    store: &mut ControllerStore,
    node: Option<NodeId>,
    call: &GuestCall,
    now_millis: u64,
) -> Result<GuestReply, RunError> {
    let instance = store.get(&call.instance.to_string())?;
    if instance.worker != node
        || instance.attempt != call.attempt
        || instance.desired != DesiredState::Running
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

pub(crate) async fn decide_waiting<E, F, D>(
    commits: &Commits,
    call: &GuestCall,
    mut decide: D,
) -> Result<GuestReply, E>
where
    D: FnMut() -> F,
    F: Future<Output = Result<GuestReply, E>>,
{
    let GuestOperation::Ledger { ledger, .. } = call.operation else {
        return decide().await;
    };
    let deadline = Instant::now() + call.operation.wait();
    loop {
        // Subscribe first, so an append between the read and the wait still wakes it.
        let mut appended = commits.ledger(ledger);
        let reply = decide().await?;
        let empty = matches!(
            &reply,
            GuestReply::Ledger(LedgerReply::Page(page))
                if page.entries.is_empty() && page.snapshot.is_none()
        );
        if !empty || Instant::now() >= deadline {
            return Ok(reply);
        }

        let _ = tokio::time::timeout_at(deadline, appended.changed()).await;
    }
}

#[cfg(target_os = "linux")]
pub(crate) async fn attach(
    reply: GuestReply,
    broker: &Arc<crate::cluster::attachments::Broker>,
) -> io::Result<GuestReply> {
    match reply {
        GuestReply::Attach(attachment) => children::attach(*attachment, broker)
            .await
            .map(GuestReply::Value),
        reply => Ok(reply),
    }
}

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
                "url": format!(
                    "http://{}/broker/{name}",
                    proxy_address(instance.spec.runtime)
                ),
                "upstream": broker.route.upstream,
                "methods": broker.route.methods,
                "paths": broker.route.paths,
                "usage": broker.usage,
                "remaining": broker.remaining,
            })
        })
        .collect())
}
