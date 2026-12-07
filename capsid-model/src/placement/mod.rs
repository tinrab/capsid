use std::fmt::{Display, Formatter, Result};

use capsid_protocol::reason;
use serde::{Deserialize, Serialize};

use crate::NodeId;

// How many refusing workers a stored record keeps; the reason covers the rest.
pub const MAX_LISTED_WORKERS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Resource {
    Instances,

    Cpu,

    Memory,

    Disk,

    Gpus,
}

impl Display for Resource {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        formatter.write_str(match self {
            Self::Instances => "instance slots",
            Self::Cpu => "CPU",
            Self::Memory => "memory",
            Self::Disk => "disk",
            Self::Gpus => "GPUs",
        })
    }
}

// Why one worker cannot take an instance. The order decides which reason
// sums up a refusal: a worker that only lacks room comes first, since the
// instance waits for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Rejection {
    Capacity { resource: Resource },

    RestrictedEgress,

    PublicEgress,

    PrivateNetwork,

    Ingress,

    Workspaces,

    Storage,

    Execution,

    Runtime,

    Isolation,

    Gpus,

    Unavailable,
}

impl Display for Rejection {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        match self {
            Self::Capacity { resource } => write!(formatter, "not enough unreserved {resource}"),
            Self::RestrictedEgress => formatter.write_str("no authenticated network authority"),
            Self::PublicEgress => formatter.write_str("public egress is not permitted"),
            Self::PrivateNetwork => formatter.write_str("no private networks"),
            Self::Ingress => formatter.write_str("no published ports"),
            Self::Workspaces => formatter.write_str("no workspace data"),
            Self::Storage => formatter.write_str("does not hold the mounted volumes"),
            Self::Execution => formatter.write_str("no compatible execution platform"),
            Self::Runtime => formatter.write_str("does not run the instance's runtime"),
            Self::Isolation => formatter.write_str("does not provide the instance's isolation"),
            Self::Gpus => formatter.write_str("has fewer GPUs than the instance needs"),
            Self::Unavailable => formatter.write_str("draining or unavailable"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerRejection {
    pub node: NodeId,

    pub rejection: Rejection,
}

// Every worker placement considered and why each refused, the reason that
// sums them up first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Refusal {
    pub workers: Vec<WorkerRejection>,
}

impl Refusal {
    pub fn new(mut workers: Vec<WorkerRejection>) -> Self {
        workers.sort_unstable_by_key(|worker| (worker.rejection, worker.node));
        Self { workers }
    }
}

impl Display for Refusal {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        let Some(first) = self.workers.first() else {
            return formatter
                .write_str("placement blocked: no online enrolled worker is available");
        };
        match first.rejection {
            Rejection::Capacity { resource } => write!(
                formatter,
                "placement blocked: compatible workers lack unreserved {resource}; waiting for capacity"
            ),
            Rejection::RestrictedEgress => formatter.write_str(
                "placement blocked: no online worker supports restricted egress through an authenticated network authority",
            ),
            Rejection::PublicEgress => {
                formatter.write_str("placement blocked: no online worker permits public egress")
            }
            Rejection::PrivateNetwork => {
                formatter.write_str("placement blocked: no online worker supports private networks")
            }
            Rejection::Ingress => {
                formatter.write_str("placement blocked: no online worker supports published ports")
            }
            Rejection::Workspaces => {
                formatter.write_str("placement blocked: no online worker supports workspace data")
            }
            Rejection::Storage => formatter.write_str(
                "placement blocked: the worker owning the mounted volumes is not available for storage placement",
            ),
            Rejection::Execution => formatter.write_str(
                "placement blocked: no online worker advertises a compatible execution platform",
            ),
            Rejection::Runtime => formatter.write_str(
                "placement blocked: no online worker supports the instance's runtime",
            ),
            Rejection::Isolation => formatter.write_str(
                "placement blocked: no online worker provides the instance's isolation",
            ),
            Rejection::Gpus => {
                formatter.write_str("placement blocked: no online worker has enough GPUs")
            }
            Rejection::Unavailable => formatter
                .write_str("placement blocked: every matching worker is draining or unavailable"),
        }
    }
}

// Why work waits to start: the error that holds it, with the workers that
// refused it when placement did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Blocked {
    pub reason: String,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workers: Vec<WorkerRejection>,
}

impl Blocked {
    pub fn new(reason: &str, refusal: Option<&Refusal>) -> Self {
        Self {
            reason: reason::truncate(reason),
            workers: refusal
                .map(|refusal| {
                    refusal
                        .workers
                        .iter()
                        .take(MAX_LISTED_WORKERS)
                        .cloned()
                        .collect()
                })
                .unwrap_or_default(),
        }
    }
}

impl From<&Refusal> for Blocked {
    fn from(refusal: &Refusal) -> Self {
        Self::new(&refusal.to_string(), Some(refusal))
    }
}

#[cfg(test)]
mod tests;
