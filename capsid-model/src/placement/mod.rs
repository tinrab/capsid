mod rules;

use std::fmt;

use capsid_core::named_enum;
use capsid_protocol::reason;
use serde::{Deserialize, Serialize};

use crate::{NodeId, ProjectId, RequestId, time::UnixMillis};

pub use self::rules::{
    MAX_AVOIDED, MAX_PREFERENCES, MAX_WEIGHT, Preference, Priority, Rules, Tolerations,
};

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

impl fmt::Display for Resource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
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

    Held,

    MaxPerWorker,

    Avoided,

    HostPort,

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

    Taint,

    Labels,

    Node,

    Unavailable,
}

impl fmt::Display for Rejection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Capacity { resource } => write!(formatter, "not enough unreserved {resource}"),
            Self::Held => formatter.write_str("its room is kept for other work that goes first"),
            Self::MaxPerWorker => formatter.write_str("holds the most replicas a worker may"),
            Self::Avoided => formatter.write_str("runs a workload this one avoids"),
            Self::RestrictedEgress => formatter.write_str("no authenticated network authority"),
            Self::PublicEgress => formatter.write_str("public egress is not permitted"),
            Self::PrivateNetwork => formatter.write_str("no private networks"),
            Self::Ingress => formatter.write_str("no published ports"),
            Self::HostPort => formatter.write_str("another instance publishes the host port"),
            Self::Workspaces => formatter.write_str("no workspace data"),
            Self::Storage => formatter.write_str("does not hold the mounted volumes"),
            Self::Execution => formatter.write_str("no compatible execution platform"),
            Self::Runtime => formatter.write_str("does not run the instance's runtime"),
            Self::Isolation => formatter.write_str("does not provide the instance's isolation"),
            Self::Gpus => formatter.write_str("has fewer GPUs than the instance needs"),
            Self::Taint => formatter.write_str("has a taint the instance does not tolerate"),
            Self::Labels => formatter.write_str("lacks the required labels"),
            Self::Node => formatter.write_str("is not the node the instance names"),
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

impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some(first) = self.workers.first() else {
            return formatter.write_str("placement blocked: no worker is online");
        };
        match first.rejection {
            Rejection::Capacity { resource } => write!(
                formatter,
                "placement blocked: compatible workers lack unreserved {resource}; waiting for capacity"
            ),
            Rejection::Held => formatter.write_str(
                "placement blocked: the room there is goes to other work first",
            ),
            Rejection::MaxPerWorker => formatter.write_str(
                "placement blocked: every worker holds the most replicas its placement allows",
            ),
            Rejection::Avoided => formatter.write_str(
                "placement blocked: every worker runs a workload this one avoids",
            ),
            Rejection::HostPort => formatter.write_str(
                "placement blocked: other instances publish the host port on every compatible worker",
            ),
            Rejection::RestrictedEgress => formatter.write_str(
                "placement blocked: no online worker supports restricted egress through an authenticated network authority",
            ),
            Rejection::PublicEgress => {
                formatter.write_str("placement blocked: no online worker permits public egress")
            }
            Rejection::PrivateNetwork => formatter.write_str(
                "placement blocked: no online worker supports private networks, which need CAP_NET_ADMIN and CAP_SYS_ADMIN",
            ),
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
                "placement blocked: no online worker supports the instance's runtime; a daemon or worker offers docker with --docker-socket, and host with --allow-host-runtime",
            ),
            Rejection::Isolation => formatter.write_str(
                "placement blocked: no online worker provides the instance's isolation",
            ),
            Rejection::Gpus => {
                formatter.write_str("placement blocked: no online worker has enough GPUs")
            }
            Rejection::Taint => formatter.write_str(
                "placement blocked: every worker that fits has a taint the instance does not tolerate",
            ),
            Rejection::Labels => {
                formatter.write_str("placement blocked: no online worker carries the required labels")
            }
            Rejection::Node => formatter
                .write_str("placement blocked: the named node is not an online worker"),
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
            workers: refusal.map_or_default(|refusal| {
                refusal
                    .workers
                    .iter()
                    .take(MAX_LISTED_WORKERS)
                    .cloned()
                    .collect()
            }),
        }
    }
}

impl From<&Refusal> for Blocked {
    fn from(refusal: &Refusal) -> Self {
        Self::new(&refusal.to_string(), Some(refusal))
    }
}

named_enum! {
    // How much it matters that something starts soon. The first goes first.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum Class {
        // Someone waits for it, or a service has too few replicas.
        Urgent = "urgent",
        Batch = "batch",
        // It would only wait for work itself.
        Spare = "spare",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Kind {
        Run = "run",
        Service = "service",
        Job = "job",
        Function = "function",
        Pool = "pool",
    }
}

#[cfg(feature = "sql")]
capsid_core::sql_text!(Kind);

// Something that waits for room on a worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pending {
    // 1 is next. Work of other projects counts, even if the caller can't see it.
    pub position: usize,

    pub request: RequestId,

    pub project: ProjectId,

    pub kind: Kind,

    pub name: String,

    pub class: Class,

    pub priority: Priority,

    pub since: UnixMillis,

    pub blocked: Blocked,
}

#[cfg(test)]
mod tests;
