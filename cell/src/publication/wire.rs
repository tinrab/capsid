//! Read live legacy publishers without weakening the route-set wire format.

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::Path,
};

use serde::{Deserialize, Serialize};

use super::{ROUTE_SET_VERSION, SNAPSHOT_VERSION, VERSION};
use crate::{
    domain::{AttemptId, ProcessIdentity, WorkloadId},
    host,
    workload::PublicationTarget,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Route {
    pub version: u32,
    pub generation: u64,
    pub targets: Vec<PublicationTarget>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyRoute {
    version: u32,
    generation: u64,
    target: Option<PublicationTarget>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StoredRoute {
    Current(Route),
    Legacy(LegacyRoute),
}

impl Route {
    pub fn valid(&self) -> bool {
        if !matches!(self.version, VERSION | ROUTE_SET_VERSION)
            || self.version == VERSION && self.targets.len() > 1
            || self.targets.len() > crate::network::MAX_ROUTED_ATTEMPTS
        {
            return false;
        }
        let mut attempts = BTreeSet::new();
        let mut instances = BTreeSet::new();
        self.targets
            .iter()
            .all(|target| attempts.insert(target.attempt) && instances.insert(target.instance))
    }

    pub fn follows(&self, previous: Option<&Self>) -> bool {
        matches!(self.version, VERSION | ROUTE_SET_VERSION)
            && previous.is_none_or(|old| self.generation > old.generation || self == old)
    }

    pub fn read(path: &Path) -> io::Result<Self> {
        let value = match host::read_json::<StoredRoute>(path)? {
            StoredRoute::Current(route) if route.version == ROUTE_SET_VERSION => route,
            StoredRoute::Legacy(route) if route.version == VERSION => Route {
                version: route.version,
                generation: route.generation,
                targets: route.target.into_iter().collect(),
            },
            _ => {
                return Err(io::Error::other(
                    "unsupported publisher route version or shape",
                ));
            }
        };
        // Shape and membership are checked before this route can acknowledge traffic.
        Ok(value)
    }

    pub fn write(&self, path: &Path) -> io::Result<()> {
        if !self.valid() {
            return Err(io::Error::other("invalid publisher route set"));
        }
        if self.version == VERSION {
            host::atomic_json(
                path,
                &LegacyRoute {
                    version: VERSION,
                    generation: self.generation,
                    target: self.targets.first().cloned(),
                },
            )
        } else {
            host::atomic_json(path, self)
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ConnectionMetrics {
    pub version: u32,
    pub collected_at: crate::restart::BootTime,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Snapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<crate::workload::HttpInspection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<ConnectionMetrics>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress_version: Option<u32>,
    pub route_set_version: Option<u32>,
    pub route_fencing_version: Option<u32>,
    pub version: u32,
    pub workload: WorkloadId,
    pub host_boot_id: String,
    pub process: ProcessIdentity,
    pub generation: u64,
    pub bound: bool,
    pub targets: Vec<PublicationTarget>,
    pub connections: BTreeMap<AttemptId, u32>,
    pub error: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacySnapshot {
    #[serde(default)]
    route_fencing_version: Option<u32>,
    version: u32,
    workload: WorkloadId,
    host_boot_id: String,
    process: ProcessIdentity,
    generation: u64,
    bound: bool,
    target: Option<PublicationTarget>,
    connections: BTreeMap<AttemptId, u32>,
    error: Option<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StoredSnapshot {
    Current(Snapshot),
    Legacy(LegacySnapshot),
}

impl Snapshot {
    pub fn read(path: &Path, id: WorkloadId) -> io::Result<Self> {
        let snapshot = match host::read_json::<StoredSnapshot>(path)? {
            StoredSnapshot::Current(value)
                if value.version == SNAPSHOT_VERSION
                    && value.route_set_version == Some(ROUTE_SET_VERSION)
                    && value.route_fencing_version == Some(super::FENCING_VERSION) =>
            {
                value
            }
            StoredSnapshot::Legacy(value) if value.version == VERSION => Snapshot {
                http: None,
                metrics: None,
                ingress_version: None,
                route_set_version: None,
                route_fencing_version: value.route_fencing_version,
                version: value.version,
                workload: value.workload,
                host_boot_id: value.host_boot_id,
                process: value.process,
                generation: value.generation,
                bound: value.bound,
                targets: value.target.into_iter().collect(),
                connections: value.connections,
                error: value.error,
            },
            _ => {
                return Err(io::Error::other(
                    "publisher snapshot version or capability mismatch",
                ));
            }
        };
        if snapshot.workload != id {
            return Err(io::Error::other("publisher snapshot identity mismatch"));
        }
        if !(Route {
            version: ROUTE_SET_VERSION,
            generation: snapshot.generation,
            targets: snapshot.targets.clone(),
        })
        .valid()
        {
            return Err(io::Error::other("publisher snapshot target set is invalid"));
        }
        Ok(snapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{InstanceId, RevisionId};

    fn target() -> PublicationTarget {
        PublicationTarget {
            revision: RevisionId::new(),
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
        }
    }

    #[test]
    fn legacy_routes_remain_readable_and_strict_shapes_do_not_hide_target_sets() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("route.json");
        let selected = target();
        host::atomic_json(
            &path,
            &serde_json::json!({"version":1,"generation":9,"target":selected}),
        )?;
        let route = Route::read(&path)?;
        assert_eq!(route.targets, vec![selected.clone()]);
        assert!(route.follows(None));
        route.write(&path)?;
        let wire: serde_json::Value = host::read_json(&path)?;
        assert!(wire.get("targets").is_none());
        host::atomic_json(
            &path,
            &serde_json::json!({"version":1,"generation":10,"target":selected,"targets":[]}),
        )?;
        assert!(Route::read(&path).is_err());
        host::atomic_json(
            &path,
            &serde_json::json!({"version":2,"generation":10,"target":selected}),
        )?;
        assert!(Route::read(&path).is_err());
        Ok(())
    }

    #[test]
    fn target_sets_bound_membership_and_reject_duplicate_attempts_and_instances() {
        let route = Route {
            version: ROUTE_SET_VERSION,
            generation: 1,
            targets: (0..crate::network::MAX_ROUTED_ATTEMPTS)
                .map(|_| target())
                .collect(),
        };
        assert!(route.valid());
        let mut extra = route.clone();
        extra.targets.push(target());
        assert!(!extra.valid());
        let mut duplicate = route.clone();
        duplicate.targets[1].attempt = duplicate.targets[0].attempt;
        assert!(!duplicate.valid());
        let mut duplicate = route.clone();
        duplicate.targets[1].instance = duplicate.targets[0].instance;
        assert!(!duplicate.valid());
        assert!(
            !Route {
                version: VERSION,
                ..route
            }
            .valid()
        );
    }

    #[test]
    fn snapshot_readers_normalize_live_legacy_state_and_reject_wrong_capabilities() -> io::Result<()>
    {
        let root = tempfile::tempdir()?;
        let path = root.path().join("status.json");
        let id = WorkloadId::new();
        let selected = target();
        let legacy = serde_json::json!({"version":1,"workload":id,"host_boot_id":"boot","process":{"pid":1,"start_ticks":1},"generation":7,"bound":true,"target":selected,"connections":{},"error":null});
        host::atomic_json(&path, &legacy)?;
        let normalized = Snapshot::read(&path, id)?;
        assert_eq!(normalized.targets, vec![selected]);
        assert_eq!(normalized.route_set_version, None);
        assert_eq!(normalized.route_fencing_version, None);
        let native = Snapshot {
            version: SNAPSHOT_VERSION,
            route_set_version: Some(ROUTE_SET_VERSION),
            route_fencing_version: Some(super::super::FENCING_VERSION),
            ..normalized
        };
        host::atomic_json(&path, &native)?;
        assert_eq!(Snapshot::read(&path, id)?.generation, 7);
        assert!(Snapshot::read(&path, WorkloadId::new()).is_err());
        host::atomic_json(
            &path,
            &Snapshot {
                route_set_version: None,
                ..native.clone()
            },
        )?;
        assert!(Snapshot::read(&path, id).is_err());
        host::atomic_json(
            &path,
            &Snapshot {
                version: SNAPSHOT_VERSION + 1,
                ..native
            },
        )?;
        assert!(Snapshot::read(&path, id).is_err());
        Ok(())
    }
}
