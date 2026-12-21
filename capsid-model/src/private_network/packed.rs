use std::{collections::BTreeMap, net::Ipv4Addr, num::NonZeroU16};

use serde::{Deserialize, Serialize};

use crate::{
    DurableClassId, InstanceId, LedgerId, ServiceId,
    bucket::BlobCopy,
    error::{Error, Result},
    fault::CallFault,
    load::Wakes,
    private_network::{
        CallRoute, Canary, DurableRoute, Endpoint, HttpRule, Identity, LedgerRoute, Routes, Seat,
        ServeRoute, Sleeper,
    },
};

// Replicas of one workload reach the same backends and admit the same callers,
// so the stored and sent form of `Routes` holds each of those lists once.
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct Packed {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    backends: Vec<Backends>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    callers: Vec<Callers>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    calls: Vec<Call>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    serves: Vec<Serve>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    durables: Vec<DurableRoute>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    removed_durables: Vec<DurableClassId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    seats: Vec<Seat>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    ledgers: Vec<LedgerRoute>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    held_ledgers: Vec<LedgerId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    sleepers: Vec<Sleeper>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    faults: Vec<CallFault>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    blob_copies: Vec<BlobCopy>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct Backends {
    endpoints: Vec<Endpoint>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    canary: Option<Canary>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    wakes: Option<Wakes>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct Callers {
    endpoints: Vec<Endpoint>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    http: Vec<HttpRule>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    identities: BTreeMap<InstanceId, Identity>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct Call {
    caller: Endpoint,

    address: Ipv4Addr,

    port: NonZeroU16,

    service: ServiceId,

    // A position in `backends`.
    to: usize,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct Serve {
    backend: Endpoint,

    service: ServiceId,

    port: NonZeroU16,

    // A position in `callers`.
    from: usize,
}

fn position<T: PartialEq>(lists: &mut Vec<T>, list: T) -> usize {
    if let Some(known) = lists.iter().position(|known| *known == list) {
        return known;
    }

    lists.push(list);
    lists.len() - 1
}

fn at<T: Clone>(lists: &[T], position: usize) -> Result<T> {
    lists
        .get(position)
        .cloned()
        .ok_or_else(|| Error::invalid("private route names a list that is not in its table"))
}

impl From<Routes> for Packed {
    fn from(routes: Routes) -> Self {
        let (mut backends, mut callers) = (Vec::new(), Vec::new());
        let calls = routes
            .calls
            .into_iter()
            .map(|route| Call {
                caller: route.caller,
                address: route.address,
                port: route.port,
                service: route.service,
                to: position(
                    &mut backends,
                    Backends {
                        endpoints: route.backends,
                        canary: route.canary,
                        wakes: route.wakes,
                    },
                ),
            })
            .collect();
        let serves = routes
            .serves
            .into_iter()
            .map(|route| Serve {
                backend: route.backend,
                service: route.service,
                port: route.port,
                from: position(
                    &mut callers,
                    Callers {
                        endpoints: route.callers,
                        http: route.http,
                        identities: route.identities,
                    },
                ),
            })
            .collect();
        Self {
            backends,
            callers,
            calls,
            serves,
            durables: routes.durables,
            removed_durables: routes.removed_durables,
            seats: routes.seats,
            ledgers: routes.ledgers,
            held_ledgers: routes.held_ledgers,
            sleepers: routes.sleepers,
            faults: routes.faults,
            blob_copies: routes.blob_copies,
        }
    }
}

impl TryFrom<Packed> for Routes {
    type Error = Error;

    fn try_from(packed: Packed) -> Result<Self> {
        let calls = packed
            .calls
            .into_iter()
            .map(|call| {
                let Backends {
                    endpoints,
                    canary,
                    wakes,
                } = at(&packed.backends, call.to)?;
                Ok(CallRoute {
                    caller: call.caller,
                    address: call.address,
                    port: call.port,
                    service: call.service,
                    backends: endpoints,
                    canary,
                    wakes,
                })
            })
            .collect::<Result<_>>()?;
        let serves = packed
            .serves
            .into_iter()
            .map(|serve| {
                let Callers {
                    endpoints,
                    http,
                    identities,
                } = at(&packed.callers, serve.from)?;
                Ok(ServeRoute {
                    backend: serve.backend,
                    service: serve.service,
                    port: serve.port,
                    callers: endpoints,
                    http,
                    identities,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            calls,
            serves,
            durables: packed.durables,
            removed_durables: packed.removed_durables,
            seats: packed.seats,
            ledgers: packed.ledgers,
            held_ledgers: packed.held_ledgers,
            sleepers: packed.sleepers,
            faults: packed.faults,
            blob_copies: packed.blob_copies,
        })
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_protocol::ContentDigest;

    use super::*;
    use crate::{
        AttemptId, FaultId, NodeId, ProjectId, durable::Limits, fault::ReplicaFault,
        private_network::Fencing, time::UnixMillis, workload::MAX_REPLICAS,
    };

    fn endpoints(count: u16) -> Vec<Endpoint> {
        (0..count)
            .map(|_| Endpoint {
                instance: InstanceId::new(),
                attempt: AttemptId::new(),
                node: NodeId::new(),
            })
            .collect()
    }

    #[test]
    fn test_replicas_share_their_lists_and_every_route_reads_back() -> Result {
        const LIST_BYTES: usize = 64 * 1024;
        let port = NonZeroU16::new(8080).ok_or("zero port")?;
        let service = ServiceId::new();
        let (callers, backends) = (endpoints(MAX_REPLICAS), endpoints(MAX_REPLICAS));
        let mut routes = Routes {
            calls: callers
                .iter()
                .map(|caller| CallRoute {
                    caller: *caller,
                    address: Ipv4Addr::new(198, 19, 0, 1),
                    port,
                    service,
                    backends: backends.clone(),
                    canary: None,
                    wakes: None,
                })
                .collect(),
            serves: backends
                .iter()
                .map(|backend| ServeRoute {
                    backend: *backend,
                    service,
                    port,
                    callers: callers.clone(),
                    http: Vec::new(),
                    identities: BTreeMap::new(),
                })
                .collect(),
            durables: vec![DurableRoute {
                class: DurableClassId::new(),
                project: ProjectId::DEFAULT,
                shard: 3,
                shards: 64,
                generation: 2,
                owner: Some(backends[0]),
                replicas: vec![backends[0].node],
                previous: Vec::new(),
                storage_mib: 1024,
                call_only: false,
                fencing: Fencing::Key,
                storage_full: true,
            }],
            removed_durables: vec![DurableClassId::new()],
            seats: vec![Seat {
                class: DurableClassId::new(),
                project: ProjectId::DEFAULT,
                key: "room-42".to_owned(),
                instance: backends[0].instance,
                generation: 4,
                since: 2,
                port: NonZeroU16::MIN,
                serial: true,
                shard: Some(3),
                limits: Limits::default(),
            }],
            ledgers: vec![LedgerRoute {
                ledger: LedgerId::new(),
                project: ProjectId::DEFAULT,
                generation: 5,
                sequencer: backends[0].node,
                replicas: vec![backends[0].node],
                previous: Vec::new(),
                clients: vec![backends[0].node],
                max_bytes: 1 << 30,
                batch_bytes: 1 << 20,
                append_rate: 200,
                snapshot_bytes: 1 << 28,
                keep_snapshots: 3,
                storage_full: false,
                spent: Some("the budget is used up".to_owned()),
                holder: None,
                settled: true,
                call_only: false,
                copying: true,
                faults: vec![ReplicaFault {
                    fault: FaultId::new(),
                    ends_at: UnixMillis::from_ms(5_000),
                    node: backends[0].node,
                    delay_ms: Some(100),
                }],
            }],
            held_ledgers: vec![LedgerId::new()],
            sleepers: vec![Sleeper {
                instance: InstanceId::new(),
                arrived: vec![],
            }],
            faults: vec![CallFault {
                fault: FaultId::new(),
                ends_at: UnixMillis::from_ms(5_000),
                between: [backends[0].instance].into(),
                and: [InstanceId::new()].into(),
                delay_ms: None,
            }],
            blob_copies: vec![BlobCopy {
                project: ProjectId::DEFAULT,
                digest: ContentDigest::of(b"blob"),
                bytes: 4,
                sources: vec![NodeId::new()],
            }],
        };
        // One backend admits fewer, and keeps a list of its own.
        routes.serves[0].callers.truncate(1);
        let packed = Packed::from(routes.clone());
        assert_eq!((packed.backends.len(), packed.callers.len()), (1, 2));

        let bytes = serde_json::to_vec(&routes)?;
        assert!(bytes.len() < 8 * LIST_BYTES, "{}", bytes.len());
        assert_eq!(serde_json::from_slice::<Routes>(&bytes)?, routes);
        Ok(())
    }

    #[test]
    fn test_a_route_to_a_missing_list_is_refused() -> Result {
        let mut packed = Packed::from(Routes {
            calls: vec![CallRoute {
                caller: endpoints(1)[0],
                address: Ipv4Addr::LOCALHOST,
                port: NonZeroU16::MIN,
                service: ServiceId::new(),
                backends: endpoints(1),
                canary: None,
                wakes: None,
            }],
            serves: Vec::new(),
            durables: Vec::new(),
            removed_durables: Vec::new(),
            seats: Vec::new(),
            ledgers: Vec::new(),
            held_ledgers: Vec::new(),
            sleepers: Vec::new(),
            faults: Vec::new(),
            blob_copies: Vec::new(),
        });
        packed.backends.clear();
        let bytes = serde_json::to_vec(&packed)?;
        assert!(serde_json::from_slice::<Routes>(&bytes).is_err());
        Ok(())
    }
}
