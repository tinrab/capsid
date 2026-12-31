use std::{collections::BTreeMap, net::Ipv4Addr, num::NonZeroU16};

use capsid_core::is_default;
use serde::{Deserialize, Serialize};

use crate::{
    DurableClassId, InstanceId, ServiceId,
    cluster::Labels,
    error::{Error, Result},
    fault::CallFault,
    load::Wakes,
    private_network::{
        Backend, CallRoute, Canary, DurableRoute, Endpoint, HttpRule, Identity, LedgerRoute,
        Routes, Seat, ServeRoute, Sleeper,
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
    sleepers: Vec<Sleeper>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    faults: Vec<CallFault>,

    #[serde(default, skip_serializing_if = "is_default")]
    keep_unnamed: bool,

    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    labels: Labels,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct Backends {
    backends: Vec<Backend>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    canary: Option<Canary>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    wakes: Option<Wakes>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    sleeping: Vec<u16>,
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

    #[serde(default, skip_serializing_if = "is_default")]
    serves: bool,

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
                        backends: route.backends,
                        canary: route.canary,
                        wakes: route.wakes,
                        sleeping: route.sleeping,
                    },
                ),
            })
            .collect();
        let serves = routes
            .serves
            .into_iter()
            .map(|route| Serve {
                backend: route.backend,
                serves: route.serves,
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
            sleepers: routes.sleepers,
            faults: routes.faults,
            keep_unnamed: routes.keep_unnamed,
            labels: routes.labels,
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
                    backends,
                    canary,
                    wakes,
                    sleeping,
                } = at(&packed.backends, call.to)?;
                Ok(CallRoute {
                    caller: call.caller,
                    address: call.address,
                    port: call.port,
                    service: call.service,
                    backends,
                    canary,
                    wakes,
                    sleeping,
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
                    serves: serve.serves,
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
            sleepers: packed.sleepers,
            faults: packed.faults,
            keep_unnamed: packed.keep_unnamed,
            labels: packed.labels,
        })
    }
}
