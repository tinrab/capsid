use std::{collections::BTreeMap, net::Ipv4Addr, num::NonZeroU16};

use capsid_core::is_default;
use serde::{Deserialize, Serialize};

use crate::{
    DurableClassId, InstanceId, LedgerId, ServiceId,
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
    lost_ledgers: Vec<LedgerId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    sleepers: Vec<Sleeper>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    faults: Vec<CallFault>,

    #[serde(default, skip_serializing_if = "is_default")]
    keep_unnamed: bool,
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
            lost_ledgers: routes.lost_ledgers,
            sleepers: routes.sleepers,
            faults: routes.faults,
            keep_unnamed: routes.keep_unnamed,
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
            lost_ledgers: packed.lost_ledgers,
            sleepers: packed.sleepers,
            faults: packed.faults,
            keep_unnamed: packed.keep_unnamed,
        })
    }
}
