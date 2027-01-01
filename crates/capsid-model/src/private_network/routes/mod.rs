mod packed;

use std::{
    collections::{BTreeMap, BTreeSet},
    net::Ipv4Addr,
    num::NonZeroU16,
};

use capsid_core::{is_default, named_enum};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, DurableClassId, InstanceId, LedgerId, NodeId, ProjectId, PublishedPort, ServiceId,
    ShardId,
    cluster::Labels,
    durable,
    fault::{CallFault, ReplicaFault},
    ledger,
    load::Wakes,
    private_network::{ConnectRequest, Destination, HttpRule, Identity, routes::packed::Packed},
};

// One attempt of an instance on a worker, as a route names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub node: NodeId,
}

// What a caller may reach at one service port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallRoute {
    pub caller: Endpoint,

    // The service's, which those of its names follow from.
    pub address: Ipv4Addr,

    pub port: NonZeroU16,

    pub service: ServiceId,

    pub backends: Vec<Backend>,

    pub canary: Option<Canary>,

    // What a call that finds no backend waits for.
    pub wakes: Option<Wakes>,

    // The ordinals that a call wakes by name: one that sleeps comes back, and a
    // service scaled to zero has none to name.
    pub sleeping: Vec<u16>,
}

// An instance that provides a service port, with what leads to it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "RouteBackend"))]
#[serde(deny_unknown_fields)]
pub struct Backend {
    pub endpoint: Endpoint,

    // Its own, which leads to it for as long as it runs.
    pub address: Ipv4Addr,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordinal: Option<u16>,

    // It takes the calls to the service's address and to its ordinal's.
    #[serde(default, skip_serializing_if = "is_default")]
    pub serves: bool,

    // It takes the calls to the service's holder name.
    #[serde(default, skip_serializing_if = "is_default")]
    pub holds: bool,
}

// How a call to one address of a service goes on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Way<'a> {
    pub service: ServiceId,

    pub backends: Vec<Endpoint>,

    pub canary: Option<&'a Canary>,

    pub wakes: Option<Wakes>,
}

impl CallRoute {
    // `None` if the address isn't one of the service's, nor an instance's.
    fn way(&self, to: Ipv4Addr) -> Option<Way<'_>> {
        let destination = Destination::of(self.address, to)?;
        let backends = self
            .backends
            .iter()
            .filter(|backend| match destination {
                Destination::Service => backend.serves,
                Destination::Holder => backend.holds,
                Destination::Replica(ordinal) => backend.serves && backend.ordinal == Some(ordinal),
                Destination::Instance => backend.address == to,
            })
            .map(|backend| backend.endpoint)
            .collect();
        // A holder and an instance with an address of its own are ones that run.
        let wakes = match destination {
            Destination::Service => self.wakes,
            Destination::Replica(ordinal) if self.sleeping.contains(&ordinal) => self.wakes,
            Destination::Replica(_) | Destination::Holder | Destination::Instance => None,
        };
        Some(Way {
            service: self.service,
            backends,
            canary: self.canary.as_ref(),
            wakes,
        })
    }
}

// The backends on an update's new revision, and the share of connections
// they take until the update is promoted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Canary {
    pub percent: u8,

    pub backends: BTreeSet<InstanceId>,
}

// A backend's service port, with the callers it admits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeRoute {
    pub backend: Endpoint,

    // Otherwise it takes only the calls to its own address, and those to the
    // service's holder name.
    pub serves: bool,

    pub service: ServiceId,

    pub port: NonZeroU16,

    pub callers: Vec<Endpoint>,

    // The port's HTTP rules, and who each caller is, as the rules and the
    // `capsid-caller` header name it.
    pub http: Vec<HttpRule>,

    pub identities: BTreeMap<InstanceId, Identity>,
}

named_enum! {
    // How the replicas of a shard fence writers that no longer hold what they
    // write.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Fencing {
        // A script class: the shard's owner writes every object of the shard,
        // and the shard's generation fences an old owner.
        #[default]
        Shard = "shard",
        // An image class: the sandbox of each key writes its own object, and
        // the key's generation fences an old sandbox of that key. The shard's
        // generation changes only with its replicas, and its first replica
        // copies it to new ones.
        Key = "key",
    }
}

// One shard of a durable class with storage that a worker owns, keeps a
// replica of, or writes to for a sandbox that runs there: who may commit to
// it and read from it, and at which generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DurableRoute {
    pub class: DurableClassId,

    pub project: ProjectId,

    pub shard: u16,

    // The class's shard count, which picks a key's shard.
    pub shards: u16,

    pub generation: u64,

    // The host attempt that serves the shard; none while the project has no
    // script host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Endpoint>,

    // The workers that keep the shard's storage, the owner's first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replicas: Vec<NodeId>,

    // The replicas a new owner also claims, until the shard is copied to
    // `replicas`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous: Vec<NodeId>,

    // Every worker that kept the shard's storage was forgotten.
    #[serde(default, skip_serializing_if = "is_default")]
    pub lost: bool,

    // The workers with a sandbox or a script that binds the class, which the
    // owner takes calls from.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clients: Vec<NodeId>,

    // The most storage one object's database may hold.
    pub storage_mib: u32,

    // The worker keeps none of the shard's storage, and has the route only
    // to send its script hosts' calls to the shard's owner, or the commits
    // of its sandboxes to the replicas.
    #[serde(default, skip_serializing_if = "is_default")]
    pub call_only: bool,

    #[serde(default, skip_serializing_if = "is_default")]
    pub fencing: Fencing,

    // The project's durables hold more than its `durable_mib` quota, so a
    // commit that would grow an object is refused.
    #[serde(default, skip_serializing_if = "is_default")]
    pub storage_full: bool,
}

impl Fencing {
    // The worker that claims a shard at a new generation and copies it to
    // new replicas: the owner's, or for a key-fenced shard its first replica.
    pub fn keeper(self, owner: Option<Endpoint>, replicas: &[NodeId]) -> Option<NodeId> {
        match self {
            Self::Shard => owner.map(|owner| owner.node),
            Self::Key => replicas.first().copied(),
        }
    }
}

impl DurableRoute {
    pub fn keeper(&self) -> Option<NodeId> {
        self.fencing.keeper(self.owner, &self.replicas)
    }
}

// What the sequencers of a ledger's shards check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LedgerTerms {
    pub ledger: LedgerId,

    pub project: ProjectId,

    // The workers with a sandbox that binds the ledger, which the sequencers
    // take calls from.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clients: Vec<NodeId>,

    pub max_bytes: u64,

    pub entry_bytes: u64,

    pub append_rate: u32,

    pub snapshot_bytes: u64,

    pub keep_snapshots: u16,

    // What a trim leaves of a shard for named readers that are behind; unset if
    // the ledger has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_bytes: Option<u64>,

    // The ledgers of the project, or of a level above it, hold as much as
    // that level's `ledger_mib` quota, so appends are refused.
    #[serde(default, skip_serializing_if = "is_default")]
    pub storage_full: bool,

    // Why a budget that appends draw on is used up, so appends are refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spent: Option<String>,
}

// A shard of a ledger that a worker keeps a replica of: who sequences it at
// which generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShardRoute {
    pub id: ShardId,

    pub number: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ledger::Parent>,

    // The controller knows that the parent ended and named this shard, so the
    // sequencer needn't ask.
    #[serde(default, skip_serializing_if = "is_default")]
    pub opened: bool,

    pub generation: u64,

    // None after its worker was forgotten; the others keep the entries until
    // there is a new one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequencer: Option<NodeId>,

    // The workers that keep the shard's entries, the sequencer's first.
    pub replicas: Vec<NodeId>,

    // The replicas before the newest generation, until its sequencer has
    // aligned the new ones.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous: Vec<NodeId>,

    // The holder of the shard's claim, as the controller last saw it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<ledger::Holder>,

    // The controller recorded the segment this generation starts and
    // dropped `previous`, so the sequencer serves.
    #[serde(default, skip_serializing_if = "is_default")]
    pub settled: bool,

    // Why the sequencer doesn't start, as it told the controller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<String>,

    // Until it is settled, the last index that the controller knows the shard
    // had, 0 for none.
    #[serde(default, skip_serializing_if = "is_default")]
    pub reached: u64,

    // Until then too, the epoch and the end that the controller knows of. A log
    // that lost its last entries may lack them, and they still count.
    #[serde(default, skip_serializing_if = "is_default")]
    pub epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<ledger::End>,

    // Somebody accepted the loss of entries that are damaged or missing.
    #[serde(default, skip_serializing_if = "is_default")]
    pub reopen: bool,

    // The API still copies it from another ledger, or it comes back from a
    // backup.
    #[serde(default, skip_serializing_if = "is_default")]
    pub copying: bool,

    // What the sequencer does to sends to some replicas, for faults.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub faults: Vec<ReplicaFault>,
}

impl ShardRoute {
    pub fn keeps(&self, node: NodeId) -> bool {
        self.replicas.contains(&node) || self.previous.contains(&node)
    }
}

// The shards of one ledger that a worker keeps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LedgerRoute {
    pub terms: LedgerTerms,

    pub shards: Vec<ShardRoute>,
}

// The sandbox of a durable key that runs on the worker, at the key's
// generation, which its storage and requests check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Seat {
    pub class: DurableClassId,

    pub project: ProjectId,

    pub key: String,

    pub instance: InstanceId,

    pub generation: u64,

    // The key's first generation since it was last removed: what its
    // storage holds from an older generation belongs to the removed key, and
    // reads as nothing.
    pub since: u64,

    // The class port, which requests and alarms reach.
    pub port: NonZeroU16,

    #[serde(default, skip_serializing_if = "is_default")]
    pub serial: bool,

    // The key's shard, when its class keeps storage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard: Option<u16>,

    // The workers with a sandbox that binds the class, which the durable takes
    // calls from.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clients: Vec<NodeId>,

    // The project's ceilings on one durable.
    pub limits: durable::Limits,
}

// One worker's share of the private service policy, which the controller
// compiles: where its callers may connect, and who may reach its backends.
// Both ends of a connection decide from their own copy. It also carries the
// durable shards the worker owns or keeps.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(into = "Packed", try_from = "Packed")]
pub struct Routes {
    pub calls: Vec<CallRoute>,

    pub serves: Vec<ServeRoute>,

    pub durables: Vec<DurableRoute>,

    // Durable classes with storage that were removed; a worker deletes their
    // storage. A route that disappears is not enough, since a worker may miss
    // routes for a while.
    pub removed_durables: Vec<DurableClassId>,

    // The durable sandboxes that run on the worker.
    pub seats: Vec<Seat>,

    pub ledgers: Vec<LedgerRoute>,

    // The sandboxes on the worker that sleep, whose published ports it holds
    // until they wake.
    pub sleepers: Vec<Sleeper>,

    // The faults of the calls to and from its instances.
    pub faults: Vec<CallFault>,

    // The controllers' state was restored and nobody has accepted it, so the
    // worker deletes nothing for not being named here.
    pub keep_unnamed: bool,

    // The worker's own labels that programs may see.
    pub labels: Labels,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Sleeper {
    pub instance: InstanceId,

    // The ports of one that fell asleep on another worker, of which this
    // worker knows nothing until it wakes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub arrived: Vec<PublishedPort>,
}

impl Routes {
    pub fn durable(&self, class: DurableClassId, shard: u16) -> Option<&DurableRoute> {
        self.durables
            .iter()
            .find(|route| route.class == class && route.shard == shard)
    }

    // `None` for an address that the caller may not reach at that port.
    pub fn call(&self, request: &ConnectRequest) -> Option<Way<'_>> {
        let mut ways = self
            .calls
            .iter()
            .filter(|route| {
                route.caller.instance == request.instance
                    && route.caller.attempt == request.attempt
                    && route.port == request.port
            })
            .filter_map(|route| route.way(request.address));
        let first = ways.next()?;
        // An instance's address belongs to no service, so it may be behind any
        // that the caller reaches at the port.
        if first.backends.is_empty()
            && let Some(other) = ways.find(|way| !way.backends.is_empty())
        {
            return Some(other);
        }
        Some(first)
    }

    pub fn serve(
        &self,
        backend: InstanceId,
        attempt: AttemptId,
        service: ServiceId,
        port: NonZeroU16,
    ) -> Option<&ServeRoute> {
        self.serves.iter().find(|route| {
            route.backend.instance == backend
                && route.backend.attempt == attempt
                && route.service == service
                && route.port == port
        })
    }
}
