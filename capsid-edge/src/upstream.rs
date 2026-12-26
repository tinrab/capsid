use std::{
    collections::BTreeMap, net::IpAddr, num::NonZeroU16, pin::Pin, sync::Arc, time::Duration,
};

use capsid_client::Attachment;
use capsid_error::Result;
use capsid_model::{
    NodeId, RouteId,
    certificate::IssuedCertificate,
    durable::ObjectCall,
    edge::{
        Table, Used,
        calls::{Reply, RouteCall},
        passes::Entered,
    },
    load::Wakes,
    private_network::Endpoint,
};
use tokio::sync::watch;

pub type Connecting<'a> = Pin<Box<dyn Future<Output = Result<Connected>> + Send + 'a>>;

pub type Opening<'a> = Pin<Box<dyn Future<Output = Result<Attachment>> + Send + 'a>>;

pub type Calling<'a> = Pin<Box<dyn Future<Output = Result<Reply>> + Send + 'a>>;

// Nothing for a ticket that isn't good, or no longer.
pub type Entering<'a> = Pin<Box<dyn Future<Output = Result<Option<Entered>>> + Send + 'a>>;

// The SHA-256 digest of a TLS-ALPN-01 key authorization, if the leader waits
// on a challenge for the host.
pub type Challenging<'a> = Pin<Box<dyn Future<Output = Result<Option<Vec<u8>>>> + Send + 'a>>;

pub type Syncing<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

// The ACME certificates the leader gave the edge, by host.
pub type Managed = BTreeMap<String, Arc<IssuedCertificate>>;

// Counts a request as waiting until it is dropped.
pub type Waiting = Box<dyn Send + Sync>;

pub enum Connected {
    // Carries the guest's forwarding frames.
    Open(Attachment),

    // The replica has as many requests as it takes, some from other edges.
    Full,

    // The worker no longer has an owner of the durable's shard at the
    // generation the edge named.
    Moved,
}

// The way to the replicas; the cluster implements it, so the edge doesn't
// depend on the cluster.
pub trait Upstream: Send + Sync + 'static {
    // The current table, which changes without a restart.
    fn table(&self) -> watch::Receiver<Arc<Table>>;

    fn connect(&self, backend: Endpoint, port: NonZeroU16) -> Connecting<'_>;

    // Whether a worker is in another region than the edge.
    fn is_far(&self, node: NodeId) -> bool;

    // A stream for one request to the object `call` names, at the worker of
    // `owner`, which holds its shard.
    fn connect_durable(&self, owner: Endpoint, call: ObjectCall) -> Connecting<'_>;

    // Tells the controller that a request waits for a replica of a service, or
    // for a sandbox.
    fn wait(&self, wakes: Wakes) -> Waiting;

    // What a route's requests used since it was last told.
    fn used(&self, route: RouteId, used: Used);

    // How a request through a route ended, and after how long.
    fn answered(&self, route: RouteId, status: u16, took: Duration);

    // Takes a step of a call to a function, which only a leader can.
    fn call(&self, call: RouteCall) -> Calling<'_>;

    // A connection to the leader's API for one request to `host`, the route's
    // host, from a client at `client` that reached the edge at `origin`.
    fn open_api(&self, host: String, client: IpAddr, origin: String) -> Opening<'_>;

    // Changes a ticket for a pass to the routes for people on `host`.
    fn enter(&self, host: String, ticket: String) -> Entering<'_>;

    fn challenge(&self, host: String) -> Challenging<'_>;

    // The ACME certificates the edge holds, which it keeps on disk.
    fn certificates(&self) -> watch::Receiver<Arc<Managed>>;

    // Fetches the certificates the table names and the edge doesn't have,
    // and drops those it no longer names.
    fn sync_certificates(&self) -> Syncing<'_>;
}
