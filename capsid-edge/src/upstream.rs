use std::{num::NonZeroU16, pin::Pin, sync::Arc, time::Duration};

use capsid_client::Attachment;
use capsid_error::Result;
use capsid_model::{
    RouteId, WorkloadId,
    durable::ObjectCall,
    edge::{
        Table, Used,
        calls::{Reply, RouteCall},
    },
    private_network::Endpoint,
};
use tokio::sync::watch;

pub type Connecting<'a> = Pin<Box<dyn Future<Output = Result<Connected>> + Send + 'a>>;

pub type Calling<'a> = Pin<Box<dyn Future<Output = Result<Reply>> + Send + 'a>>;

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

    // A stream for one request to the object `call` names, at the worker of
    // `owner`, which holds its shard.
    fn connect_durable(&self, owner: Endpoint, call: ObjectCall) -> Connecting<'_>;

    // Tells the controller that a request waits for a replica of the service.
    fn wait(&self, workload: WorkloadId) -> Waiting;

    // What a route's requests used since it was last told.
    fn used(&self, route: RouteId, used: Used);

    // How a request through a route ended, and after how long.
    fn answered(&self, route: RouteId, status: u16, took: Duration);

    // Takes a step of a call to a function, which only a leader can.
    fn call(&self, call: RouteCall) -> Calling<'_>;
}
