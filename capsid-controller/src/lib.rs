mod channel;
mod context;
mod creation;
mod failures;
mod pool_claims;
mod request;
#[cfg(any(test, feature = "testing"))]
pub mod testing;

#[cfg(any(test, feature = "testing"))]
pub use crate::request::execute;
pub use crate::{
    channel::{Channel, ExecutionHandle},
    context::{Context, Core},
    creation::Destination,
    failures::Failures,
    pool_claims::PoolClaimWaiters,
    request::{InstanceUse, Job, Reply, Request, reject_internal},
};
