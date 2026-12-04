pub mod relay;
pub(crate) mod routes;
mod runtime;

pub use routes::fencing::{FenceReceipt, FenceRequest, Ownership};
pub use runtime::{ProxyStatus, release, serve, status};

#[cfg(test)]
mod tests;
