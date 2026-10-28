//! Optional, bounded host peer networking independent of Cell's workload runtime.

mod admission;
mod behaviour;
mod config;
mod diagnostics;
mod identity;
pub mod local;
mod memory;
mod muxer;
mod relay;
mod runtime;
mod stream;
mod traffic;

pub use config::{Config, Limits, Management, Peer, RelayLimits};
pub use diagnostics::FailureKind;
pub use identity::{Identity, IdentityStore};
pub use libp2p::{Multiaddr, PeerId};
pub use memory::MemoryReservation;
pub use relay::{RelayStatus, RelayTraffic};
pub use runtime::{
    Connection, Event, GossipMessage, Handle, Incoming, RetryStatus, Runtime, Status, Validator,
};
pub use stream::Stream;

/// Failures distinguish admission from an operation whose remote outcome is unknown.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Invalid configuration, rejected before opening sockets.
    #[error("invalid peer configuration: {0}")]
    Configuration(&'static str),
    /// Peer or protocol lacks explicit permission.
    #[error("peer or protocol is not authorized")]
    Unauthorized,
    /// A bounded queue, stream pool, or validation pool is full.
    #[error("peer networking capacity exhausted")]
    Overloaded,
    /// Runtime has stopped and cannot accept work.
    #[error("peer runtime closed")]
    Closed,
    /// Remote peer does not support the selected protocol.
    #[error("remote protocol is unsupported")]
    Unsupported,
    /// An operation expired before any request payload was dispatched.
    #[error("peer operation deadline expired")]
    Timeout,
    /// Transport failed after request dispatch began. The caller must resolve the remote outcome.
    #[error("request outcome is uncertain: {0}")]
    Uncertain(#[source] std::io::Error),
    /// A bounded protocol check failed.
    #[error("peer protocol failure: {0}")]
    Protocol(&'static str),
    /// Socket, framing, or persistence failure before request dispatch.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// Result returned by the peer runtime.
pub type Result<T> = std::result::Result<T, Error>;

/// Host networking capability generation. Individual wire protocols are versioned separately.
pub const VERSION: u32 = 2;
/// Persistent private identity record format.
pub const IDENTITY_VERSION: u32 = 1;
/// Bounded private Unix API envelope format.
pub const LOCAL_API_VERSION: u32 = 3;
/// Resource reservation calculation and reporting contract.
pub const MEMORY_RESERVATION_VERSION: u32 = 2;
