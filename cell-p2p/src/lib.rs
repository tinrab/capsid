mod admission;
mod behaviour;
mod config;
mod diagnostics;
mod identity;
mod local;
mod memory;
mod millis;
mod muxer;
mod relay;
mod runtime;
mod stream;
mod traffic;

pub use config::{Config, Limits, Management, Peer, RelayLimits};
pub use diagnostics::FailureKind;
pub use identity::{Identity, IdentityStore};
pub use libp2p::{Multiaddr, PeerId};
pub use local::{
    LocalReply, LocalRequest, LocalServer, Tunnel, connect_control, connect_local, receive_local,
};
pub use memory::MemoryReservation;
pub use relay::{RelayStatus, RelayTraffic};
pub use runtime::{
    Connection, Event, GossipMessage, Handle, Incoming, RetryStatus, Runtime, Status, Validator,
};
pub use stream::Stream;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid peer configuration: {0}")]
    Configuration(&'static str),

    #[error("peer or protocol is not authorized")]
    Unauthorized,

    #[error("peer networking capacity exhausted")]
    Overloaded,

    #[error("peer runtime closed")]
    Closed,

    #[error("remote protocol is unsupported")]
    Unsupported,

    #[error("peer operation deadline expired")]
    Timeout,

    #[error("request outcome is uncertain: {0}")]
    Uncertain(#[source] std::io::Error),

    #[error("peer protocol failure: {0}")]
    Protocol(&'static str),

    #[error("{0} is unavailable after a panic")]
    Poisoned(&'static str),

    #[error("peer byte accounting failed: {0}")]
    Accounting(&'static str),

    #[error("peer task stopped: {0}")]
    Task(#[from] tokio::task::JoinError),

    #[error("peer listener: {0}")]
    Listen(#[from] libp2p::TransportError<std::io::Error>),

    #[error("peer transport security: {0}")]
    Noise(#[from] libp2p::noise::Error),

    #[error("gossip configuration: {0}")]
    Gossip(#[from] libp2p::gossipsub::ConfigBuilderError),

    #[error("invalid local message: {0}")]
    Message(#[from] serde_json::Error),

    #[error(transparent)]
    Io(#[from] std::io::Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub const VERSION: u32 = 2;

pub const IDENTITY_VERSION: u32 = 1;

pub const LOCAL_API_VERSION: u32 = 3;

pub const MEMORY_RESERVATION_VERSION: u32 = 2;
