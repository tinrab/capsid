mod admission;
mod behaviour;
mod config;
mod diagnostics;
mod error;
mod identity;
mod local;
mod memory;
mod millis;
mod muxer;
mod relay;
mod runtime;
mod stream;
#[cfg(test)]
mod testing;
mod traffic;

pub use config::{Config, Limits, Management, Peer, RelayLimits};
pub use diagnostics::FailureKind;
pub use error::{Error, Result};
pub use identity::{Identity, IdentityStore};
pub use libp2p::{Multiaddr, PeerId};
pub use local::{
    Inspection, LocalReply, LocalRequest, LocalServer, Tunnel, connect_control, connect_local,
    receive_local,
};
pub use memory::MemoryReservation;
pub use relay::{RelayStatus, RelayTraffic};
pub use runtime::{
    Connection, Event, GossipMessage, Handle, Incoming, RetryStatus, Runtime, Status, Validator,
};
pub use stream::Stream;

pub const VERSION: u32 = 2;

pub const IDENTITY_VERSION: u32 = 1;

pub const LOCAL_API_VERSION: u32 = 4;

pub const MEMORY_RESERVATION_VERSION: u32 = 2;
