use std::{io, result};

use capsid_core::{Categorized, Category, Failure, range::OutOfRange};
use libp2p::{
    gossipsub::ConfigBuilderError,
    identity::{DecodingError, SigningError},
    noise,
};
use tokio::{
    sync::{AcquireError, TryAcquireError, oneshot::error::RecvError},
    task::JoinError,
    time::error::Elapsed,
};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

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

    #[error("request outcome is uncertain")]
    Uncertain(#[source] io::Error),

    #[error("gossip admission rejected")]
    GossipRejected,

    #[error("gossip admission rate exhausted")]
    GossipRateExhausted,

    #[error("peer socket path is not an owned socket")]
    SocketNotOwned,

    #[error("peer socket path changed during its lifetime")]
    SocketReplaced,

    #[error("peer stream byte budget exhausted")]
    StreamBudget,

    #[error("peer runtime cancelled stream")]
    StreamCancelled,

    #[error("peer stream write direction is closed")]
    StreamClosed,

    #[error("peer stream failed; remote outcome is unknown")]
    StreamFailed,

    #[error("relay substream idle deadline expired")]
    RelayIdle,

    #[error("peer task stopped")]
    Task(#[from] JoinError),

    #[error("peer listener")]
    Listen(#[from] libp2p::TransportError<io::Error>),

    #[error("peer transport security")]
    Noise(#[from] noise::Error),

    #[error("gossip configuration")]
    Gossip(#[from] ConfigBuilderError),

    #[error("peer key encoding")]
    Key(#[from] DecodingError),

    #[error("peer signature")]
    Signing(#[from] SigningError),

    #[error("invalid local message")]
    Message(#[from] serde_json::Error),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    OutOfRange(#[from] OutOfRange),
}

pub type Result<T, E = Error> = result::Result<T, E>;

impl Error {
    capsid_core::failure_constructors!();

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Unauthorized | Self::GossipRejected | Self::SocketNotOwned => {
                Category::PermissionDenied
            }
            Self::Overloaded | Self::GossipRateExhausted | Self::StreamBudget => Category::Busy,
            Self::Unsupported => Category::Unsupported,
            Self::Timeout | Self::RelayIdle => Category::TimedOut,
            Self::Gossip(_) | Self::Key(_) | Self::Message(_) | Self::OutOfRange(_) => {
                Category::InvalidInput
            }
            Self::Io(error) => capsid_core::io_category(error),
            Self::Closed
            | Self::Uncertain(_)
            | Self::SocketReplaced
            | Self::StreamCancelled
            | Self::StreamClosed
            | Self::StreamFailed
            | Self::Task(_)
            | Self::Listen(_)
            | Self::Noise(_)
            | Self::Signing(_) => Category::Internal,
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

impl From<Elapsed> for Error {
    fn from(_: Elapsed) -> Self {
        Self::Timeout
    }
}

// Nothing closes a pool of permits while its runtime runs.
impl From<TryAcquireError> for Error {
    fn from(_: TryAcquireError) -> Self {
        Self::Overloaded
    }
}

impl From<AcquireError> for Error {
    fn from(_: AcquireError) -> Self {
        Self::Closed
    }
}

impl From<RecvError> for Error {
    fn from(_: RecvError) -> Self {
        Self::Closed
    }
}

capsid_core::errno_conversion!(Error);
