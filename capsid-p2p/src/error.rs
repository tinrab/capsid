use capsid_core::{Categorized, Category, Failure};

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
    Uncertain(#[source] std::io::Error),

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
    Task(#[from] tokio::task::JoinError),

    #[error("peer listener")]
    Listen(#[from] libp2p::TransportError<std::io::Error>),

    #[error("peer transport security")]
    Noise(#[from] libp2p::noise::Error),

    #[error("gossip configuration")]
    Gossip(#[from] libp2p::gossipsub::ConfigBuilderError),

    #[error("peer key encoding")]
    Key(#[from] libp2p::identity::DecodingError),

    #[error("peer signature")]
    Signing(#[from] libp2p::identity::SigningError),

    #[error("invalid local message")]
    Message(#[from] serde_json::Error),

    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error(transparent)]
    OutOfRange(#[from] capsid_core::range::OutOfRange),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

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

impl From<rustix::io::Errno> for Error {
    fn from(error: rustix::io::Errno) -> Self {
        Self::Io(error.into())
    }
}
