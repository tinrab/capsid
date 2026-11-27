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

    #[error("request outcome is uncertain")]
    Uncertain(#[source] std::io::Error),

    #[error("peer protocol failure: {0}")]
    Protocol(&'static str),

    #[error("gossip admission rejected")]
    GossipRejected,

    #[error("gossip admission rate exhausted")]
    GossipRateExhausted,

    #[error("peer socket path is not an owned socket")]
    SocketNotOwned,

    #[error("peer socket path changed during its lifetime")]
    SocketReplaced,

    #[error("frame is empty or exceeds the configured limit")]
    FrameSize,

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

    #[error("{0} is unavailable after a panic")]
    Poisoned(&'static str),

    #[error("peer byte accounting failed: {0}")]
    Accounting(&'static str),

    #[error("peer task stopped")]
    Task(#[from] tokio::task::JoinError),

    #[error("peer listener")]
    Listen(#[from] libp2p::TransportError<std::io::Error>),

    #[error("peer transport security")]
    Noise(#[from] libp2p::noise::Error),

    #[error("gossip configuration")]
    Gossip(#[from] libp2p::gossipsub::ConfigBuilderError),

    #[error("{0}")]
    Identity(&'static str),

    #[error("peer key encoding")]
    Key(#[from] libp2p::identity::DecodingError),

    #[error("peer signature")]
    Signing(#[from] libp2p::identity::SigningError),

    #[error("invalid local message")]
    Message(#[from] serde_json::Error),

    #[error(transparent)]
    Io(#[from] std::io::Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<rustix::io::Errno> for Error {
    fn from(error: rustix::io::Errno) -> Self {
        Self::Io(error.into())
    }
}
