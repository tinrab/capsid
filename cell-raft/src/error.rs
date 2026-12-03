use std::io;

use openraft::{
    BasicNode, ConfigError, StorageError, StorageIOError,
    error::{
        ChangeMembershipError, CheckIsLeaderError, ClientWriteError, Fatal, InitializeError,
        RaftError,
    },
    metrics::WaitError,
};

use crate::NodeId;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("this member is not the leader")]
    NotLeader { leader: Option<String> },

    #[error("no leader is known")]
    NoLeader,

    #[error("the leader cannot reach a quorum")]
    NoQuorum,

    #[error("raft stopped while waiting to apply")]
    Wait(#[source] WaitError),

    #[error("membership change was refused")]
    Membership(#[source] Box<ChangeMembershipError<NodeId>>),

    #[error("group cannot be initialized")]
    Initialize(#[source] Box<InitializeError<NodeId, BasicNode>>),

    #[error("raft stopped")]
    Fatal(#[source] Box<Fatal<NodeId>>),

    #[error("invalid raft configuration")]
    Config(#[source] Box<ConfigError>),

    #[error("raft storage")]
    Storage(#[source] Box<StorageError<NodeId>>),

    #[error("raft database")]
    Sqlite(#[from] rusqlite::Error),

    #[error("raft record")]
    Json(#[from] serde_json::Error),

    #[error("raft storage I/O")]
    Io(#[from] io::Error),

    #[error("invalid snapshot: {0}")]
    InvalidSnapshot(&'static str),

    #[error("snapshot lacks database {0}")]
    MissingDatabase(String),

    #[error("a database store needs at least one database")]
    NoDatabases,

    #[error("raft peer returned a mismatched response")]
    MismatchedResponse,
}

impl From<ConfigError> for Error {
    fn from(error: ConfigError) -> Self {
        Self::Config(Box::new(error))
    }
}

impl From<Fatal<NodeId>> for Error {
    fn from(error: Fatal<NodeId>) -> Self {
        Self::Fatal(Box::new(error))
    }
}

impl From<StorageError<NodeId>> for Error {
    fn from(error: StorageError<NodeId>) -> Self {
        Self::Storage(Box::new(error))
    }
}

impl From<RaftError<NodeId, InitializeError<NodeId, BasicNode>>> for Error {
    fn from(error: RaftError<NodeId, InitializeError<NodeId, BasicNode>>) -> Self {
        match error {
            RaftError::APIError(error) => Self::Initialize(Box::new(error)),
            RaftError::Fatal(error) => error.into(),
        }
    }
}

impl From<RaftError<NodeId, ClientWriteError<NodeId, BasicNode>>> for Error {
    fn from(error: RaftError<NodeId, ClientWriteError<NodeId, BasicNode>>) -> Self {
        match error {
            RaftError::APIError(ClientWriteError::ForwardToLeader(forward)) => Self::NotLeader {
                leader: forward.leader_node.map(|node| node.addr),
            },
            RaftError::APIError(ClientWriteError::ChangeMembershipError(error)) => {
                Self::Membership(Box::new(error))
            }
            RaftError::Fatal(error) => error.into(),
        }
    }
}

impl From<RaftError<NodeId, CheckIsLeaderError<NodeId, BasicNode>>> for Error {
    fn from(error: RaftError<NodeId, CheckIsLeaderError<NodeId, BasicNode>>) -> Self {
        match error {
            RaftError::APIError(CheckIsLeaderError::ForwardToLeader(forward)) => Self::NotLeader {
                leader: forward.leader_node.map(|node| node.addr),
            },
            RaftError::APIError(CheckIsLeaderError::QuorumNotEnough(_)) => Self::NoQuorum,
            RaftError::Fatal(error) => error.into(),
        }
    }
}

impl From<Error> for StorageError<NodeId> {
    fn from(error: Error) -> Self {
        match error {
            Error::Storage(error) => *error,
            error => StorageIOError::write(&error).into(),
        }
    }
}

pub(crate) fn storage(error: impl Into<Error>) -> StorageError<NodeId> {
    error.into().into()
}
