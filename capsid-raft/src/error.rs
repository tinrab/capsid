use std::io;

use openraft::{
    BasicNode, ConfigError, StorageError, StorageIOError,
    error::{
        ChangeMembershipError, CheckIsLeaderError, ClientWriteError, Fatal, InitializeError,
        RaftError,
    },
    metrics::WaitError,
};

use crate::MemberId;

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
    Membership(#[source] Box<ChangeMembershipError<MemberId>>),

    #[error("group cannot be initialized")]
    Initialize(#[source] Box<InitializeError<MemberId, BasicNode>>),

    #[error("raft stopped")]
    Fatal(#[source] Box<Fatal<MemberId>>),

    #[error("invalid raft configuration")]
    Config(#[source] Box<ConfigError>),

    #[error("raft storage")]
    Storage(#[source] Box<StorageError<MemberId>>),

    #[error("raft database")]
    Sqlite(#[from] rusqlite::Error),

    #[error("raft record")]
    Json(#[from] serde_json::Error),

    #[error("raft storage I/O")]
    Io(#[from] io::Error),

    #[error("invalid snapshot: {0}")]
    InvalidSnapshot(&'static str),

    #[error("a restore writes only new files; {0} exists")]
    Exists(std::path::PathBuf),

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

impl From<Fatal<MemberId>> for Error {
    fn from(error: Fatal<MemberId>) -> Self {
        Self::Fatal(Box::new(error))
    }
}

impl From<StorageError<MemberId>> for Error {
    fn from(error: StorageError<MemberId>) -> Self {
        Self::Storage(Box::new(error))
    }
}

impl From<RaftError<MemberId, InitializeError<MemberId, BasicNode>>> for Error {
    fn from(error: RaftError<MemberId, InitializeError<MemberId, BasicNode>>) -> Self {
        match error {
            RaftError::APIError(error) => Self::Initialize(Box::new(error)),
            RaftError::Fatal(error) => error.into(),
        }
    }
}

impl From<RaftError<MemberId, ClientWriteError<MemberId, BasicNode>>> for Error {
    fn from(error: RaftError<MemberId, ClientWriteError<MemberId, BasicNode>>) -> Self {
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

impl From<RaftError<MemberId, CheckIsLeaderError<MemberId, BasicNode>>> for Error {
    fn from(error: RaftError<MemberId, CheckIsLeaderError<MemberId, BasicNode>>) -> Self {
        match error {
            RaftError::APIError(CheckIsLeaderError::ForwardToLeader(forward)) => Self::NotLeader {
                leader: forward.leader_node.map(|node| node.addr),
            },
            RaftError::APIError(CheckIsLeaderError::QuorumNotEnough(_)) => Self::NoQuorum,
            RaftError::Fatal(error) => error.into(),
        }
    }
}

impl From<Error> for StorageError<MemberId> {
    fn from(error: Error) -> Self {
        match error {
            Error::Storage(error) => *error,
            error => StorageIOError::write(&error).into(),
        }
    }
}

pub(crate) fn storage(error: impl Into<Error>) -> StorageError<MemberId> {
    error.into().into()
}
