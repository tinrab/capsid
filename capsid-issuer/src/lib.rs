mod postgres;

use thiserror::Error as ThisError;

pub use self::postgres::{Admin, Operation, execute};

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, ThisError)]
pub enum Error {
    #[error("{0}")]
    Invalid(&'static str),

    #[error("could not connect to the database")]
    Connect(#[source] std::io::Error),

    #[error("the database refused the request")]
    Postgres(#[source] tokio_postgres::Error),
}
