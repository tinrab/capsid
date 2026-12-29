mod call;
mod client;
mod conversion;
mod credential;
mod error;
mod exchange;
mod files;
pub mod forward;
mod https;
mod ledger;
mod peer_data;
mod query;
mod sign_in;
pub mod ssh;

use std::{future::Future, num::NonZeroU16, pin::Pin};

use capsid_model::{InstanceId, api::CopyRequest};
use capsid_protocol::copy::Receipt;
use tokio::io::{AsyncRead, AsyncWrite};

pub use crate::{
    client::{Client, LeaderNotice},
    error::{Error, Result},
    https::{Credentials, Server, SignIn},
    ledger::Snapshot as LedgerSnapshot,
    query::Query,
};

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

pub type Attachment = Box<dyn Stream>;

pub type Handoff<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

// Opens a connection to an API that this process serves itself, as the
// daemon does for the MCP tools a person calls over HTTP.
pub trait Connect: Send + Sync {
    fn connect(&self) -> Handoff<'_, Attachment>;
}

pub enum DelegatedCopy {
    Stream(Attachment),

    Complete(Receipt),
}

// Completes an operation the daemon handed to a peer worker. Only a client
// with a delegate asks the daemon for such a reply; the others are proxied.
pub trait Delegate: Send + Sync {
    fn control<'a>(&'a self, client: &'a Client, delegation: &'a [u8]) -> Handoff<'a, Vec<u8>>;

    fn attach<'a>(&'a self, client: &'a Client, delegation: &'a [u8]) -> Handoff<'a, Attachment>;

    fn tcp<'a>(
        &'a self,
        client: &'a Client,
        delegation: &'a [u8],
        instance: InstanceId,
        port: NonZeroU16,
    ) -> Handoff<'a, Attachment>;

    fn copy<'a>(
        &'a self,
        client: &'a Client,
        delegation: &'a [u8],
        request: &'a CopyRequest,
    ) -> Handoff<'a, DelegatedCopy>;
}

// The daemon's API socket when a host runs it as a system service.
pub const DEFAULT_SOCKET: &str = "/run/capsid/api.sock";

#[cfg(test)]
mod tests;
