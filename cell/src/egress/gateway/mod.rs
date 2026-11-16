mod broker;
mod credit;
mod request;
mod server;

use std::{future::Future, io, path::PathBuf, time::Duration};

pub use credit::Metered;
pub use server::{Listeners, serve, serve_public};
use tokio::time::Instant;

use super::grants::{Action, Handle, Reply, Response};
use crate::{
    client::Client,
    domain::{EgressPolicy, RequestId, Runtime},
    error::{Error, Result},
    secrets::Value,
    versions,
};

pub const AUTHORITY_TIMEOUT: Duration = Duration::from_secs(3);

pub const PROXY_ADDRESS: &str = "172.30.0.1:3128";

pub const CONTAINER_PROXY_ADDRESS: &str = cell_protocol::boot::CONTAINER_PROXY;

pub fn proxy_address(runtime: Runtime) -> &'static str {
    match runtime {
        Runtime::Firecracker => PROXY_ADDRESS,
        Runtime::Docker => CONTAINER_PROXY_ADDRESS,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Proxied {
    Nothing,

    Everything,

    Brokers,
}

pub fn proxied(runtime: Runtime, egress: EgressPolicy) -> Proxied {
    match (egress, runtime) {
        (EgressPolicy::Restricted(_), _) | (EgressPolicy::Public, Runtime::Docker) => {
            Proxied::Everything
        }
        (EgressPolicy::Brokered(_), _) => Proxied::Brokers,
        (EgressPolicy::None, _) | (EgressPolicy::Public, Runtime::Firecracker) => Proxied::Nothing,
    }
}

// A lost connection to the authority is a busy authority, not a denial.
pub(crate) fn authority_error(error: Error) -> Error {
    let unreachable = matches!(&error, Error::Io(error) if matches!(
        error.kind(),
        io::ErrorKind::NotFound
            | io::ErrorKind::NotConnected
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof
    ));
    if unreachable {
        return Error::busy("gateway accounting authority unavailable").with_source(error);
    }
    error
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Context {
    pub api_socket: PathBuf,

    pub handle: Handle,
}

pub const MEMORY_MIB: u64 = 256;

const MAX_AUTHORITY_WINDOW: Duration = Duration::from_secs(60 * 60);

pub struct Authorized {
    pub sent_at: Instant,

    pub response: Response,
}

impl Authorized {
    pub fn deadline(&self, deadline_millis: i64) -> Result<Instant> {
        let remaining = deadline_millis
            .checked_sub(self.response.now_millis)
            .and_then(|value| u64::try_from(value).ok())
            .map(Duration::from_millis)
            .filter(|remaining| *remaining <= MAX_AUTHORITY_WINDOW)
            .ok_or_else(|| Error::denied("invalid or expired gateway authority"))?;
        let deadline = self
            .sent_at
            .checked_add(remaining)
            .ok_or_else(|| Error::internal("gateway deadline overflow"))?;
        if Instant::now() >= deadline {
            return Err(Error::denied("gateway authority expired in transit"));
        }
        Ok(deadline)
    }
}

pub trait Authority: Send + Sync + 'static {
    fn request(&self, action: Action) -> impl Future<Output = Result<Authorized>> + Send;

    fn credential(&self, _operation: RequestId) -> impl Future<Output = Result<Value>> + Send {
        async {
            Err(Error::unsupported(
                "broker credential authority unavailable",
            ))
        }
    }
}

pub struct LocalAuthority {
    client: Client,
    handle: Handle,
}

impl LocalAuthority {
    pub fn new(socket: PathBuf, handle: Handle) -> Self {
        Self {
            client: Client::new(socket),
            handle,
        }
    }
}

impl Authority for LocalAuthority {
    async fn credential(&self, operation: RequestId) -> Result<Value> {
        self.client
            .egress_credential(&super::grants::CredentialRequest {
                version: versions::CLUSTER,
                handle: self.handle.clone(),
                operation,
            })
            .await
            .map_err(|error| authority_error(error.into()))
    }

    async fn request(&self, action: Action) -> Result<Authorized> {
        let sent_at = Instant::now();
        let response: Response = tokio::time::timeout(
            AUTHORITY_TIMEOUT,
            self.client.post(
                "/v1/egress/local",
                &super::grants::Request {
                    handle: self.handle.clone(),
                    action,
                },
            ),
        )
        .await
        .map_err(|_| Error::timed_out("gateway accounting authority unavailable"))?
        .map_err(|error| authority_error(error.into()))?;
        let valid = match &response.reply {
            Reply::Grant(grant) => {
                grant.id == self.handle.grant && grant.scope == self.handle.scope
            }
            Reply::Snapshot(snapshot) => {
                snapshot.grant.id == self.handle.grant && snapshot.grant.scope == self.handle.scope
            }
            Reply::Reservation(reservation) => reservation.grant == self.handle.grant,
        };
        if !valid || response.now_millis < 0 {
            return Err(Error::denied("gateway authority binding mismatch"));
        }
        Ok(Authorized { sent_at, response })
    }
}

#[cfg(test)]
mod tests;
