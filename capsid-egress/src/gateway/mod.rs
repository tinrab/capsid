mod broker;
mod credit;
mod request;
mod server;

use std::{future::Future, io, path::PathBuf, time::Duration};

use capsid_client::Error as ClientError;
use capsid_host::secret::Value;
use capsid_model::{EgressPolicy, RequestId, Runtime};
use capsid_protocol::{boot::CONTAINER_PROXY, network::PROXY_ADDRESS};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

pub(crate) use credit::Metered;
pub use server::{Listeners, serve, serve_public};

use crate::{
    error::{Error, Result},
    grants::{Action, Handle, Response},
};

pub const AUTHORITY_TIMEOUT: Duration = Duration::from_secs(3);

pub const CONTAINER_PROXY_ADDRESS: &str = CONTAINER_PROXY;

pub const MEMORY_MIB: u64 = 256;

const MAX_AUTHORITY_WINDOW: Duration = Duration::from_secs(60 * 60);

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
pub fn authority_error(error: Error) -> Error {
    let unreachable = matches!(&error, Error::Io(error) | Error::Client(ClientError::Io(error)) if matches!(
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Context {
    pub api_socket: PathBuf,

    pub handle: Handle,
}

pub struct Authorized {
    pub sent_at: Instant,

    pub response: Response,
}

impl Authorized {
    pub fn deadline(&self, deadline_ms: i64) -> Result<Instant> {
        let remaining = deadline_ms
            .checked_sub(self.response.now_ms)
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

#[cfg(test)]
mod tests;
