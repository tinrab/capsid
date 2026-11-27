use std::path::PathBuf;

use cell_model::{RequestId, api::route};
use tokio::time::Instant;

use crate::{
    client::Client,
    egress::{
        gateway::{AUTHORITY_TIMEOUT, Authority, Authorized, authority_error},
        grants::{Action, CredentialRequest, Handle, Reply, Request, Response},
    },
    error::{Error, Result},
    secrets::Value,
    versions,
};

// The gateway's accounting authority, reached through the worker API socket.
pub(crate) struct LocalAuthority {
    client: Client,
    handle: Handle,
}

impl LocalAuthority {
    pub(crate) fn new(socket: PathBuf, handle: Handle) -> Self {
        Self {
            client: Client::new(socket),
            handle,
        }
    }
}

impl Authority for LocalAuthority {
    async fn credential(&self, operation: RequestId) -> Result<Value> {
        self.client
            .egress_credential(&CredentialRequest {
                version: versions::CLUSTER_PROTOCOL,
                handle: self.handle.clone(),
                operation,
            })
            .await
            .map_err(authority_error)
    }

    async fn request(&self, action: Action) -> Result<Authorized> {
        let sent_at = Instant::now();
        let response: Response = tokio::time::timeout(
            AUTHORITY_TIMEOUT,
            self.client.post(
                route::EGRESS_LOCAL,
                &Request {
                    handle: self.handle.clone(),
                    action,
                },
            ),
        )
        .await
        .map_err(|_| Error::timed_out("gateway accounting authority unavailable"))?
        .map_err(authority_error)?;
        let valid = match &response.reply {
            Reply::Grant(grant) => {
                grant.id == self.handle.grant && grant.scope == self.handle.scope
            }
            Reply::Snapshot(snapshot) => {
                snapshot.grant.id == self.handle.grant && snapshot.grant.scope == self.handle.scope
            }
            Reply::Reservation(reservation) => reservation.grant == self.handle.grant,
        };
        if !valid || response.now_ms < 0 {
            return Err(Error::denied("gateway authority binding mismatch"));
        }
        Ok(Authorized { sent_at, response })
    }
}
