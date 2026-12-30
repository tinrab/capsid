// The authority under which egress gateways stand for hosts with a secret.

use capsid_database::{Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey};
use capsid_identity::gateway_ca;
use capsid_model::{egress::host::Hostname, time::UnixMillis};
use rusqlite::{Connection, params};
use uuid::Uuid;

use crate::controller::ControllerStore;

const CERTIFICATE: &str = "SELECT certificate FROM gateway_authority";

const KEY: &str = "SELECT key, certificate, envelope FROM gateway_authority";

const INSERT: &str = "
    INSERT INTO gateway_authority (id, key, certificate, envelope) VALUES (1, ?1, ?2, ?3)";

// `None` until the leader has made it, which takes a keyring.
pub(crate) fn certificate(connection: &Connection) -> Result<Option<String>> {
    records::value(connection, CERTIFICATE, [])
}

impl ControllerStore {
    // True when it made the authority.
    pub fn ensure_gateway_authority(&mut self, root: &SealingKey, now: UnixMillis) -> Result<bool> {
        if certificate(&self.connection)?.is_some() {
            return Ok(false);
        }

        let authority = gateway_ca::generate_root(now)?;
        let id = Uuid::new_v4();
        let context = Context::gateway_authority_key(self.authority_epoch(), id)?;
        let envelope = root.seal(context, &authority.key)?;
        let tx = self.connection.write()?;
        records::execute(
            &tx,
            INSERT,
            params![id.to_string(), authority.certificate, envelope],
        )?;
        tx.commit()?;
        Ok(true)
    }

    pub fn gateway_certificate(&self) -> Result<Option<String>> {
        certificate(&self.connection)
    }

    // The leaf that `request` asks for, for `host`, with the authority below it.
    pub(crate) fn sign_gateway_leaf(
        &self,
        keyring: &Keyring,
        host: &Hostname,
        request: &str,
        now: UnixMillis,
    ) -> Result<String> {
        let (id, certificate, envelope) = records::row(&self.connection, KEY, [], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Vec<u8>>(2)?,
            ))
        })?
        .ok_or_else(|| {
            StoreError::busy("the leader has not made the egress gateways' authority yet")
        })?;
        let id: Uuid = id.parse().map_err(|error| {
            StoreError::corrupt("the gateway authority's key ID is not a UUID").with_source(error)
        })?;
        let key = keyring
            .root()?
            .open(
                Context::gateway_authority_key(self.authority_epoch(), id)?,
                &envelope,
            )
            .map_err(|error| {
                StoreError::corrupt("the gateway authority's stored key is corrupt")
                    .with_source(error)
            })?;
        Ok(gateway_ca::sign(
            &certificate,
            key.expose(),
            host.as_str(),
            request,
            now,
        )?)
    }
}
