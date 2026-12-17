use capsid_database::{Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey, Value};
use capsid_identity::ssh;
use capsid_model::{
    ca::{Authority, Kind},
    time::UnixMillis,
};
use rusqlite::{OptionalExtension as _, params};
use uuid::Uuid;

use crate::controller::ControllerStore;

const HOST_KEY: &str = "SELECT key, public_key, envelope FROM ssh_host_key WHERE id = 1";

const PUT_HOST_KEY: &str =
    "INSERT INTO ssh_host_key (id, key, public_key, envelope) VALUES (1, ?1, ?2, ?3)";

const AUTHORITIES: &str = "SELECT record FROM authorities ORDER BY id";

const HOST_KEY_COMMENT: &str = "capsid-ssh-gateway";

// The SSH gateway's host key: its public key as an `authorized_keys` line,
// and the private key in PKCS#8.
pub struct HostKey {
    pub public_key: String,

    pub key: Value,
}

// The algorithm and key of an OpenSSH public key line, without its comment.
fn key_of(line: &str) -> Option<(&str, &str)> {
    let mut fields = line.split_whitespace();
    Some((fields.next()?, fields.next()?))
}

impl ControllerStore {
    // Makes the cluster's SSH host key when it has none; true when it did.
    pub fn ensure_ssh_host_key(&mut self, root: &SealingKey) -> Result<bool> {
        let authority = self.authority_epoch()?.uuid();
        let tx = self.connection.write()?;
        if records::exists(&tx, "SELECT EXISTS(SELECT 1 FROM ssh_host_key)", [])? {
            return Ok(false);
        }

        let made = ssh::generate_root(HOST_KEY_COMMENT)?;
        let id = Uuid::new_v4();
        let envelope = root.seal(Context::ssh_host_key(authority, id)?, &made.key)?;
        records::execute(
            &tx,
            PUT_HOST_KEY,
            params![id.to_string(), made.public_key.trim_end(), envelope],
        )?;
        tx.commit()?;
        Ok(true)
    }

    pub fn ssh_host_public_key(&self) -> Result<Option<String>> {
        Ok(self
            .connection
            .prepare_cached(HOST_KEY)?
            .query_row([], |row| row.get::<_, String>(1))
            .optional()?)
    }

    // `None` until the leader has made it.
    pub fn ssh_host_key(&self, keyring: &Keyring) -> Result<Option<HostKey>> {
        let stored = self
            .connection
            .prepare_cached(HOST_KEY)?
            .query_row([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                ))
            })
            .optional()?;
        let Some((id, public_key, envelope)) = stored else {
            return Ok(None);
        };
        let id: Uuid = id.parse().map_err(|error| {
            StoreError::corrupt("the SSH host key's ID is not a UUID").with_source(error)
        })?;
        let authority = self.authority_epoch()?.uuid();
        let key = keyring
            .root()?
            .open(Context::ssh_host_key(authority, id)?, &envelope)
            .map_err(|error| {
                StoreError::corrupt("the stored SSH host key is corrupt").with_source(error)
            })?;
        Ok(Some(HostKey { public_key, key }))
    }

    // The SSH authority, in any project, of which a root still trusted at
    // `now` has `signing_key`, an OpenSSH public key line.
    pub fn find_ssh_authority(
        &self,
        signing_key: &str,
        now: UnixMillis,
    ) -> Result<Option<Authority>> {
        let Some(wanted) = key_of(signing_key) else {
            return Ok(None);
        };
        let authorities: Vec<Authority> = records::list(&self.connection, AUTHORITIES, [])?;
        Ok(authorities.into_iter().find(|authority| {
            authority.kind == Kind::Ssh
                && authority
                    .trusted_roots(now)
                    .any(|root| key_of(&root.certificate) == Some(wanted))
        }))
    }
}

#[cfg(test)]
mod tests;
