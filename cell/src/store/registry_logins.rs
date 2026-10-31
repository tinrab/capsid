//! Registry logins: an account name and the managed secret holding its password.

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::{ControllerStore, StoreError};
use crate::secrets::{HostKey, Value};

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS registry_logins (
            registry TEXT PRIMARY KEY, username TEXT NOT NULL, secret TEXT NOT NULL
         );",
    )?;
    Ok(())
}

/// How Cell authenticates to one registry. The password stays in a managed secret.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistryLogin {
    /// Normalized registry host, such as `docker.io` or `ghcr.io`.
    pub registry: String,
    /// Registry account name.
    pub username: String,
    /// Name of the managed secret holding the password or access token.
    pub secret: String,
}

impl ControllerStore {
    /// Record or replace a registry login. Its secret must already exist.
    pub fn put_registry_login(&mut self, login: &RegistryLogin) -> Result<(), StoreError> {
        if login.username.is_empty()
            || login.username.len() > 256
            || login.username.contains([':', '\0', '\n'])
        {
            return Err(StoreError::Conflict("invalid registry username".into()));
        }
        if self.secret(&login.secret)?.is_none() {
            return Err(StoreError::Conflict(format!(
                "secret {} does not exist",
                login.secret
            )));
        }
        let tx = self.connection.transaction()?;
        tx.execute(
            "INSERT INTO registry_logins(registry,username,secret) VALUES(?1,?2,?3)
            ON CONFLICT(registry) DO UPDATE SET username=excluded.username,
            secret=excluded.secret",
            params![login.registry, login.username, login.secret],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Forget a registry login, reporting whether one existed.
    pub fn remove_registry_login(&mut self, registry: &str) -> Result<bool, StoreError> {
        let tx = self.connection.transaction()?;
        let removed = tx.execute("DELETE FROM registry_logins WHERE registry=?1", [registry])?;
        tx.commit()?;
        Ok(removed > 0)
    }

    /// Every registry login, without secret values.
    pub fn registry_logins(&self) -> Result<Vec<RegistryLogin>, StoreError> {
        let mut statement = self
            .connection
            .prepare("SELECT registry,username,secret FROM registry_logins ORDER BY registry")?;
        let rows = statement.query_map([], |row| {
            Ok(RegistryLogin {
                registry: row.get(0)?,
                username: row.get(1)?,
                secret: row.get(2)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// The account and current password for a registry, if Cell has a login.
    pub fn resolve_registry_login(
        &self,
        key: &HostKey,
        registry: &str,
    ) -> Result<Option<(String, Value)>, StoreError> {
        let login = self
            .connection
            .query_row(
                "SELECT username,secret FROM registry_logins WHERE registry=?1",
                [registry],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?;
        let Some((username, secret)) = login else {
            return Ok(None);
        };
        let reference = self
            .secret(&secret)?
            .ok_or_else(|| StoreError::Conflict(format!("secret {secret} does not exist")))?
            .reference;
        Ok(Some((username, self.resolve_secret(key, reference)?)))
    }
}
