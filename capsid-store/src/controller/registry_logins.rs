use capsid_host::secret::{HostKey, Value};
use capsid_model::{ProjectId, SECRET_NAME, api::RegistryLogin};
use rusqlite::{OptionalExtension, params};

use crate::controller::{ControllerStore, StoreError, secrets::metadata};

const PUT_LOGIN: &str = "
    INSERT INTO registry_logins (registry, username, secret, project) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(project, registry) DO UPDATE SET username = excluded.username, secret = excluded.secret";

impl ControllerStore {
    pub fn put_registry_login(&mut self, login: &RegistryLogin) -> Result<(), StoreError> {
        if login.username.is_empty()
            || login.username.len() > 256
            || login.username.contains([':', '\0', '\n'])
        {
            return Err(StoreError::invalid("invalid registry username"));
        }

        if self.get_secret(&login.secret)?.is_none() {
            return Err(StoreError::conflict(format!(
                "secret {} does not exist",
                login.secret
            )));
        }

        let project = self.project();
        let tx = self.connection.write()?;
        tx.execute(
            PUT_LOGIN,
            params![login.registry, login.username, login.secret, project],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn remove_registry_login(&mut self, registry: &str) -> Result<bool, StoreError> {
        let project = self.project();
        let tx = self.connection.write()?;
        let removed = tx.execute(
            "DELETE FROM registry_logins WHERE registry = ?1 AND project = ?2",
            params![registry, project],
        )?;
        tx.commit()?;
        Ok(removed > 0)
    }

    pub fn list_registry_logins(&self) -> Result<Vec<RegistryLogin>, StoreError> {
        let mut statement = self.connection.prepare(
            "SELECT registry, username, secret FROM registry_logins
                 WHERE ?1 IS NULL OR project = ?1 ORDER BY registry",
        )?;
        let rows = statement.query_map([self.scope], |row| {
            Ok(RegistryLogin {
                registry: row.get(0)?,
                username: row.get(1)?,
                secret: row.get(2)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn resolve_registry_login(
        &self,
        key: &HostKey,
        project: ProjectId,
        registry: &str,
    ) -> Result<Option<(String, Value)>, StoreError> {
        let login = self
            .connection
            .query_row(
                "SELECT username, secret FROM registry_logins WHERE registry = ?1 AND project = ?2",
                params![registry, project],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?;
        let Some((username, secret)) = login else {
            return Ok(None);
        };
        SECRET_NAME.validate(&secret)?;
        let reference = metadata(&self.connection, project, &secret)?
            .ok_or_else(|| StoreError::conflict(format!("secret {secret} does not exist")))?
            .reference;
        Ok(Some((
            username,
            self.resolve_secret(key, Some(project), reference)?,
        )))
    }
}
