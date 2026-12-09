use capsid_database::{Result, StoreError, records};
use capsid_host::secret::{Keyring, Value};
use capsid_model::{ProjectId, SECRET_NAME, api::RegistryLogin};
use rusqlite::{OptionalExtension, params};

use crate::{
    controller::{ControllerStore, secrets::metadata},
    scope::{Scope, in_scope},
};

const PUT_LOGIN: &str = "
    INSERT INTO registry_logins (registry, username, secret, project) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(project, registry) DO UPDATE SET username = excluded.username, secret = excluded.secret";

const DELETE_REGISTRY_LOGIN: &str =
    "DELETE FROM registry_logins WHERE registry = ?1 AND project = ?2";

const LIST_REGISTRY_LOGINS: &str = concat!(
    "SELECT registry, username, secret FROM registry_logins
                 WHERE ",
    in_scope!("?1"),
    "
                 ORDER BY registry"
);

const REGISTRY_LOGIN_BY_REGISTRY: &str =
    "SELECT username, secret FROM registry_logins WHERE registry = ?1 AND project = ?2";

impl ControllerStore {
    pub fn put_registry_login(&mut self, login: &RegistryLogin) -> Result<()> {
        let project = self.project();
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

        let tx = self.connection.write()?;
        records::execute(
            &tx,
            PUT_LOGIN,
            params![login.registry, login.username, login.secret, project],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn remove_registry_login(&mut self, registry: &str) -> Result<bool> {
        let project = self.project();
        let tx = self.connection.write()?;
        let removed = records::execute(&tx, DELETE_REGISTRY_LOGIN, params![registry, project])?;
        tx.commit()?;
        Ok(removed > 0)
    }

    pub fn list_registry_logins(&self) -> Result<Vec<RegistryLogin>> {
        let mut statement = self.connection.prepare(LIST_REGISTRY_LOGINS)?;
        let rows = statement.query_map([self.scope.glob()], |row| {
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
        keyring: &Keyring,
        project: ProjectId,
        registry: &str,
    ) -> Result<Option<(String, Value)>> {
        let login = self
            .connection
            .query_row(
                REGISTRY_LOGIN_BY_REGISTRY,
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
            self.resolve_secret(keyring, Scope::Project(project), reference)?,
        )))
    }
}
