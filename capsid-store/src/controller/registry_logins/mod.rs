use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{Keyring, Value};
use capsid_model::{
    ProjectId, Valid,
    registry::{MAX_REGISTRY_LOGINS, RegistryLogin},
};
use rusqlite::{Connection, Row, params};

use crate::{
    controller::{ControllerStore, projects::quota, secrets},
    scope::{Scope, in_scope},
};

const PUT_REGISTRY_LOGIN: &str = "
    INSERT INTO registry_logins (project, registry, username, secret) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(project, registry) DO UPDATE SET username = excluded.username, secret = excluded.secret";

const DELETE_REGISTRY_LOGIN: &str = "
    DELETE FROM registry_logins WHERE project = ?1 AND registry = ?2
    RETURNING registry, username, secret";

const COUNT_REGISTRY_LOGINS: &str = "SELECT COUNT(*) FROM registry_logins WHERE project = ?1";

const LIST_REGISTRY_LOGINS: &str = concat!(
    "
    SELECT registry, username, secret FROM registry_logins
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY registry"
);

const GET_REGISTRY_LOGIN: &str = "
    SELECT registry, username, secret FROM registry_logins
    WHERE project = ?1 AND registry = ?2";

fn read_login(row: &Row<'_>) -> rusqlite::Result<RegistryLogin> {
    Ok(RegistryLogin {
        registry: row.get(0)?,
        username: row.get(1)?,
        secret: row.get(2)?,
    })
}

fn get_login(
    connection: &Connection,
    project: ProjectId,
    registry: &str,
) -> Result<Option<RegistryLogin>> {
    records::row(
        connection,
        GET_REGISTRY_LOGIN,
        params![project, registry],
        read_login,
    )
}

impl ControllerStore {
    pub fn put_registry_login(&mut self, login: &Valid<RegistryLogin>) -> Result<()> {
        let project = self.project();
        let tx = self.connection.write()?;
        if secrets::get(&tx, project, login.secret.as_str())?.is_none() {
            return Err(StoreError::conflict(format!(
                "secret {} does not exist",
                login.secret
            )));
        }

        if get_login(&tx, project, &login.registry)?.is_none() {
            quota::admit_counted(
                &tx,
                self.home,
                project,
                COUNT_REGISTRY_LOGINS,
                MAX_REGISTRY_LOGINS,
                "registry logins",
            )?;
        }

        records::execute(
            &tx,
            PUT_REGISTRY_LOGIN,
            params![project, login.registry, login.username, login.secret],
        )?;
        tx.commit()
    }

    pub fn remove_registry_login(&mut self, registry: &str) -> Result<RegistryLogin> {
        let project = self.project();
        let tx = self.connection.write()?;
        let removed = records::row(
            &tx,
            DELETE_REGISTRY_LOGIN,
            params![project, registry],
            read_login,
        )?
        .ok_or_else(|| StoreError::missing(Resource::RegistryLogin, registry.to_owned()))?;
        tx.commit()?;
        Ok(removed)
    }

    pub fn list_registry_logins(&self) -> Result<Vec<RegistryLogin>> {
        records::rows(
            &self.connection,
            LIST_REGISTRY_LOGINS,
            [self.scope.glob()],
            read_login,
        )
    }

    pub fn resolve_registry_login(
        &self,
        keyring: &Keyring,
        project: ProjectId,
        registry: &str,
    ) -> Result<Option<(String, Value)>> {
        let Some(login) = get_login(&self.connection, project, registry)? else {
            return Ok(None);
        };
        let reference = secrets::get(&self.connection, project, login.secret.as_str())?
            .ok_or_else(|| StoreError::conflict(format!("secret {} does not exist", login.secret)))?
            .reference;
        Ok(Some((
            login.username,
            self.resolve_secret(keyring, Scope::Project(project), reference)?,
        )))
    }
}

#[cfg(test)]
mod tests;
