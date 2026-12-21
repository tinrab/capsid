use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, Value};
use capsid_model::{
    OidcId, ProjectId,
    oidc::{MAX_PROVIDERS, Provider, ProviderUpdate},
};
use rusqlite::{Connection, params};
use uuid::Uuid;

use crate::{
    controller::{ControllerStore, access, sessions},
    scope::in_scope,
};

// A provider of a project, or of the cluster when the project is null.
const BY_TARGET: &str = "
    SELECT record FROM oidc_providers
    WHERE project IS ?1 AND (id = ?2 OR name = ?2)";

const LIST: &str = concat!(
    "
    SELECT record FROM oidc_providers
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY name, id"
);

const COUNT: &str = "SELECT COUNT(*) FROM oidc_providers WHERE project IS ?1";

const NAME_TAKEN: &str =
    "SELECT EXISTS(SELECT 1 FROM oidc_providers WHERE project IS ?1 AND name = ?2)";

const PUT: &str = "
    INSERT INTO oidc_providers (id, project, name, record) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const PUT_SECRET: &str = "UPDATE oidc_providers SET secret = ?2 WHERE id = ?1";

const SECRET: &str = "SELECT secret FROM oidc_providers WHERE id = ?1";

const REMOVE: &str = "DELETE FROM oidc_providers WHERE id = ?1";

const OF_PROJECT: &str = "SELECT id FROM oidc_providers WHERE project = ?1";

// The cluster's providers that take sign-in in a browser, then a project's.
const BROWSER: &str = "
    SELECT record FROM oidc_providers
    WHERE (project IS NULL OR project IS ?1) AND json_extract(record, '$.browser') = 1
    ORDER BY project IS NOT NULL, name";

pub(crate) fn by_target(
    connection: &Connection,
    owner: Option<ProjectId>,
    target: &str,
) -> Result<Provider> {
    records::get(connection, BY_TARGET, params![owner, target])?
        .ok_or_else(|| StoreError::missing(Resource::OidcProvider, target))
}

// A provider that people of `project` are named through: the project's own,
// or the cluster's.
pub(crate) fn for_subject(
    connection: &Connection,
    project: Option<ProjectId>,
    name: &str,
) -> Result<Provider> {
    if let Some(project) = project
        && let Some(provider) = records::get(connection, BY_TARGET, params![project, name])?
    {
        return Ok(provider);
    }
    by_target(connection, None, name)
}

fn put(connection: &Connection, provider: &Provider) -> Result<()> {
    records::execute(
        connection,
        PUT,
        params![
            provider.id,
            provider.project,
            provider.name,
            records::encode(provider)?
        ],
    )?;
    Ok(())
}

fn seal(
    connection: &Connection,
    keyring: &Keyring,
    epoch: Uuid,
    provider: OidcId,
    secret: &str,
) -> Result<()> {
    let context = Context::oidc_client_secret(epoch, provider.as_uuid())?;
    let envelope = keyring.root()?.seal(context, secret.as_bytes())?;
    records::execute(connection, PUT_SECRET, params![provider, envelope])?;
    Ok(())
}

// Removes what belongs to a provider: its grants, its sessions, and itself.
fn remove(connection: &Connection, provider: OidcId) -> Result<()> {
    access::remove_oidc_provider(connection, provider)?;
    sessions::remove_provider(connection, provider)?;
    records::execute(connection, REMOVE, [provider])?;
    Ok(())
}

pub(crate) fn remove_project_providers(connection: &Connection, project: ProjectId) -> Result<()> {
    let providers: Vec<OidcId> = records::values(connection, OF_PROJECT, [project])?;
    for provider in providers {
        remove(connection, provider)?;
    }
    Ok(())
}

impl ControllerStore {
    // Adds a provider of the request's owner; the client secret, when given,
    // is sealed under the keyring's root.
    pub fn create_oidc(
        &mut self,
        keyring: &Keyring,
        provider: &Provider,
        secret: Option<&str>,
    ) -> Result<()> {
        let epoch = self.authority_epoch()?.uuid();
        let tx = self.connection.write()?;
        if records::exists(&tx, NAME_TAKEN, params![provider.project, provider.name])? {
            return Err(StoreError::conflict(format!(
                "OIDC provider {} exists already",
                provider.name
            )));
        }

        records::ensure_capacity(&tx, COUNT, [provider.project], MAX_PROVIDERS, || {
            StoreError::quota_exceeded(format!(
                "a project or the cluster has at most {MAX_PROVIDERS} OIDC providers"
            ))
        })?;
        put(&tx, provider)?;
        if let Some(secret) = secret {
            seal(&tx, keyring, epoch, provider.id, secret)?;
        }

        tx.commit()?;
        Ok(())
    }

    // The providers in scope, with the cluster's for `Scope::All`.
    pub fn list_oidc(&self) -> Result<Vec<Provider>> {
        records::list(&self.connection, LIST, [self.scope.glob()])
    }

    pub fn find_oidc(&self, target: &str) -> Result<Provider> {
        by_target(&self.connection, self.scope.project(), target)
    }

    pub fn update_oidc(
        &mut self,
        keyring: &Keyring,
        target: &str,
        update: &ProviderUpdate,
    ) -> Result<Provider> {
        let epoch = self.authority_epoch()?.uuid();
        let tx = self.connection.write()?;
        let mut provider = by_target(&tx, self.scope.project(), target)?;
        update.apply(&mut provider)?;
        put(&tx, &provider)?;
        if let Some(secret) = &update.client_secret {
            seal(&tx, keyring, epoch, provider.id, secret)?;
        }

        tx.commit()?;
        Ok(provider)
    }

    // Removes a provider with the grants to its people and groups and their
    // sessions.
    pub fn remove_oidc(&mut self, target: &str) -> Result<Provider> {
        let tx = self.connection.write()?;
        let provider = by_target(&tx, self.scope.project(), target)?;
        remove(&tx, provider.id)?;
        tx.commit()?;
        Ok(provider)
    }

    pub fn browser_providers(&self, project: Option<ProjectId>) -> Result<Vec<Provider>> {
        records::list(&self.connection, BROWSER, [project])
    }

    // The provider people sign in through, named in `project` or among the
    // cluster's, with its client secret opened.
    pub fn sign_in_provider(
        &self,
        keyring: &Keyring,
        project: Option<ProjectId>,
        name: &str,
    ) -> Result<(Provider, Option<Value>)> {
        let provider = by_target(&self.connection, project, name)?;
        let envelope = records::value::<Option<Vec<u8>>>(&self.connection, SECRET, [provider.id])?;
        let Some(envelope) = envelope.flatten() else {
            return Ok((provider, None));
        };
        let epoch = self.authority_epoch()?.uuid();
        let context = Context::oidc_client_secret(epoch, provider.id.as_uuid())?;
        let secret = keyring.root()?.open(context, &envelope).map_err(|error| {
            StoreError::corrupt("an OIDC provider's sealed client secret is corrupt")
                .with_source(error)
        })?;
        Ok((provider, Some(secret)))
    }
}

#[cfg(test)]
mod tests;
