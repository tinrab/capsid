use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_host::secret::{Context, Keyring, Value};
use capsid_model::{
    OidcId, ProjectId,
    oidc::{MAX_PROVIDERS, Provider, ProviderUpdate},
};
use rusqlite::{Connection, params};
use uuid::Uuid;

use crate::{
    controller::{ControllerStore, access, projects::quota, sessions},
    named::{self, Named},
    scope::{Scope, in_scope},
};

// The providers of the projects that the pattern ?2 matches, or without one
// those of the cluster, not of every project as elsewhere.
macro_rules! owned {
    ($condition:literal) => {
        concat!(
            "SELECT record FROM oidc_providers WHERE ",
            $condition,
            " AND IIF(?2 IS NULL, project IS NULL, ",
            in_scope!("?2"),
            ")"
        )
    };
}

impl Named for Provider {
    type Id = OidcId;

    const RESOURCE: Resource = Resource::OidcProvider;

    const BY_ID: &'static str = owned!("id = ?1");

    const BY_NAME: &'static str = owned!("name = ?1");

    const NAME_TAKEN: &'static str =
        "SELECT EXISTS(SELECT 1 FROM oidc_providers WHERE project IS ?1 AND name = ?2)";
}

const LIST_PROVIDERS: &str = concat!(
    "
    SELECT record FROM oidc_providers
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY name, id"
);

const COUNT_PROVIDERS: &str = "SELECT COUNT(*) FROM oidc_providers WHERE project IS ?1";

const INSERT_PROVIDER: &str =
    "INSERT INTO oidc_providers (id, project, name, record) VALUES (?1, ?2, ?3, ?4)";

const UPDATE_PROVIDER: &str = "UPDATE oidc_providers SET record = ?2 WHERE id = ?1";

const UPDATE_PROVIDER_SECRET: &str = "UPDATE oidc_providers SET secret = ?2 WHERE id = ?1";

const PROVIDER_SECRET: &str = "SELECT secret FROM oidc_providers WHERE id = ?1";

const DELETE_PROVIDER: &str = "DELETE FROM oidc_providers WHERE id = ?1";

const LIST_PROJECT_PROVIDERS: &str = "SELECT id FROM oidc_providers WHERE project = ?1";

// The cluster's providers that take sign-in in a browser, then a project's.
const LIST_BROWSER_PROVIDERS: &str = "
    SELECT record FROM oidc_providers
    WHERE (project IS NULL OR project IS ?1) AND json_extract(record, '$.browser') = 1
    ORDER BY project IS NOT NULL, name";

fn owned_by(owner: Option<ProjectId>) -> Scope {
    owner.map_or(Scope::All, Scope::Project)
}

// A provider that people of `project` are named through: the project's own,
// or the cluster's.
pub(crate) fn find_for_subject(
    connection: &Connection,
    project: Option<ProjectId>,
    target: &Target<OidcId>,
) -> Result<Provider> {
    if let Some(project) = project
        && let Some(provider) = named::get_named(connection, Scope::Project(project), target)?
    {
        return Ok(provider);
    }
    named::find_named(connection, Scope::All, target)
}

fn insert_provider(connection: &Connection, provider: &Provider) -> Result<()> {
    records::execute(
        connection,
        INSERT_PROVIDER,
        params![
            provider.id,
            provider.project,
            provider.name,
            records::encode(provider)?
        ],
    )?;
    Ok(())
}

fn update_provider(connection: &Connection, provider: &Provider) -> Result<()> {
    records::update(
        connection,
        UPDATE_PROVIDER,
        params![provider.id, records::encode(provider)?],
        Resource::OidcProvider,
        provider.id,
    )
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
    records::update(
        connection,
        UPDATE_PROVIDER_SECRET,
        params![provider, envelope],
        Resource::OidcProvider,
        provider,
    )
}

// Removes what belongs to a provider: its grants, its sessions, and itself.
fn delete_provider(connection: &Connection, provider: OidcId) -> Result<()> {
    access::remove_oidc_provider(connection, provider)?;
    sessions::remove_provider(connection, provider)?;
    records::execute(connection, DELETE_PROVIDER, [provider])?;
    Ok(())
}

pub(crate) fn remove_project_providers(connection: &Connection, project: ProjectId) -> Result<()> {
    let providers: Vec<OidcId> = records::values(connection, LIST_PROJECT_PROVIDERS, [project])?;
    for provider in providers {
        delete_provider(connection, provider)?;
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
        named::ensure_free::<Provider>(&tx, provider.project, provider.name.as_ref())?;
        match provider.project {
            Some(project) => quota::admit_counted(
                &tx,
                self.home,
                project,
                COUNT_PROVIDERS,
                MAX_PROVIDERS,
                "OIDC providers",
            )?,
            None => records::ensure_capacity(
                &tx,
                COUNT_PROVIDERS,
                [provider.project],
                MAX_PROVIDERS,
                || {
                    StoreError::quota_exceeded(format!(
                        "the cluster has at most {MAX_PROVIDERS} OIDC providers"
                    ))
                },
            )?,
        }

        insert_provider(&tx, provider)?;
        if let Some(secret) = secret {
            seal(&tx, keyring, epoch, provider.id, secret)?;
        }

        tx.commit()
    }

    // The providers in scope, with the cluster's for `Scope::All`.
    pub fn list_oidc(&self) -> Result<Vec<Provider>> {
        records::list(&self.connection, LIST_PROVIDERS, [self.scope.glob()])
    }

    pub fn find_oidc(&self, target: impl Into<Target<OidcId>>) -> Result<Provider> {
        named::find_named(&self.connection, owned_by(self.scope.project()), target)
    }

    pub fn update_oidc(
        &mut self,
        keyring: &Keyring,
        target: impl Into<Target<OidcId>>,
        update: &ProviderUpdate,
    ) -> Result<Provider> {
        let epoch = self.authority_epoch()?.uuid();
        let tx = self.connection.write()?;
        let mut provider: Provider =
            named::find_named(&tx, owned_by(self.scope.project()), target)?;
        update.apply(&mut provider)?;
        update_provider(&tx, &provider)?;
        if let Some(secret) = &update.client_secret {
            seal(&tx, keyring, epoch, provider.id, secret)?;
        }

        tx.commit()?;
        Ok(provider)
    }

    // Removes a provider with the grants to its people and groups and their
    // sessions.
    pub fn remove_oidc(&mut self, target: impl Into<Target<OidcId>>) -> Result<Provider> {
        let tx = self.connection.write()?;
        let provider: Provider = named::find_named(&tx, owned_by(self.scope.project()), target)?;
        delete_provider(&tx, provider.id)?;
        tx.commit()?;
        Ok(provider)
    }

    pub fn list_browser_providers(&self, project: Option<ProjectId>) -> Result<Vec<Provider>> {
        records::list(&self.connection, LIST_BROWSER_PROVIDERS, [project])
    }

    // The provider people sign in through, named in `project` or among the
    // cluster's, with its client secret opened.
    pub fn find_sign_in_provider(
        &self,
        keyring: &Keyring,
        project: Option<ProjectId>,
        name: &str,
    ) -> Result<(Provider, Option<Value>)> {
        let provider: Provider = named::find_named(&self.connection, owned_by(project), name)?;
        let envelope =
            records::value::<Option<Vec<u8>>>(&self.connection, PROVIDER_SECRET, [provider.id])?;
        let Some(envelope) = envelope.flatten() else {
            return Ok((provider, None));
        };
        let epoch = self.authority_epoch()?.uuid();
        let context = Context::oidc_client_secret(epoch, provider.id.as_uuid())?;
        Ok((provider, Some(keyring.root()?.open(context, &envelope)?)))
    }
}

#[cfg(test)]
mod tests;
