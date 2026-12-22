use std::{
    collections::{BTreeMap, BTreeSet},
    str,
};

use capsid_core::units::DAY_MS;
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_host::secret::{Context, Keyring, SealingKey, Value};
use capsid_model::{
    AttemptId, AuthorityEpoch, CredentialId, Instance, InstanceId, IssuerId, Name, ObservedState,
    ProjectId, Valid,
    issuer::{
        Credential, CredentialState, Issuer, IssuerInspection, IssuerSpec, MAX_ISSUERS, PostgresUrl,
    },
    project::Policy,
    time::{RetryPolicy, UnixMillis},
};
use capsid_protocol::secrets::{CredentialBinding, CredentialValue, CredentialValues, Delivery};
use rusqlite::{Connection, params};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    controller::{
        ControllerStore,
        bindings::{self, Bound},
        events, instances,
        keyring::{current_project_key, project_key},
        pools,
        projects::{self, quota},
        secrets::{self, open_secret},
    },
    named,
    scope::{Scope, in_scope},
};

// When a failed database operation is tried again.
const BACKOFF: RetryPolicy = RetryPolicy {
    initial_ms: 10_000,
    max_ms: 600_000,
};

// How long a revoked credential's record stays for `capsid inspect`.
const REVOKED_RETENTION_MS: u64 = DAY_MS;

const LIST_ISSUERS: &str = concat!(
    "
    SELECT record FROM issuers
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY name"
);

const COUNT_ISSUERS: &str = "SELECT COUNT(*) FROM issuers WHERE project = ?1";

const PUT_ISSUER: &str = "
    INSERT INTO issuers (id, project, name, record) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const DELETE_ISSUER: &str = "DELETE FROM issuers WHERE id = ?1";

const CREDENTIAL_BY_ID: &str = "SELECT record FROM credentials WHERE id = ?1";

const CREDENTIAL_BY_ATTEMPT: &str =
    "SELECT record FROM credentials WHERE attempt = ?1 AND binding = ?2";

const SEALED_PASSWORD: &str = "SELECT generation, envelope FROM credentials WHERE id = ?1";

// Credentials the database may hold a user for.
const COUNT_LIVE_CREDENTIALS: &str =
    "SELECT COUNT(*) FROM credentials WHERE issuer = ?1 AND state <> 'revoked'";

const LIST_LIVE_CREDENTIALS: &str = "
    SELECT record FROM credentials WHERE issuer = ?1 AND state <> 'revoked'
    ORDER BY json_extract(record, '$.created_at') DESC";

const LIST_EVERY_LIVE_CREDENTIAL: &str = "SELECT record FROM credentials WHERE state <> 'revoked'";

const LIST_UNENDED_CREDENTIALS: &str =
    "SELECT record FROM credentials WHERE state IN ('issuing', 'issued')";

// The credentials of an instance that are listed, the newest first.
const MAX_LISTED: u32 = 32;

const LIST_INSTANCE_CREDENTIALS: &str = "
    SELECT record FROM credentials WHERE json_extract(record, '$.instance') = ?1
    ORDER BY json_extract(record, '$.created_at') DESC LIMIT ?2";

const INSERT_CREDENTIAL: &str = "
    INSERT INTO credentials
        (id, project, issuer, attempt, binding, state, generation, envelope, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)";

const UPDATE_CREDENTIAL: &str = "UPDATE credentials SET state = ?2, record = ?3 WHERE id = ?1";

// A revoked credential no longer needs its password.
const UPDATE_CLEARED_PASSWORD: &str =
    "UPDATE credentials SET generation = NULL, envelope = NULL WHERE id = ?1";

const DELETE_REVOKED_CREDENTIALS: &str = "
    DELETE FROM credentials WHERE state = 'revoked'
        AND json_extract(record, '$.revoked_at') < ?1";

// What the database work for one credential needs, handed to the runner
// outside the control actor.
pub struct CredentialWork {
    pub id: CredentialId,

    pub step: CredentialStep,

    pub username: String,

    // The new user's password, for `CredentialStep::Issue`.
    pub password: Option<Value>,

    pub roles: Vec<String>,

    // The expiry an issue or renewal sets.
    pub valid_until: Option<UnixMillis>,

    // The issuer's admin URL.
    pub admin: Value,

    // The project's policy, which says where its issuers may connect.
    pub policy: Policy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialStep {
    Issue,

    Renew,

    Revoke,
}

named::named!(Issuer {
    id: IssuerId,
    resource: Issuer,
    table: "issuers"
});

fn find_in(connection: &Connection, project: ProjectId, name: &Name) -> Result<Issuer> {
    named::find_named(connection, Scope::Project(project), name)
}

fn update_credential(connection: &Connection, credential: &Credential) -> Result<()> {
    records::update(
        connection,
        UPDATE_CREDENTIAL,
        params![
            credential.id,
            credential.state.as_str(),
            records::encode(credential)?
        ],
        Resource::Credential,
        credential.id,
    )
}

fn password() -> Zeroizing<String> {
    Zeroizing::new(format!(
        "{}{}",
        Uuid::new_v4().simple(),
        Uuid::new_v4().simple()
    ))
}

fn context(authority: AuthorityEpoch, credential: &Credential, generation: u64) -> Result<Context> {
    Ok(Context::credential(
        authority,
        credential.project,
        credential.id,
        generation,
    )?)
}

fn open_password(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
    credential: &Credential,
) -> Result<Value> {
    let (generation, envelope): (Option<u64>, Option<Vec<u8>>) =
        records::one_row(connection, SEALED_PASSWORD, [credential.id], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    let (Some(generation), Some(envelope)) = (generation, envelope) else {
        return Err(StoreError::conflict("the credential's password is gone"));
    };
    let key = project_key(connection, root, authority, credential.project, generation)?;
    Ok(key.open(context(authority, credential, generation)?, &envelope)?)
}

// Whether the attempt a credential was issued for has ended, so its user can
// go: the instance is gone, runs another attempt, or stopped this one. An
// attempt whose worker went silent is not over until recovery says so, but
// it is not renewed either.
fn ended(instance: Option<&Instance>, attempt: AttemptId) -> bool {
    instance.is_none_or(|instance| {
        instance.attempt != attempt
            || instance.observed.ended()
            || matches!(
                instance.observed,
                ObservedState::Deleting | ObservedState::Removed
            )
    })
}

// Whether an issued credential is due for renewal: half its lease is
// gone and its attempt still runs. A user whose attempt stopped running
// expires on its own if revocation never comes.
fn renews(connection: &Connection, credential: &Credential, now: UnixMillis) -> Result<bool> {
    let renew_at = credential
        .expires_at
        .map(|until| until.before(credential.lease_ms / 2));
    if renew_at.is_none_or(|at| at > now) {
        return Ok(false);
    }

    let instance: Option<Instance> = instances::get(connection, credential.instance)?;
    Ok(running(instance.as_ref(), credential.attempt))
}

// What an attempt gets of an issued credential.
fn reveal(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
    credential: &Credential,
) -> Result<CredentialValue> {
    let issuer: Issuer = named::find_id(connection, &credential.issuer)?;
    let admin = open_secret(
        connection,
        root,
        authority,
        issuer.project,
        issuer.spec.admin_secret.as_str(),
    )?;
    let admin = PostgresUrl::parse(str::from_utf8(admin.expose()).map_err(|error| {
        StoreError::invalid("the issuer's admin secret is not UTF-8").with_source(error)
    })?)?;
    let password = open_password(connection, root, authority, credential)?;
    let password = str::from_utf8(password.expose()).map_err(|error| {
        StoreError::corrupt("stored credential password is corrupt").with_source(error)
    })?;
    Ok(CredentialValue {
        url: admin.with_login(
            &credential.username,
            password,
            issuer.spec.guest_address.as_deref(),
        )?,
        password: password.to_owned(),
        expires_at: credential.expires_at.unwrap_or_default(),
        username: credential.username.clone(),
    })
}

fn running(instance: Option<&Instance>, attempt: AttemptId) -> bool {
    instance.is_some_and(|instance| {
        instance.attempt == attempt && matches!(instance.observed, ObservedState::Running { .. })
    })
}

impl ControllerStore {
    pub fn put_issuer(&mut self, name: &Name, spec: Valid<IssuerSpec>) -> Result<Issuer> {
        let spec = spec.into_inner();
        let project = self.project();
        let tx = self.connection.write()?;
        if secrets::get(&tx, project, spec.admin_secret.as_str())?.is_none() {
            return Err(StoreError::conflict(format!(
                "secret {} does not exist in the project",
                spec.admin_secret
            )));
        }

        let current: Option<Issuer> = named::get_in(&tx, project, name)?;
        if current.is_none() {
            quota::admit_counted(
                &tx,
                self.home,
                project,
                COUNT_ISSUERS,
                MAX_ISSUERS,
                "issuers",
            )?;
        }

        let issuer = Issuer {
            id: current.map_or_else(IssuerId::new, |current| current.id),
            project,
            name: name.clone(),
            spec,
        };
        records::execute(
            &tx,
            PUT_ISSUER,
            params![issuer.id, project, name, records::encode(&issuer)?],
        )?;
        tx.commit()?;
        Ok(issuer)
    }

    pub fn list_issuers(&self) -> Result<Vec<Issuer>> {
        records::list(&self.connection, LIST_ISSUERS, [self.scope.glob()])
    }

    pub fn inspect_issuer(&self, target: impl Into<Target<IssuerId>>) -> Result<IssuerInspection> {
        let tx = self.connection.snapshot()?;
        let issuer: Issuer = named::find_named(&tx, self.scope, target)?;
        Ok(IssuerInspection {
            credentials: records::list(&tx, LIST_LIVE_CREDENTIALS, [issuer.id])?,
            live: records::count(&tx, COUNT_LIVE_CREDENTIALS, [issuer.id])?,
            issuer,
        })
    }

    // Removes an issuer once nothing binds it and every user it issued is
    // dropped.
    pub fn remove_issuer(&mut self, target: impl Into<Target<IssuerId>>) -> Result<Issuer> {
        let tx = self.connection.write()?;
        let issuer: Issuer = named::find_named(&tx, self.scope, target)?;
        bindings::ensure_unused(&tx, issuer.project, Bound::Issuer(issuer.id))?;
        let live = records::count(&tx, COUNT_LIVE_CREDENTIALS, [issuer.id])?;
        if live > 0 {
            return Err(StoreError::conflict(format!(
                "issuer {} still has {live} users to revoke",
                issuer.name
            )));
        }

        records::execute(&tx, DELETE_ISSUER, [issuer.id])?;
        tx.commit()?;
        Ok(issuer)
    }

    // Checks that every secret and issuer a spec binds exists in the
    // request's project.
    pub fn check_bindings(&self, delivery: &Delivery) -> Result<()> {
        self.check_secret_bindings(delivery.bindings())?;
        let project = self.project();
        for binding in delivery.credentials.values() {
            find_in(&self.connection, project, &binding.issuer)?;
        }
        Ok(())
    }

    pub fn list_instance_credentials(&self, instance: InstanceId) -> Result<Vec<Credential>> {
        records::list(
            &self.connection,
            LIST_INSTANCE_CREDENTIALS,
            params![instance, MAX_LISTED],
        )
    }

    // The instance's credentials for its current attempt, once every one is
    // issued. The first call for an attempt creates them; until the runner
    // has issued them all, the reply says what it waits for.
    pub fn deliver_credentials(
        &mut self,
        keyring: &Keyring,
        instance: &Instance,
        now: UnixMillis,
    ) -> Result<CredentialValues> {
        let bindings = pools::delivered_secrets(&self.connection, instance)?.credentials;
        if bindings.is_empty() {
            return Ok(CredentialValues::default());
        }

        let root = keyring.root()?;
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        let mut issued = Vec::new();
        let mut pending = None;
        for (name, binding) in &bindings {
            let credential = match records::get::<Credential>(
                &tx,
                CREDENTIAL_BY_ATTEMPT,
                params![instance.attempt, name],
            )? {
                Some(credential) => credential,
                None => create(&tx, &root, authority, instance, name, binding, now)?,
            };
            match credential.state {
                CredentialState::Issued => issued.push((name, credential)),
                CredentialState::Issuing => {
                    pending.get_or_insert_with(|| match &credential.error {
                        Some(error) => format!("credential {name}: {error}"),
                        None => format!("issuing credential {name}"),
                    });
                }
                CredentialState::Revoking | CredentialState::Revoked => {
                    return Err(StoreError::conflict(format!(
                        "credential {name} was revoked; the attempt has ended"
                    )));
                }
            }
        }

        if let Some(pending) = pending {
            tx.commit()?;
            return Ok(CredentialValues {
                values: BTreeMap::new(),
                pending: Some(pending),
            });
        }

        // Nothing was created, so there is nothing to commit.
        let mut values = BTreeMap::new();
        for (name, credential) in issued {
            values.insert(name.clone(), reveal(&tx, &root, authority, &credential)?);
        }
        Ok(CredentialValues {
            values,
            pending: None,
        })
    }

    // Moves every credential along: those whose attempt ended start
    // revoking, and those revoked over a day ago are deleted. Returns the
    // number that changed.
    pub fn sweep_credentials(&mut self, now: UnixMillis) -> Result<usize> {
        let tx = self.connection.write()?;
        let unended: Vec<Credential> = records::list(&tx, LIST_UNENDED_CREDENTIALS, [])?;
        let mut changed = 0;
        for mut credential in unended {
            let instance: Option<Instance> = instances::get(&tx, credential.instance)?;
            if ended(instance.as_ref(), credential.attempt) {
                credential.state = CredentialState::Revoking;
                credential.clear_failures();
                update_credential(&tx, &credential)?;
                events::credential(&tx, instance.as_ref(), &credential, now)?;
                changed += 1;
            }
        }

        let horizon = now.before(REVOKED_RETENTION_MS);
        changed += records::execute(&tx, DELETE_REVOKED_CREDENTIALS, [horizon])?;
        tx.commit()?;
        Ok(changed)
    }

    // The database work due now, at most `limit` of it, leaving out the
    // credentials in `busy` that the runner is already working on.
    pub fn credential_work(
        &self,
        keyring: &Keyring,
        now: UnixMillis,
        busy: &BTreeSet<CredentialId>,
        limit: usize,
    ) -> Result<Vec<CredentialWork>> {
        let tx = self.connection.snapshot()?;
        let active: Vec<Credential> = records::list(&tx, LIST_EVERY_LIVE_CREDENTIAL, [])?;
        let mut due = Vec::new();
        for credential in active {
            if due.len() == limit {
                break;
            }

            if busy.contains(&credential.id) || credential.retry_at.is_some_and(|at| at > now) {
                continue;
            }

            let step = match credential.state {
                CredentialState::Issuing => CredentialStep::Issue,
                CredentialState::Revoking => CredentialStep::Revoke,
                CredentialState::Issued if renews(&tx, &credential, now)? => CredentialStep::Renew,
                CredentialState::Issued | CredentialState::Revoked => continue,
            };
            due.push((credential, step));
        }

        if due.is_empty() {
            return Ok(Vec::new());
        }

        let root = keyring.root()?;
        let authority = self.authority_epoch();
        let mut work = Vec::new();
        for (credential, step) in due {
            let Some(issuer) = named::get_id::<Issuer>(&tx, &credential.issuer)? else {
                continue;
            };
            let admin = open_secret(
                &tx,
                &root,
                authority,
                issuer.project,
                issuer.spec.admin_secret.as_str(),
            )?;
            let password = match step {
                CredentialStep::Issue => Some(open_password(&tx, &root, authority, &credential)?),
                CredentialStep::Renew | CredentialStep::Revoke => None,
            };
            work.push(CredentialWork {
                id: credential.id,
                step,
                username: credential.username.clone(),
                password,
                roles: issuer.spec.roles.clone(),
                valid_until: (step != CredentialStep::Revoke)
                    .then(|| now.after(credential.lease_ms)),
                admin,
                policy: projects::terms(&tx, credential.project)?.policy(),
            });
        }
        Ok(work)
    }

    // Records how a runner's work on a credential went: `error` says why it
    // failed, and the step is tried again later.
    pub fn observe_credential(
        &mut self,
        id: CredentialId,
        step: CredentialStep,
        valid_until: Option<UnixMillis>,
        error: Option<String>,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let Some(mut credential) = records::get::<Credential>(&tx, CREDENTIAL_BY_ID, [id])? else {
            return Ok(());
        };
        let expected = match step {
            CredentialStep::Issue => CredentialState::Issuing,
            CredentialStep::Renew => CredentialState::Issued,
            CredentialStep::Revoke => CredentialState::Revoking,
        };
        // The attempt may have ended while the runner worked; the sweep has
        // then moved the credential to revoking, which still has to happen.
        if credential.state != expected {
            return Ok(());
        }

        if let Some(error) = error {
            credential.failures = credential.failures.saturating_add(1);
            credential.retry_at = Some(now.after(BACKOFF.delay_ms(credential.failures)));
            credential.error = Some(error);
        } else {
            credential.clear_failures();
            match step {
                CredentialStep::Issue => {
                    credential.state = CredentialState::Issued;
                    credential.expires_at = valid_until;
                    tx.secret_changed();
                }
                CredentialStep::Renew => credential.expires_at = valid_until,
                CredentialStep::Revoke => {
                    credential.state = CredentialState::Revoked;
                    credential.revoked_at = Some(now);
                    records::execute(&tx, UPDATE_CLEARED_PASSWORD, [credential.id])?;
                }
            }
        }

        update_credential(&tx, &credential)?;
        // A renewal is routine; everything else shows on the instance.
        if step != CredentialStep::Renew || credential.error.is_some() {
            let instance: Option<Instance> = instances::get(&tx, credential.instance)?;
            events::credential(&tx, instance.as_ref(), &credential, now)?;
        }

        tx.commit()
    }
}

// A new credential for the instance's attempt, with its password sealed
// before anything reaches the database.
fn create(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
    instance: &Instance,
    name: &str,
    binding: &CredentialBinding,
    now: UnixMillis,
) -> Result<Credential> {
    let issuer = find_in(connection, instance.project, &binding.issuer)?;
    let live = records::count(connection, COUNT_LIVE_CREDENTIALS, [issuer.id])?;
    if live >= u64::from(issuer.spec.max_live) {
        return Err(StoreError::quota_exceeded(format!(
            "issuer {} already has its {} users",
            issuer.name, issuer.spec.max_live
        )));
    }

    let id = CredentialId::new();
    let credential = Credential {
        id,
        project: instance.project,
        issuer: issuer.id,
        issuer_name: issuer.name.clone(),
        instance: instance.id,
        attempt: instance.attempt,
        binding: name.to_owned(),
        username: Credential::username(id),
        lease_ms: issuer.spec.lease_ms,
        created_at: now,
        expires_at: None,
        revoked_at: None,
        state: CredentialState::Issuing,
        failures: 0,
        retry_at: None,
        error: None,
    };
    let (generation, key) = current_project_key(connection, root, authority, instance.project)?;
    let envelope = key.seal(
        context(authority, &credential, generation)?,
        password().as_bytes(),
    )?;
    records::execute(
        connection,
        INSERT_CREDENTIAL,
        params![
            credential.id,
            credential.project,
            credential.issuer,
            credential.attempt,
            name,
            credential.state.as_str(),
            generation,
            envelope,
            records::encode(&credential)?
        ],
    )?;
    Ok(credential)
}

#[cfg(test)]
mod tests;
