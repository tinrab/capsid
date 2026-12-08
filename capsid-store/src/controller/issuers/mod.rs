use std::{
    collections::{BTreeMap, BTreeSet},
    str,
    time::Duration,
};

use capsid_authority::Transaction;
use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey, Value};
use capsid_model::{
    AttemptId, CredentialId, Instance, InstanceId, IssuerId, ObservedState, ProjectId,
    issuer::{
        Credential, CredentialState, Issuer, IssuerInspection, IssuerSpec, MAX_ISSUERS,
        PostgresUrl, validate_issuer_name,
    },
    project::Policy,
    time::UnixMillis,
};
use capsid_protocol::secrets::{
    CredentialBinding, CredentialValue, CredentialValues, CredentialsRequest, Delivery,
};
use rusqlite::{Connection, params};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::controller::{
    ControllerStore, events,
    keyring::{current_project_key, project_key},
    projects,
    secrets::{self, open_secret},
};

// The first retry of a failed database operation, doubled after each failure
// up to `MAX_BACKOFF`.
const FIRST_BACKOFF: Duration = Duration::from_secs(10);

const MAX_BACKOFF: Duration = Duration::from_secs(600);

// How long a revoked credential's record stays for `capsid inspect`.
const REVOKED_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);

const BY_NAME: &str = "SELECT record FROM issuers WHERE project = ?1 AND name = ?2";

const BY_ID: &str = "SELECT record FROM issuers WHERE id = ?1";

const LIST: &str = "
    SELECT record FROM issuers
    WHERE ?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1)
    ORDER BY name";

const COUNT: &str = "SELECT COUNT(*) FROM issuers WHERE project = ?1";

const PUT: &str = "
    INSERT INTO issuers (id, project, name, record) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const DELETE: &str = "DELETE FROM issuers WHERE id = ?1";

// Live instances, pending runs, and workload revisions of the project ?1 that
// bind the issuer named ?2.
const USERS: &str = "
    SELECT COALESCE(name, id) FROM instances
    WHERE project = ?1 AND state <> 'removed' AND instr(record, ?2) > 0
        AND EXISTS (SELECT 1 FROM json_tree(record) b
            WHERE b.key = 'issuer' AND b.path GLOB '*.secrets.credentials.*' AND b.atom = ?2)
    UNION
    SELECT COALESCE(name, request) FROM run_intents
    WHERE project = ?1 AND json_extract(record, '$.state.kind') = 'pending'
        AND instr(record, ?2) > 0
        AND EXISTS (SELECT 1 FROM json_tree(record) b
            WHERE b.key = 'issuer' AND b.path GLOB '*.secrets.credentials.*' AND b.atom = ?2)
    UNION
    SELECT COALESCE(w.name, w.id) FROM workloads w
    JOIN workload_revisions r ON r.workload = w.id
    WHERE w.project = ?1 AND w.state <> 'removed' AND instr(r.record, ?2) > 0
        AND EXISTS (SELECT 1 FROM json_tree(r.record) b
            WHERE b.key = 'issuer' AND b.path GLOB '*.secrets.credentials.*' AND b.atom = ?2)
    ORDER BY 1 LIMIT 10";

const CREDENTIAL: &str = "SELECT record FROM credentials WHERE id = ?1";

const ATTEMPT_CREDENTIAL: &str =
    "SELECT record FROM credentials WHERE attempt = ?1 AND binding = ?2";

const ENVELOPE: &str = "SELECT generation, envelope FROM credentials WHERE id = ?1";

// Credentials the database may hold a user for.
const LIVE: &str = "SELECT COUNT(*) FROM credentials WHERE issuer = ?1 AND state <> 'revoked'";

const UNREVOKED: &str = "
    SELECT record FROM credentials WHERE issuer = ?1 AND state <> 'revoked'
    ORDER BY json_extract(record, '$.created') DESC";

const ACTIVE: &str = "SELECT record FROM credentials WHERE state <> 'revoked'";

const OF_INSTANCE: &str = "
    SELECT record FROM credentials WHERE json_extract(record, '$.instance') = ?1
    ORDER BY json_extract(record, '$.created') DESC LIMIT 32";

const INSERT_CREDENTIAL: &str = "
    INSERT INTO credentials
        (id, project, issuer, attempt, binding, state, generation, envelope, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)";

const UPDATE_CREDENTIAL: &str = "UPDATE credentials SET state = ?2, record = ?3 WHERE id = ?1";

// A revoked credential no longer needs its password.
const FORGET_PASSWORD: &str =
    "UPDATE credentials SET generation = NULL, envelope = NULL WHERE id = ?1";

const REAP: &str = "
    DELETE FROM credentials WHERE state = 'revoked'
        AND json_extract(record, '$.created') < ?1";

const INSTANCE: &str = "SELECT record FROM instances WHERE id = ?1";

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

fn issuer_by_name(connection: &Connection, project: ProjectId, name: &str) -> Result<Issuer> {
    records::find(
        connection,
        BY_NAME,
        params![project, name],
        Resource::Issuer,
        name,
    )
}

fn credential(connection: &Connection, id: CredentialId) -> Result<Option<Credential>> {
    records::get(connection, CREDENTIAL, [id])
}

fn put_credential(tx: &Transaction<'_>, credential: &Credential) -> Result<()> {
    tx.prepare_cached(UPDATE_CREDENTIAL)?.execute(params![
        credential.id,
        credential.state.as_str(),
        records::encode(credential)?
    ])?;
    Ok(())
}

fn password() -> Zeroizing<String> {
    Zeroizing::new(format!(
        "{}{}",
        Uuid::new_v4().simple(),
        Uuid::new_v4().simple()
    ))
}

fn context(authority: Uuid, credential: &Credential, generation: u64) -> Result<Context> {
    Ok(Context::credential(
        authority,
        credential.project.as_uuid(),
        credential.id.as_uuid(),
        generation,
    )?)
}

fn open_password(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    credential: &Credential,
) -> Result<Value> {
    let (generation, envelope): (Option<i64>, Option<Vec<u8>>) = connection
        .prepare_cached(ENVELOPE)?
        .query_row([credential.id], |row| Ok((row.get(0)?, row.get(1)?)))?;
    let (Some(generation), Some(envelope)) = (generation, envelope) else {
        return Err(StoreError::conflict("the credential's password is gone"));
    };
    let generation = records::unsigned(generation)?;
    let key = project_key(connection, root, authority, credential.project, generation)?;
    Ok(key.open(context(authority, credential, generation)?, &envelope)?)
}

fn backoff(failures: u32) -> Duration {
    FIRST_BACKOFF
        .saturating_mul(2_u32.saturating_pow(failures.saturating_sub(1)))
        .min(MAX_BACKOFF)
}

fn after(wall: UnixMillis, duration: Duration) -> UnixMillis {
    let ms = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
    UnixMillis::from_ms(wall.as_ms().saturating_add(ms))
}

// Whether the attempt a credential was issued for has ended, so its user can
// go: the instance is gone, runs another attempt, or stopped this one. An
// attempt whose worker went silent is not over until recovery says so, but
// it is not renewed either.
fn ended(instance: Option<&Instance>, attempt: AttemptId) -> bool {
    instance.is_none_or(|instance| {
        instance.attempt != attempt
            || matches!(
                instance.observed,
                ObservedState::Stopped { .. }
                    | ObservedState::Failed { .. }
                    | ObservedState::Deleting
                    | ObservedState::Removed
            )
    })
}

fn running(instance: Option<&Instance>, attempt: AttemptId) -> bool {
    instance.is_some_and(|instance| {
        instance.attempt == attempt && matches!(instance.observed, ObservedState::Running { .. })
    })
}

impl ControllerStore {
    pub fn put_issuer(&mut self, name: &str, spec: IssuerSpec) -> Result<Issuer> {
        validate_issuer_name(name)?;
        spec.validate()?;
        let project = self.project();
        let tx = self.connection.write()?;
        if secrets::metadata(&tx, project, spec.admin_secret())?.is_none() {
            return Err(StoreError::conflict(format!(
                "secret {} does not exist in the project",
                spec.admin_secret()
            )));
        }

        let current: Option<Issuer> = records::get(&tx, BY_NAME, params![project, name])?;
        if current.is_none() && records::count(&tx, COUNT, [project])? >= MAX_ISSUERS as u64 {
            return Err(StoreError::conflict(format!(
                "a project has at most {MAX_ISSUERS} issuers"
            )));
        }

        let issuer = Issuer {
            id: current.map_or_else(IssuerId::new, |current| current.id),
            project,
            name: name.to_owned(),
            spec,
        };
        tx.prepare_cached(PUT)?.execute(params![
            issuer.id,
            project,
            name,
            records::encode(&issuer)?
        ])?;
        tx.commit()?;
        Ok(issuer)
    }

    pub fn list_issuers(&self) -> Result<Vec<Issuer>> {
        records::list(&self.connection, LIST, [self.scope.glob()])
    }

    pub fn inspect_issuer(&self, name: &str) -> Result<IssuerInspection> {
        validate_issuer_name(name)?;
        let issuer = issuer_by_name(&self.connection, self.project(), name)?;
        let live = records::count(&self.connection, LIVE, [issuer.id])?;
        Ok(IssuerInspection {
            credentials: records::list(&self.connection, UNREVOKED, [issuer.id])?,
            live: u32::try_from(live).unwrap_or(u32::MAX),
            issuer,
        })
    }

    // Removes an issuer once nothing binds it and every user it issued is
    // dropped.
    pub fn remove_issuer(&mut self, name: &str) -> Result<Issuer> {
        validate_issuer_name(name)?;
        let project = self.project();
        let tx = self.connection.write()?;
        let issuer = issuer_by_name(&tx, project, name)?;
        let users: Vec<String> = records::values(&tx, USERS, params![project, name])?;
        if !users.is_empty() {
            return Err(StoreError::conflict(format!(
                "issuer {name} is still bound by {}; remove them or bind another issuer first",
                users.join(", ")
            )));
        }

        let live = records::count(&tx, LIVE, [issuer.id])?;
        if live > 0 {
            return Err(StoreError::conflict(format!(
                "issuer {name} still has {live} users to revoke"
            )));
        }

        tx.prepare_cached(DELETE)?.execute([issuer.id])?;
        tx.commit()?;
        Ok(issuer)
    }

    // Checks that each credential names an issuer of the request's project.
    pub fn check_issuer_bindings(&self, delivery: &Delivery) -> Result<()> {
        let project = self.project();
        for binding in delivery.credentials.values() {
            issuer_by_name(&self.connection, project, &binding.issuer)?;
        }
        Ok(())
    }

    pub fn instance_credentials(&self, instance: InstanceId) -> Result<Vec<Credential>> {
        records::list(&self.connection, OF_INSTANCE, [instance])
    }

    // The instance's credentials for its current attempt, once every one is
    // issued. The first call for an attempt creates them; until the runner
    // has issued them all, the reply says what it waits for.
    pub fn deliver_credentials(
        &mut self,
        keyring: &Keyring,
        instance: &Instance,
        _request: &CredentialsRequest,
        wall: UnixMillis,
    ) -> Result<CredentialValues> {
        let bindings = &instance.spec.secrets.credentials;
        if bindings.is_empty() {
            return Ok(CredentialValues::default());
        }

        let root = keyring.root()?;
        let authority = self.authority_epoch()?.uuid();
        let tx = self.connection.write()?;
        let mut issued = Vec::new();
        let mut pending = None;
        for (name, binding) in bindings {
            let credential = match records::get::<Credential>(
                &tx,
                ATTEMPT_CREDENTIAL,
                params![instance.attempt, name],
            )? {
                Some(credential) => credential,
                None => create(&tx, &root, authority, instance, name, binding, wall)?,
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

        tx.commit()?;
        if let Some(pending) = pending {
            return Ok(CredentialValues {
                values: BTreeMap::new(),
                pending: Some(pending),
            });
        }

        let mut values = BTreeMap::new();
        for (name, credential) in issued {
            let issuer: Issuer = records::find(
                &self.connection,
                BY_ID,
                [credential.issuer],
                Resource::Issuer,
                &credential.issuer_name,
            )?;
            let admin = open_secret(
                &self.connection,
                &root,
                authority,
                issuer.project,
                issuer.spec.admin_secret(),
            )?;
            let admin = PostgresUrl::parse(
                str::from_utf8(admin.expose())
                    .map_err(|_| StoreError::invalid("the issuer's admin secret is not UTF-8"))?,
            )?;
            let password = open_password(&self.connection, &root, authority, &credential)?;
            let password = str::from_utf8(password.expose())
                .map_err(|_| StoreError::corrupt("credential password"))?;
            values.insert(
                name.clone(),
                CredentialValue {
                    url: admin.with_login(
                        &credential.username,
                        password,
                        issuer.spec.guest_address(),
                    )?,
                    password: password.to_owned(),
                    valid_until_ms: credential.valid_until.map_or(0, |at| at.as_ms()),
                    username: credential.username,
                },
            );
        }
        Ok(CredentialValues {
            values,
            pending: None,
        })
    }

    // Moves every credential along: those whose attempt ended start
    // revoking, and revoked ones older than a day are deleted. Returns the
    // number that changed.
    pub fn sweep_credentials(&mut self, wall: UnixMillis) -> Result<usize> {
        let tx = self.connection.write()?;
        let active: Vec<Credential> = records::list(&tx, ACTIVE, [])?;
        let mut changed = 0;
        for mut credential in active {
            if credential.state == CredentialState::Revoking {
                continue;
            }

            let instance: Option<Instance> = records::get(&tx, INSTANCE, [credential.instance])?;
            if ended(instance.as_ref(), credential.attempt) {
                credential.state = CredentialState::Revoking;
                credential.failures = 0;
                credential.retry_at = None;
                credential.error = None;
                put_credential(&tx, &credential)?;
                events::credential(&tx, instance.as_ref(), &credential, wall)?;
                changed += 1;
            }
        }

        let horizon = wall
            .as_ms()
            .saturating_sub(u64::try_from(REVOKED_RETENTION.as_millis()).unwrap_or(u64::MAX));
        changed += tx
            .prepare_cached(REAP)?
            .execute([UnixMillis::from_ms(horizon)])?;
        tx.commit()?;
        Ok(changed)
    }

    // The database work due now, at most `limit` of it, leaving out the
    // credentials in `busy` that the runner is already working on.
    pub fn credential_work(
        &self,
        keyring: &Keyring,
        wall: UnixMillis,
        busy: &BTreeSet<CredentialId>,
        limit: usize,
    ) -> Result<Vec<CredentialWork>> {
        let active: Vec<Credential> = records::list(&self.connection, ACTIVE, [])?;
        let due: Vec<(Credential, CredentialStep)> = active
            .into_iter()
            .filter(|credential| {
                !busy.contains(&credential.id)
                    && credential.retry_at.is_none_or(|retry| retry <= wall)
            })
            .filter_map(|credential| {
                let step = match credential.state {
                    CredentialState::Issuing => Some(CredentialStep::Issue),
                    CredentialState::Revoking => Some(CredentialStep::Revoke),
                    CredentialState::Issued => {
                        let renew_at = credential.valid_until.map(|until| {
                            UnixMillis::from_ms(
                                until.as_ms().saturating_sub(credential.lease_ms / 2),
                            )
                        });
                        renew_at
                            .is_some_and(|renew_at| renew_at <= wall)
                            .then_some(CredentialStep::Renew)
                    }
                    CredentialState::Revoked => None,
                }?;
                Some((credential, step))
            })
            .take(limit)
            .collect();
        if due.is_empty() {
            return Ok(Vec::new());
        }

        let root = keyring.root()?;
        let authority = self.authority_epoch()?.uuid();
        let mut work = Vec::new();
        for (credential, step) in due {
            // Renewal stops when the attempt stops running; the user then
            // expires on its own if revocation never comes.
            if step == CredentialStep::Renew {
                let instance: Option<Instance> =
                    records::get(&self.connection, INSTANCE, [credential.instance])?;
                if !running(instance.as_ref(), credential.attempt) {
                    continue;
                }
            }

            let issuer: Option<Issuer> =
                records::get(&self.connection, BY_ID, [credential.issuer])?;
            let Some(issuer) = issuer else {
                continue;
            };
            let admin = open_secret(
                &self.connection,
                &root,
                authority,
                issuer.project,
                issuer.spec.admin_secret(),
            )?;
            let password = match step {
                CredentialStep::Issue => Some(open_password(
                    &self.connection,
                    &root,
                    authority,
                    &credential,
                )?),
                CredentialStep::Renew | CredentialStep::Revoke => None,
            };
            work.push(CredentialWork {
                id: credential.id,
                step,
                username: credential.username.clone(),
                password,
                roles: issuer.spec.roles().to_vec(),
                valid_until: (step != CredentialStep::Revoke)
                    .then(|| UnixMillis::from_ms(wall.as_ms().saturating_add(credential.lease_ms))),
                admin,
                policy: projects::terms(&self.connection, credential.project)?.policy(),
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
        wall: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let Some(mut credential) = credential(&tx, id)? else {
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

        match error {
            Some(error) => {
                credential.failures = credential.failures.saturating_add(1);
                credential.retry_at = Some(after(wall, backoff(credential.failures)));
                credential.error = Some(error);
            }
            None => {
                credential.failures = 0;
                credential.retry_at = None;
                credential.error = None;
                match step {
                    CredentialStep::Issue => {
                        credential.state = CredentialState::Issued;
                        credential.valid_until = valid_until;
                        tx.secret_changed();
                    }
                    CredentialStep::Renew => credential.valid_until = valid_until,
                    CredentialStep::Revoke => {
                        credential.state = CredentialState::Revoked;
                        tx.prepare_cached(FORGET_PASSWORD)?
                            .execute([credential.id])?;
                    }
                }
            }
        }

        put_credential(&tx, &credential)?;
        // A renewal is routine; everything else shows on the instance.
        if step != CredentialStep::Renew || credential.error.is_some() {
            let instance: Option<Instance> = records::get(&tx, INSTANCE, [credential.instance])?;
            events::credential(&tx, instance.as_ref(), &credential, wall)?;
        }

        tx.commit()?;
        Ok(())
    }
}

// A new credential for the instance's attempt, with its password sealed
// before anything reaches the database.
fn create(
    tx: &Transaction<'_>,
    root: &SealingKey,
    authority: Uuid,
    instance: &Instance,
    name: &str,
    binding: &CredentialBinding,
    wall: UnixMillis,
) -> Result<Credential> {
    let issuer = issuer_by_name(tx, instance.project, &binding.issuer)?;
    let live = records::count(tx, LIVE, [issuer.id])?;
    if live >= u64::from(issuer.spec.max_live()) {
        return Err(StoreError::conflict(format!(
            "issuer {} already has its {} users",
            issuer.name,
            issuer.spec.max_live()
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
        lease_ms: issuer.spec.lease_ms(),
        created: wall,
        valid_until: None,
        state: CredentialState::Issuing,
        failures: 0,
        retry_at: None,
        error: None,
    };
    let (generation, key) = current_project_key(tx, root, authority, instance.project)?;
    let envelope = key.seal(
        context(authority, &credential, generation)?,
        password().as_bytes(),
    )?;
    tx.prepare_cached(INSERT_CREDENTIAL)?.execute(params![
        credential.id,
        credential.project,
        credential.issuer,
        credential.attempt,
        name,
        credential.state.as_str(),
        records::signed(generation)?,
        envelope,
        records::encode(&credential)?
    ])?;
    Ok(credential)
}

#[cfg(test)]
mod tests;
