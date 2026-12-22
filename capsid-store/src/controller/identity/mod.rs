use std::{str, time::Duration};

use capsid_database::{Result, StoreError, records};
use capsid_host::secret::{Context, SealingKey, Value};
use capsid_identity::workload::{self, NewKey};
use capsid_model::{
    Instance,
    edge::passes::{PASS_TTL, PassClaims},
    identity::{
        AttemptClaims, Claims, Discovery, Jwks, Key, KeyKind, KeyState, RotateRequest, Settings,
        SettingsUpdate, Status,
    },
    time::UnixMillis,
};
use capsid_protocol::identity::{Certificate, CertificateRequest, Token, TokenRequest};
use rusqlite::{Connection, params, types::Type};
use uuid::Uuid;

use crate::controller::{ControllerStore, functions, projects, workloads};

// A new key is published this long before it signs, so verifiers that cache
// the key set see it first.
const PUBLISH_DELAY: Duration = Duration::from_hours(1);

// The leader rotates a key that has signed for this long.
const ROTATION_AGE: Duration = Duration::from_hours(720);

// A retired key stays published until what it signed has expired, the passes
// of people last, with room for the verifiers' clock skew.
const RETIRED_MARGIN: Duration = Duration::from_mins(10);

const KINDS: [KeyKind; 2] = [KeyKind::Token, KeyKind::Certificate];

const SETTINGS: &str = "SELECT record FROM identity_settings WHERE id = 1";

const PUT_SETTINGS: &str = "
    INSERT INTO identity_settings (id, record) VALUES (1, ?1)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const KEYS: &str = "
    SELECT id, kind, state, created_at, changed_at, until FROM identity_keys
    ORDER BY kind, created_at";

const PUBLISHED: &str = "SELECT id, public FROM identity_keys WHERE kind = ?1 ORDER BY created_at";

const ACTIVE_IDENTITY_KEY: &str = "
    SELECT id, public, envelope FROM identity_keys WHERE kind = ?1 AND state = 'active'";

const INSERT_KEY: &str = "
    INSERT INTO identity_keys (id, kind, state, public, envelope, created_at, changed_at)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)";

const RETIRE: &str = "
    UPDATE identity_keys SET state = 'retired', changed_at = ?2, until = ?3
    WHERE kind = ?1 AND state = 'active'";

const ACTIVATE: &str = "UPDATE identity_keys SET state = 'active', changed_at = ?2 WHERE id = ?1";

const DROP_RETIRED: &str = "DELETE FROM identity_keys WHERE state = 'retired' AND until <= ?1";

struct Row {
    id: Uuid,
    kind: KeyKind,
    state: KeyState,
    created_at: UnixMillis,
    changed_at: UnixMillis,
    until: Option<UnixMillis>,
}

// A key's ID, stored as text.
fn key_id(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<Uuid> {
    let text: String = row.get(index)?;
    Uuid::parse_str(&text).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(index, Type::Text, Box::new(error))
    })
}

fn rows(connection: &Connection) -> Result<Vec<Row>> {
    let rows = records::rows(connection, KEYS, [], |row| {
        Ok(Row {
            id: key_id(row, 0)?,
            kind: row.get(1)?,
            state: row.get(2)?,
            created_at: row.get(3)?,
            changed_at: row.get(4)?,
            until: row.get(5)?,
        })
    })?;
    Ok(rows)
}

fn settings(connection: &Connection, authority: Uuid) -> Result<Settings> {
    Ok(records::get(connection, SETTINGS, [])?
        .unwrap_or_else(|| Settings::defaults(authority.to_string())))
}

fn published(connection: &Connection, kind: KeyKind) -> Result<Vec<(Uuid, Vec<u8>)>> {
    let keys = records::rows(connection, PUBLISHED, [kind], |row| {
        Ok((key_id(row, 0)?, row.get(1)?))
    })?;
    Ok(keys)
}

// A workload CA certificate, which is published as PEM text.
fn pem(public: &[u8]) -> Result<&str> {
    str::from_utf8(public)
        .map_err(|_| StoreError::corrupt("stored workload CA certificate is corrupt"))
}

// The workload CA certificates that verify workload certificates.
fn bundle(connection: &Connection) -> Result<String> {
    let mut bundle = String::new();
    for (_, public) in published(connection, KeyKind::Certificate)? {
        bundle.push_str(pem(&public)?);
    }
    Ok(bundle)
}

// The key that signs credentials of `kind`: its ID, what is published about
// it, and its private key.
struct Signer {
    id: Uuid,
    public: Vec<u8>,
    private: Value,
}

fn signer(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    kind: KeyKind,
) -> Result<Signer> {
    let (id, public, envelope): (Uuid, Vec<u8>, Vec<u8>) =
        records::row(connection, ACTIVE_IDENTITY_KEY, [kind], |row| {
            Ok((key_id(row, 0)?, row.get(1)?, row.get(2)?))
        })?
        .ok_or_else(|| StoreError::busy("workload identity keys are not created yet"))?;
    let private = root
        .open(Context::identity_key(authority, id)?, &envelope)
        .map_err(|_| StoreError::corrupt("stored identity key is corrupt"))?;
    Ok(Signer {
        id,
        public,
        private,
    })
}

fn generate(kind: KeyKind, now: UnixMillis) -> Result<NewKey> {
    Ok(match kind {
        KeyKind::Token => workload::generate_token_key()?,
        KeyKind::Certificate => workload::generate_authority(now)?,
    })
}

fn insert_key(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    kind: KeyKind,
    state: KeyState,
    now: UnixMillis,
) -> Result<Uuid> {
    let id = Uuid::new_v4();
    let key = generate(kind, now)?;
    let envelope = root.seal(Context::identity_key(authority, id)?, &key.private)?;
    records::execute(
        connection,
        INSERT_KEY,
        params![id.to_string(), kind, state, key.public, envelope, now],
    )?;
    Ok(id)
}

// Retires the active key of `kind` and puts `id` in its place.
fn activate(connection: &Connection, kind: KeyKind, id: Uuid, now: UnixMillis) -> Result<()> {
    let until = now + PASS_TTL + RETIRED_MARGIN;
    records::execute(connection, RETIRE, params![kind, now, until])?;
    records::execute(connection, ACTIVATE, params![id.to_string(), now])?;
    Ok(())
}

// What the leader changes about the keys at `now`.
#[derive(Default)]
struct Plan {
    create: Vec<KeyKind>,
    rotate: Vec<KeyKind>,
    activate: Vec<(KeyKind, Uuid)>,
    drop_retired: bool,
}

impl Plan {
    fn of(rows: &[Row], now: UnixMillis) -> Self {
        let mut plan = Self {
            drop_retired: rows
                .iter()
                .any(|row| row.until.is_some_and(|until| until <= now)),
            ..Self::default()
        };
        for kind in KINDS {
            let active = rows
                .iter()
                .find(|row| row.kind == kind && row.state == KeyState::Active);
            let next = rows
                .iter()
                .find(|row| row.kind == kind && row.state == KeyState::Next);
            match (active, next) {
                (None, None) => plan.create.push(kind),
                (None, Some(next)) => plan.activate.push((kind, next.id)),
                (Some(_), Some(next)) if next.created_at + PUBLISH_DELAY <= now => {
                    plan.activate.push((kind, next.id));
                }
                (Some(active), None) if active.changed_at + ROTATION_AGE <= now => {
                    plan.rotate.push(kind);
                }
                _ => {}
            }
        }
        plan
    }

    fn is_empty(&self) -> bool {
        self.create.is_empty()
            && self.rotate.is_empty()
            && self.activate.is_empty()
            && !self.drop_retired
    }
}

impl ControllerStore {
    pub fn identity_settings(&self) -> Result<Settings> {
        settings(&self.connection, self.authority_epoch().uuid())
    }

    pub fn set_identity_settings(&mut self, update: &SettingsUpdate) -> Result<Settings> {
        let authority = self.authority_epoch().uuid();
        let tx = self.connection.write()?;
        let settings = update.apply(settings(&tx, authority)?)?;
        records::execute(&tx, PUT_SETTINGS, [records::encode(&settings)?])?;
        tx.commit()?;
        Ok(settings)
    }

    pub fn identity_status(&self) -> Result<Status> {
        Ok(Status {
            settings: self.identity_settings()?,
            keys: rows(&self.connection)?
                .into_iter()
                .map(|row| Key {
                    id: row.id,
                    kind: row.kind,
                    state: row.state,
                    created_at: row.created_at,
                    changed_at: row.changed_at,
                    until: row.until,
                })
                .collect(),
        })
    }

    // Every published token key: the next, the active, and the retired ones
    // whose tokens may still be live.
    pub fn identity_jwks(&self) -> Result<Jwks> {
        Ok(Jwks {
            keys: published(&self.connection, KeyKind::Token)?
                .into_iter()
                .map(|(id, public)| workload::jwk(&id.to_string(), &public))
                .collect::<Result<_, _>>()?,
        })
    }

    pub fn identity_discovery(&self) -> Result<Discovery> {
        let settings = self.identity_settings()?;
        let issuer = settings.issuer.ok_or_else(|| {
            StoreError::conflict(
                "no issuer URL is set; set one with `capsid identity set --issuer`",
            )
        })?;
        Ok(Discovery::for_issuer(&issuer))
    }

    // Creates missing keys, starts rotations that are due, activates next
    // keys once published long enough, and drops retired keys nothing can
    // need. Writes only when something changes.
    pub fn maintain_identity(&mut self, root: &SealingKey, now: UnixMillis) -> Result<bool> {
        let plan = Plan::of(&rows(&self.connection)?, now);
        if plan.is_empty() {
            return Ok(false);
        }

        let authority = self.authority_epoch().uuid();
        let tx = self.connection.write()?;
        for kind in plan.create {
            insert_key(&tx, root, authority, kind, KeyState::Active, now)?;
        }

        for kind in plan.rotate {
            insert_key(&tx, root, authority, kind, KeyState::Next, now)?;
        }

        for (kind, id) in plan.activate {
            activate(&tx, kind, id, now)?;
        }

        if plan.drop_retired {
            records::execute(&tx, DROP_RETIRED, [now])?;
        }

        tx.commit()?;
        Ok(true)
    }

    // Publishes a next key of each kind the request names, which signs after
    // the publish delay, or at once when the request says so.
    pub fn rotate_identity(
        &mut self,
        root: &SealingKey,
        request: &RotateRequest,
        now: UnixMillis,
    ) -> Result<Status> {
        let authority = self.authority_epoch().uuid();
        let tx = self.connection.write()?;
        let existing = rows(&tx)?;
        for kind in KINDS {
            if request.kind.is_some_and(|named| named != kind) {
                continue;
            }

            let next = existing
                .iter()
                .find(|row| row.kind == kind && row.state == KeyState::Next)
                .map(|row| row.id);
            let id = match next {
                Some(id) if request.now => id,
                Some(_) => {
                    return Err(StoreError::conflict(format!(
                        "a next {kind} key is already published; rotate with --now to sign with it"
                    )));
                }
                None => insert_key(&tx, root, authority, kind, KeyState::Next, now)?,
            };
            if request.now {
                activate(&tx, kind, id, now)?;
            }
        }

        tx.commit()?;
        self.identity_status()
    }

    fn attempt_claims(&self, instance: &Instance) -> Result<AttemptClaims> {
        let project = projects::find(&self.connection, instance.project)?;
        Ok(AttemptClaims {
            project: project.id,
            project_path: project.path,
            // Its environment would say whatever its spec does.
            workload: workloads::get_owner(&self.connection, instance.id)?
                .map(|workload| workload.name.to_string()),
            function: functions::owning_runner(&self.connection, instance.id)?
                .map(|runner| functions::name(&self.connection, runner.function))
                .transpose()?,
            instance: instance.id,
            instance_name: instance.spec.name.as_str().to_owned(),
            attempt: instance.attempt,
            node: Some(instance.worker),
        })
    }

    // A token naming the instance's current attempt, for `request.audience`.
    pub fn issue_identity_token(
        &self,
        root: &SealingKey,
        instance: &Instance,
        request: &TokenRequest,
        now: UnixMillis,
    ) -> Result<Token> {
        request.validate()?;
        let authority = self.authority_epoch().uuid();
        let settings = settings(&self.connection, authority)?;
        let lifetime = settings.lifetime_seconds(request.lifetime_seconds)?;
        let attempt = self.attempt_claims(instance)?;
        let signer = signer(&self.connection, root, authority, KeyKind::Token)?;
        let issued_at = now.as_secs();
        let expires_at = issued_at + u64::from(lifetime);
        let claims = Claims {
            iss: settings.token_issuer(),
            sub: attempt.spiffe_id(&settings.trust_domain),
            aud: request.audience.clone(),
            iat: issued_at,
            nbf: issued_at,
            exp: expires_at,
            jti: Uuid::new_v4().to_string(),
            capsid: attempt,
        };
        Ok(Token {
            token: workload::sign_token(signer.private.expose(), &signer.id.to_string(), &claims)?,
            expires_at_ms: UnixMillis::from_secs(expires_at).as_ms(),
        })
    }

    pub(crate) fn sign_pass(&self, root: &SealingKey, claims: &PassClaims) -> Result<String> {
        let authority = self.authority_epoch().uuid();
        let signer = signer(&self.connection, root, authority, KeyKind::Token)?;
        Ok(workload::sign_pass(
            signer.private.expose(),
            &signer.id.to_string(),
            claims,
        )?)
    }

    // An X.509 certificate naming the instance's SPIFFE ID, with its key and
    // the CA bundle that verifies it.
    pub fn issue_identity_certificate(
        &self,
        root: &SealingKey,
        instance: &Instance,
        request: &CertificateRequest,
        now: UnixMillis,
    ) -> Result<Certificate> {
        let authority = self.authority_epoch().uuid();
        let settings = settings(&self.connection, authority)?;
        let lifetime = settings.lifetime_seconds(request.lifetime_seconds)?;
        let spiffe_id = self
            .attempt_claims(instance)?
            .spiffe_id(&settings.trust_domain);
        let signer = signer(&self.connection, root, authority, KeyKind::Certificate)?;
        let issued = workload::issue_certificate(
            pem(&signer.public)?,
            signer.private.expose(),
            &spiffe_id,
            now,
            Duration::from_secs(u64::from(lifetime)),
        )?;
        Ok(Certificate {
            spiffe_id,
            certificate: issued.certificate,
            key: issued.key.to_string(),
            bundle: bundle(&self.connection)?,
            expires_at_ms: issued.expires_at.as_ms(),
        })
    }
}

#[cfg(test)]
mod tests;
