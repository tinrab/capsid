use std::{str, time::Duration};

use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{Context, SealingKey, Value};
use capsid_identity::workload::{self, NewKey};
use capsid_model::{
    AuthorityEpoch, Instance,
    edge::{
        links::LinkClaims,
        passes::{PASS_TTL, PassClaims},
    },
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
const ROTATION_INTERVAL: Duration = Duration::from_hours(720);

// A retired key stays published until what it signed has expired, the passes
// of people last, with room for the verifiers' clock skew.
const RETIRED_MARGIN: Duration = Duration::from_mins(10);

const KINDS: [KeyKind; 2] = [KeyKind::Token, KeyKind::Certificate];

const SETTINGS: &str = "SELECT record FROM identity_settings WHERE id = 1";

const PUT_SETTINGS: &str = "
    INSERT INTO identity_settings (id, record) VALUES (1, ?1)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const LIST_IDENTITY_KEYS: &str = "
    SELECT id, kind, state, created_at, changed_at, expires_at FROM identity_keys
    ORDER BY kind, created_at";

const LIST_PUBLISHED_KEYS: &str =
    "SELECT id, public FROM identity_keys WHERE kind = ?1 ORDER BY created_at";

const ACTIVE_IDENTITY_KEY: &str = "
    SELECT id, public, envelope FROM identity_keys WHERE kind = ?1 AND state = 'active'";

const INSERT_IDENTITY_KEY: &str = "
    INSERT INTO identity_keys (id, kind, state, public, envelope, created_at, changed_at)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)";

const UPDATE_RETIRED_KEY: &str = "
    UPDATE identity_keys SET state = 'retired', changed_at = ?2, expires_at = ?3
    WHERE kind = ?1 AND state = 'active'";

const UPDATE_ACTIVE_KEY: &str =
    "UPDATE identity_keys SET state = 'active', changed_at = ?2 WHERE id = ?1";

const DELETE_RETIRED_KEYS: &str =
    "DELETE FROM identity_keys WHERE state = 'retired' AND expires_at <= ?1";

// A key's ID, stored as text.
fn key_id(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<Uuid> {
    let text: String = row.get(index)?;
    Uuid::parse_str(&text).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(index, Type::Text, Box::new(error))
    })
}

fn list_keys(connection: &Connection) -> Result<Vec<Key>> {
    records::rows(connection, LIST_IDENTITY_KEYS, [], |row| {
        Ok(Key {
            id: key_id(row, 0)?,
            kind: row.get(1)?,
            state: row.get(2)?,
            created_at: row.get(3)?,
            changed_at: row.get(4)?,
            until: row.get(5)?,
        })
    })
}

fn settings(connection: &Connection, authority: AuthorityEpoch) -> Result<Settings> {
    Ok(records::get(connection, SETTINGS, [])?
        .unwrap_or_else(|| Settings::defaults(authority.to_string())))
}

fn published(connection: &Connection, kind: KeyKind) -> Result<Vec<(Uuid, Vec<u8>)>> {
    records::rows(connection, LIST_PUBLISHED_KEYS, [kind], |row| {
        Ok((key_id(row, 0)?, row.get(1)?))
    })
}

// A workload CA certificate, which is published as PEM text.
fn pem(public: &[u8]) -> Result<&str> {
    str::from_utf8(public).map_err(|error| {
        StoreError::corrupt("stored workload CA certificate is corrupt").with_source(error)
    })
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
    authority: AuthorityEpoch,
    kind: KeyKind,
) -> Result<Signer> {
    let (id, public, envelope): (Uuid, Vec<u8>, Vec<u8>) =
        records::row(connection, ACTIVE_IDENTITY_KEY, [kind], |row| {
            Ok((key_id(row, 0)?, row.get(1)?, row.get(2)?))
        })?
        .ok_or_else(|| StoreError::busy("workload identity keys are not created yet"))?;
    let private = root
        .open(Context::identity_key(authority, id)?, &envelope)
        .map_err(|error| {
            StoreError::corrupt("stored identity key is corrupt").with_source(error)
        })?;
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
    authority: AuthorityEpoch,
    kind: KeyKind,
    state: KeyState,
    now: UnixMillis,
) -> Result<Uuid> {
    let id = Uuid::new_v4();
    let key = generate(kind, now)?;
    let envelope = root.seal(Context::identity_key(authority, id)?, &key.private)?;
    records::execute(
        connection,
        INSERT_IDENTITY_KEY,
        params![id.to_string(), kind, state, key.public, envelope, now],
    )?;
    Ok(id)
}

// Retires the active key of `kind` and puts `id` in its place.
fn activate(connection: &Connection, kind: KeyKind, id: Uuid, now: UnixMillis) -> Result<()> {
    let until = now + PASS_TTL + RETIRED_MARGIN;
    records::execute(connection, UPDATE_RETIRED_KEY, params![kind, now, until])?;
    records::update(
        connection,
        UPDATE_ACTIVE_KEY,
        params![id.to_string(), now],
        Resource::IdentityKey,
        id,
    )
}

fn attempt_claims(connection: &Connection, instance: &Instance) -> Result<AttemptClaims> {
    let project = projects::find(connection, instance.project)?;
    Ok(AttemptClaims {
        project: project.id,
        project_path: project.path,
        // Its environment would say whatever its spec does.
        workload: workloads::get_owner(connection, instance.id)?
            .map(|workload| workload.name.to_string()),
        function: functions::owning_runner(connection, instance.id)?
            .map(|runner| functions::name(connection, runner.function))
            .transpose()?,
        instance: instance.id,
        instance_name: instance.spec.name.as_str().to_owned(),
        attempt: instance.attempt,
        node: Some(instance.worker),
    })
}

// What the leader changes about the keys at `now`.
#[derive(Default)]
struct Plan {
    create: Vec<KeyKind>,

    rotate: Vec<KeyKind>,

    activate: Vec<(KeyKind, Uuid)>,

    delete_retired: bool,
}

impl Plan {
    fn of(keys: &[Key], now: UnixMillis) -> Self {
        let mut plan = Self {
            delete_retired: keys
                .iter()
                .any(|key| key.until.is_some_and(|until| until <= now)),
            ..Self::default()
        };
        for kind in KINDS {
            let active = keys
                .iter()
                .find(|key| key.kind == kind && key.state == KeyState::Active);
            let next = keys
                .iter()
                .find(|key| key.kind == kind && key.state == KeyState::Next);
            match (active, next) {
                (None, None) => plan.create.push(kind),
                (None, Some(next)) => plan.activate.push((kind, next.id)),
                (Some(_), Some(next)) if next.created_at + PUBLISH_DELAY <= now => {
                    plan.activate.push((kind, next.id));
                }
                (Some(active), None) if active.changed_at + ROTATION_INTERVAL <= now => {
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
            && !self.delete_retired
    }
}

impl ControllerStore {
    pub fn put_identity_settings(&mut self, update: &SettingsUpdate) -> Result<Settings> {
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        let mut settings = settings(&tx, authority)?;
        update.apply(&mut settings)?;
        records::execute(&tx, PUT_SETTINGS, [records::encode(&settings)?])?;
        tx.commit()?;
        Ok(settings)
    }

    pub fn inspect_identity(&self) -> Result<Status> {
        let tx = self.connection.snapshot()?;
        Ok(Status {
            settings: settings(&tx, self.authority_epoch())?,
            keys: list_keys(&tx)?,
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
        let settings = settings(&self.connection, self.authority_epoch())?;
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
        let plan = Plan::of(&list_keys(&self.connection)?, now);
        if plan.is_empty() {
            return Ok(false);
        }

        let authority = self.authority_epoch();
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

        if plan.delete_retired {
            records::execute(&tx, DELETE_RETIRED_KEYS, [now])?;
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
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        let existing = list_keys(&tx)?;
        for kind in KINDS {
            if request.kind.is_some_and(|named| named != kind) {
                continue;
            }

            let next = existing
                .iter()
                .find(|key| key.kind == kind && key.state == KeyState::Next)
                .map(|key| key.id);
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
        self.inspect_identity()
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
        let authority = self.authority_epoch();
        let tx = self.connection.snapshot()?;
        let settings = settings(&tx, authority)?;
        let lifetime = settings.lifetime_ms(request.lifetime_ms)?;
        let attempt = attempt_claims(&tx, instance)?;
        let signer = signer(&tx, root, authority, KeyKind::Token)?;
        let issued_at = now.as_secs();
        let expires_at = now.after(lifetime).as_secs();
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
            expires_at: UnixMillis::from_secs(expires_at),
        })
    }

    pub(crate) fn sign_pass(&self, root: &SealingKey, claims: &PassClaims) -> Result<String> {
        let Signer { id, private, .. } = self.token_signer(root)?;
        Ok(workload::sign_pass(
            private.expose(),
            &id.to_string(),
            claims,
        )?)
    }

    pub(crate) fn sign_link(&self, root: &SealingKey, claims: &LinkClaims) -> Result<String> {
        let Signer { id, private, .. } = self.token_signer(root)?;
        Ok(workload::sign_link(
            private.expose(),
            &id.to_string(),
            claims,
        )?)
    }

    fn token_signer(&self, root: &SealingKey) -> Result<Signer> {
        let authority = self.authority_epoch();
        signer(&self.connection, root, authority, KeyKind::Token)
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
        let authority = self.authority_epoch();
        let tx = self.connection.snapshot()?;
        let settings = settings(&tx, authority)?;
        let lifetime = settings.lifetime_ms(request.lifetime_ms)?;
        let spiffe_id = attempt_claims(&tx, instance)?.spiffe_id(&settings.trust_domain);
        let signer = signer(&tx, root, authority, KeyKind::Certificate)?;
        let issued = workload::issue_certificate(
            pem(&signer.public)?,
            signer.private.expose(),
            &spiffe_id,
            now,
            Duration::from_millis(lifetime),
        )?;
        Ok(Certificate {
            spiffe_id,
            certificate: issued.certificate,
            key: issued.key.to_string(),
            bundle: bundle(&tx)?,
            expires_at: issued.expires_at,
        })
    }
}

#[cfg(test)]
mod tests;
