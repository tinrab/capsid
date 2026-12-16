use capsid_core::units::{MINUTE_MS, SECOND_MS};
use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey, Value};
use capsid_identity::{
    project_ca::{self, LeafSpec},
    ssh,
};
use capsid_model::{
    AuthorityId, ProjectId, Valid,
    ca::{
        self, Authority, AuthoritySpec, AuthorityUpdate, CertificateKind, Kind, MAX_AUTHORITIES,
        Root, SignRequest, Signed,
    },
    time::UnixMillis,
};
use capsid_protocol::identity::{IssueRequest, Issued};
use rusqlite::{Connection, params};
use uuid::Uuid;

use crate::{
    controller::{
        ControllerStore,
        keyring::{current_project_key, project_key},
    },
    scope::in_scope,
};

// A certificate starts this long before it is signed, for clocks behind the
// leader's.
const CLOCK_SKEW_MS: u64 = 5 * MINUTE_MS;

const BY_TARGET: &str =
    "SELECT record FROM authorities WHERE project = ?1 AND (id = ?2 OR name = ?2)";

const LIST: &str = concat!(
    "
    SELECT record FROM authorities
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY name"
);

const COUNT: &str = "SELECT COUNT(*) FROM authorities WHERE project = ?1";

const NAME_TAKEN: &str =
    "SELECT EXISTS(SELECT 1 FROM authorities WHERE project = ?1 AND name = ?2)";

const PUT: &str = "
    INSERT INTO authorities (id, project, name, record) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const REMOVE: &str = "DELETE FROM authorities WHERE id = ?1";

const KEY: &str = "SELECT root, generation, envelope FROM authority_keys WHERE authority = ?1";

const PUT_KEY: &str = "
    INSERT INTO authority_keys (authority, root, project, generation, envelope)
    VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(authority) DO UPDATE SET
        root = excluded.root, generation = excluded.generation, envelope = excluded.envelope";

const REMOVE_KEY: &str = "DELETE FROM authority_keys WHERE authority = ?1";

// Root keys sealed under an older key of their project than its newest.
const STALE: &str = "
    SELECT authority, root, project, generation, envelope FROM authority_keys a
    WHERE generation < (SELECT MAX(generation) FROM project_keys k WHERE k.project = a.project)
    LIMIT ?1";

pub(crate) const COUNT_STALE: &str = "
    SELECT COUNT(*) FROM authority_keys a
    WHERE generation < (SELECT MAX(generation) FROM project_keys k WHERE k.project = a.project)";

pub(crate) fn by_target(
    connection: &Connection,
    project: ProjectId,
    target: &str,
) -> Result<Authority> {
    records::get(connection, BY_TARGET, params![project, target])?
        .ok_or_else(|| StoreError::missing(Resource::Authority, target))
}

fn put(connection: &Connection, authority: &Authority) -> Result<()> {
    records::execute(
        connection,
        PUT,
        params![
            authority.id,
            authority.project,
            authority.name,
            records::encode(authority)?
        ],
    )?;
    Ok(())
}

fn context(
    epoch: Uuid,
    project: ProjectId,
    authority: AuthorityId,
    root: u32,
    generation: u64,
) -> Result<Context> {
    Ok(Context::ca_key(
        epoch,
        project.as_uuid(),
        authority.as_uuid(),
        u64::from(root),
        generation,
    )?)
}

// Makes root `number` and seals its key under the project's newest data
// key, in place of the previous root's key, which never signs again.
fn add_root(
    connection: &Connection,
    sealing: &SealingKey,
    epoch: Uuid,
    authority: &Authority,
    number: u32,
    now: UnixMillis,
) -> Result<Root> {
    let (certificate, key, expires_at) = match authority.kind {
        Kind::Tls => {
            let made = project_ca::generate_root(authority.name.as_str(), &authority.domains, now)?;
            (made.certificate, made.key, made.expires_at)
        }
        // An SSH key doesn't expire; it is trusted until a rotation retires it.
        Kind::Ssh => {
            let made = ssh::generate_authority(&format!("capsid-ca-{}", authority.name))?;
            (made.public, made.private, UnixMillis::from_ms(u64::MAX))
        }
    };
    let (generation, sealer) = current_project_key(connection, sealing, epoch, authority.project)?;
    let envelope = sealer.seal(
        context(epoch, authority.project, authority.id, number, generation)?,
        &key,
    )?;
    records::execute(
        connection,
        PUT_KEY,
        params![
            authority.id,
            number,
            authority.project,
            generation,
            envelope
        ],
    )?;
    Ok(Root {
        number,
        certificate,
        created_at: now,
        expires_at,
        trusted_until: None,
    })
}

fn open_key(
    connection: &Connection,
    sealing: &SealingKey,
    epoch: Uuid,
    authority: &Authority,
) -> Result<Value> {
    let (root, generation, envelope) = records::row(connection, KEY, [authority.id], |row| {
        Ok((
            row.get::<_, u32>(0)?,
            row.get::<_, u64>(1)?,
            row.get::<_, Vec<u8>>(2)?,
        ))
    })?
    .ok_or_else(|| StoreError::corrupt("a stored authority key is missing"))?;
    Ok(
        project_key(connection, sealing, epoch, authority.project, generation)?.open(
            context(epoch, authority.project, authority.id, root, generation)?,
            &envelope,
        )?,
    )
}

// Moves a batch of root keys to their project's newest data key, for the
// keyring's rewrap. Returns how many it moved.
pub(crate) fn rewrap(
    connection: &Connection,
    sealing: &SealingKey,
    epoch: Uuid,
    batch: u32,
) -> Result<u64> {
    let stale: Vec<(AuthorityId, u32, ProjectId, u64, Vec<u8>)> =
        records::rows(connection, STALE, [batch], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })?;
    let mut moved = 0;
    for (authority, root, project, generation, envelope) in stale {
        let key = project_key(connection, sealing, epoch, project, generation)?.open(
            context(epoch, project, authority, root, generation)?,
            &envelope,
        )?;
        let (newest, sealer) = current_project_key(connection, sealing, epoch, project)?;
        let envelope = sealer.seal(
            context(epoch, project, authority, root, newest)?,
            key.expose(),
        )?;
        records::execute(
            connection,
            PUT_KEY,
            params![authority, root, project, newest, envelope],
        )?;
        moved += 1;
    }
    Ok(moved)
}

impl ControllerStore {
    pub fn create_ca(
        &mut self,
        keyring: &Keyring,
        spec: Valid<AuthoritySpec>,
        now: UnixMillis,
    ) -> Result<Authority> {
        let spec = spec.into_inner();
        let project = self.project();
        let sealing = keyring.root()?;
        let epoch = self.authority_epoch()?.uuid();
        let tx = self.connection.write()?;
        if records::exists(&tx, NAME_TAKEN, params![project, spec.name])? {
            return Err(StoreError::conflict(format!(
                "certificate authority {} exists already",
                spec.name
            )));
        }

        records::ensure_capacity(&tx, COUNT, [project], MAX_AUTHORITIES, || {
            StoreError::quota_exceeded(format!(
                "a project has at most {MAX_AUTHORITIES} certificate authorities"
            ))
        })?;
        let (default_lifetime_ms, max_lifetime_ms) = spec.lifetimes();
        let mut authority = Authority {
            id: AuthorityId::new(),
            project,
            name: spec.name,
            kind: spec.kind,
            domains: spec.domains,
            principals: spec.principals,
            default_lifetime_ms,
            max_lifetime_ms,
            roots: Vec::new(),
            created_at: now,
            rotated_at: now,
        };
        let root = add_root(&tx, &sealing, epoch, &authority, 1, now)?;
        authority.roots.push(root);
        put(&tx, &authority)?;
        tx.commit()?;
        Ok(authority)
    }

    pub fn list_cas(&self) -> Result<Vec<Authority>> {
        records::list(&self.connection, LIST, [self.scope.glob()])
    }

    pub fn find_ca(&self, target: &str) -> Result<Authority> {
        by_target(&self.connection, self.project(), target)
    }

    // A new root signs from now on. The previous one stays in the bundle
    // until the last leaf it could have signed expires.
    pub fn rotate_ca(
        &mut self,
        keyring: &Keyring,
        target: &str,
        now: UnixMillis,
    ) -> Result<Authority> {
        let sealing = keyring.root()?;
        let epoch = self.authority_epoch()?.uuid();
        let project = self.project();
        let tx = self.connection.write()?;
        let mut authority = by_target(&tx, project, target)?;
        let number = authority.root()?.number + 1;
        let trusted_until = now.after(authority.max_lifetime_ms);
        for root in &mut authority.roots {
            if root.trusted_until.is_none() {
                root.trusted_until = Some(trusted_until);
            }
        }

        let root = add_root(&tx, &sealing, epoch, &authority, number, now)?;
        authority.roots.insert(0, root);
        authority.retire(now);
        authority.rotated_at = now;
        put(&tx, &authority)?;
        tx.commit()?;
        Ok(authority)
    }

    pub fn update_ca(&mut self, target: &str, update: &AuthorityUpdate) -> Result<Authority> {
        let project = self.project();
        let tx = self.connection.write()?;
        let mut authority = by_target(&tx, project, target)?;
        authority.apply(update)?;
        put(&tx, &authority)?;
        tx.commit()?;
        Ok(authority)
    }

    pub fn remove_ca(&mut self, target: &str) -> Result<Authority> {
        let project = self.project();
        let tx = self.connection.write()?;
        let authority = by_target(&tx, project, target)?;
        records::execute(&tx, REMOVE_KEY, [authority.id])?;
        records::execute(&tx, REMOVE, [authority.id])?;
        tx.commit()?;
        Ok(authority)
    }

    // A leaf of the authority named `target` in the project, signed on the
    // leader; neither the leaf nor its key is stored.
    pub fn issue_certificate(
        &self,
        keyring: &Keyring,
        project: ProjectId,
        target: &str,
        request: &IssueRequest,
        now: UnixMillis,
    ) -> Result<Issued> {
        let authority = by_target(&self.connection, project, target)?;
        if authority.kind != Kind::Tls {
            return Err(StoreError::invalid(format!(
                "{} is an SSH authority; it signs keys with capsid ca sign",
                authority.name
            )));
        }

        let names = match &request.csr {
            Some(csr) => {
                ca::validate_csr(csr)?;
                if !request.names.is_empty() {
                    return Err(StoreError::invalid(
                        "a certificate request names its DNS names in its CSR",
                    ));
                }
                project_ca::requested_names(csr)?
            }
            None => request.names.clone(),
        };
        authority.check_names(&names)?;
        let lifetime_ms = authority.lifetime(
            request
                .lifetime_seconds
                .map(|seconds| u64::from(seconds) * SECOND_MS),
        )?;
        let sealing = keyring.root()?;
        let epoch = self.authority_epoch()?.uuid();
        let key = open_key(&self.connection, &sealing, epoch, &authority)?;
        let root = authority.root()?;
        let spec = LeafSpec {
            names: &names,
            lifetime_ms,
            now,
        };
        let leaf = match &request.csr {
            Some(csr) => project_ca::sign_request(&root.certificate, key.expose(), csr, &spec)?,
            None => project_ca::issue(&root.certificate, key.expose(), &spec)?,
        };
        Ok(Issued {
            certificate: leaf.certificate,
            key: leaf.key.map(|key| key.to_string()),
            bundle: authority.bundle(now),
            expires_at_ms: leaf.expires_at.as_ms(),
        })
    }

    // An SSH certificate of the authority named `target` in the project: a
    // user's, for principals the authority allows, or a host's, for names
    // under its domains.
    pub fn sign_ssh_certificate(
        &self,
        keyring: &Keyring,
        project: ProjectId,
        target: &str,
        kind: CertificateKind,
        request: &SignRequest,
        now: UnixMillis,
    ) -> Result<Signed> {
        let authority = by_target(&self.connection, project, target)?;
        if authority.kind != Kind::Ssh {
            return Err(StoreError::invalid(format!(
                "{} is a TLS authority; it issues certificates with capsid ca issue",
                authority.name
            )));
        }

        match kind {
            CertificateKind::User => authority.check_principals(&request.principals)?,
            CertificateKind::Host => authority.check_names(&request.principals)?,
        }

        let lifetime_ms = authority.lifetime(
            request
                .lifetime_seconds
                .map(|seconds| u64::from(seconds) * SECOND_MS),
        )?;
        let sealing = keyring.root()?;
        let epoch = self.authority_epoch()?.uuid();
        let key = open_key(&self.connection, &sealing, epoch, &authority)?;
        let valid_before = now.after(lifetime_ms);
        let certificate = ssh::sign(
            key.expose(),
            &ssh::CertificateSpec {
                kind,
                public_key: &request.public_key,
                key_id: &request.principals.join(","),
                principals: &request.principals,
                valid_after: now.before(CLOCK_SKEW_MS),
                valid_before,
            },
        )?;
        Ok(Signed {
            certificate,
            expires_at_ms: valid_before.as_ms(),
        })
    }

    pub fn ca_bundle(&self, project: ProjectId, target: &str, now: UnixMillis) -> Result<String> {
        Ok(by_target(&self.connection, project, target)?.bundle(now))
    }
}

#[cfg(test)]
mod tests;
