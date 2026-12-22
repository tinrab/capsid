use std::time::Duration;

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
        ControllerStore, access,
        keyring::{SealedKeys, Slot, sealed_keys},
    },
    scope::in_scope,
};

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

// The key of an authority's newest root alone; the older ones never sign.
pub(crate) const AUTHORITY_KEYS: SealedKeys<AuthorityId> = sealed_keys!(
    "authority_keys",
    "authority",
    "root",
    |epoch, slot, generation| {
        Context::ca_key(
            epoch,
            slot.project.as_uuid(),
            slot.id.as_uuid(),
            slot.version,
            generation,
        )
    }
);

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
            (made.certificate, made.key, Some(made.expires_at))
        }
        Kind::Ssh => {
            let made = ssh::generate_root(&format!("capsid-ca-{}", authority.name))?;
            (made.public_key, made.key, None)
        }
    };
    AUTHORITY_KEYS.delete(connection, authority.id)?;
    AUTHORITY_KEYS.insert(
        connection,
        Some(sealing),
        epoch,
        Slot {
            id: authority.id,
            version: u64::from(number),
            project: authority.project,
        },
        &key,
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
    AUTHORITY_KEYS
        .get(
            connection,
            Some(sealing),
            epoch,
            authority.id,
            u64::from(authority.root()?.number),
        )?
        .map(|(_, key)| key)
        .ok_or_else(|| StoreError::corrupt("a stored authority key is missing"))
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
        access::remove_ssh_authority(&tx, authority.id)?;
        AUTHORITY_KEYS.delete(&tx, authority.id)?;
        records::execute(&tx, REMOVE, [authority.id])?;
        tx.commit()?;
        Ok(authority)
    }

    // A leaf of the authority named `target` in the project, signed on the
    // leader; neither the leaf nor its key is stored.
    pub fn issue_ca_certificate(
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
        let ttl = Duration::from_millis(authority.lifetime(request.lifetime_seconds)?);
        let sealing = keyring.root()?;
        let epoch = self.authority_epoch()?.uuid();
        let key = open_key(&self.connection, &sealing, epoch, &authority)?;
        let root = authority.root()?;
        let spec = LeafSpec {
            names: &names,
            ttl,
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
    pub fn sign_ca_ssh_certificate(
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

        let ttl = Duration::from_millis(authority.lifetime(request.lifetime_seconds)?);
        let sealing = keyring.root()?;
        let epoch = self.authority_epoch()?.uuid();
        let key = open_key(&self.connection, &sealing, epoch, &authority)?;
        let certificate = ssh::sign(
            key.expose(),
            &ssh::CertificateSpec {
                kind,
                public_key: &request.public_key,
                key_id: &format!("{}:{}", authority.name, request.principals.join(",")),
                principals: &request.principals,
                ttl,
                now,
            },
        )?;
        Ok(Signed {
            certificate: certificate.line,
            expires_at_ms: certificate.expires_at.as_ms(),
        })
    }

    pub fn ca_bundle(&self, project: ProjectId, target: &str, now: UnixMillis) -> Result<String> {
        Ok(by_target(&self.connection, project, target)?.bundle(now))
    }
}

#[cfg(test)]
mod tests;
