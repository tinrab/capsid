use std::time::Duration;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_host::secret::{Context, Keyring, SealingKey, Value};
use capsid_identity::{
    project_ca::{self, LeafSpec},
    ssh,
};
use capsid_model::{
    AuthorityId, RequestId, Valid,
    ca::{
        self, Authority, AuthoritySpec, AuthorityUpdate, CertificateKind, Kind, MAX_AUTHORITIES,
        Root, SignRequest, Signed,
    },
    time::UnixMillis,
};
use capsid_protocol::identity::{IssueRequest, Issued};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    controller::{
        ControllerStore, access,
        keyring::{SealedKeys, Slot, sealed_keys},
        projects::quota,
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const LIST_AUTHORITIES: &str = concat!(
    "
    SELECT record FROM authorities
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY name"
);

const COUNT_AUTHORITIES: &str = "SELECT COUNT(*) FROM authorities WHERE project = ?1";

const INSERT_AUTHORITY: &str =
    "INSERT INTO authorities (id, project, name, record) VALUES (?1, ?2, ?3, ?4)";

const UPDATE_AUTHORITY: &str = "UPDATE authorities SET record = ?2 WHERE id = ?1";

const DELETE_AUTHORITY: &str = "DELETE FROM authorities WHERE id = ?1";

// The key of an authority's newest root alone; the older ones never sign.
pub(crate) const AUTHORITY_KEYS: SealedKeys<AuthorityId> = sealed_keys!(
    "authority_keys",
    "authority",
    "root",
    |epoch, slot, generation| {
        Context::ca_key(epoch, slot.project, slot.id, slot.version, generation)
    }
);

named::named!(Authority {
    id: AuthorityId,
    resource: Authority,
    table: "authorities"
});

// Rotating again makes another root, so a retry answers with the authority
// that the first try rotated.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Rotation {
    target: String,

    authority: AuthorityId,
}

fn insert(connection: &Connection, authority: &Authority) -> Result<()> {
    records::execute(
        connection,
        INSERT_AUTHORITY,
        params![
            authority.id,
            authority.project,
            authority.name,
            records::encode(authority)?
        ],
    )?;
    Ok(())
}

fn update(connection: &Connection, authority: &Authority) -> Result<()> {
    records::update(
        connection,
        UPDATE_AUTHORITY,
        params![authority.id, records::encode(authority)?],
        Resource::Authority,
        &authority.name,
    )
}

// Makes root `number`, and answers with its private key.
fn generate_root(
    authority: &Authority,
    number: u32,
    now: UnixMillis,
) -> Result<(Root, Zeroizing<Vec<u8>>)> {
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
    let root = Root {
        number,
        certificate,
        created_at: now,
        expires_at,
        trusted_until: None,
    };
    Ok((root, key))
}

// Seals the key of root `number` under the project's newest data key, in
// place of the previous root's key, which never signs again.
fn put_root_key(
    connection: &Connection,
    sealing: &SealingKey,
    epoch: Uuid,
    authority: &Authority,
    number: u32,
    key: &[u8],
) -> Result<()> {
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
        key,
    )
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
        let epoch = self.authority_epoch().uuid();
        let tx = self.connection.write()?;
        named::ensure_free::<Authority>(&tx, project, spec.name.as_str())?;
        quota::admit_counted(
            &tx,
            self.home,
            project,
            COUNT_AUTHORITIES,
            MAX_AUTHORITIES,
            "certificate authorities",
        )?;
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
        let (root, key) = generate_root(&authority, 1, now)?;
        authority.roots.push(root);
        insert(&tx, &authority)?;
        put_root_key(&tx, &sealing, epoch, &authority, 1, &key)?;
        tx.commit()?;
        Ok(authority)
    }

    pub fn list_cas(&self) -> Result<Vec<Authority>> {
        records::list(&self.connection, LIST_AUTHORITIES, [self.scope.glob()])
    }

    pub fn find_ca(&self, target: impl Into<Target<AuthorityId>>) -> Result<Authority> {
        named::find_named(&self.connection, self.scope, target)
    }

    // A new root signs from now on. The previous one stays in the bundle
    // until the last leaf it could have signed expires.
    pub fn rotate_ca(
        &mut self,
        keyring: &Keyring,
        target: impl Into<Target<AuthorityId>>,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<Authority> {
        let target = target.into();
        let sealing = keyring.root()?;
        let epoch = self.authority_epoch().uuid();
        let tx = self.connection.write()?;
        let rotated = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Authority,
            request,
            |old: Rotation| {
                target
                    .matches(&old.authority, &old.target)
                    .then_some(old.authority)
            },
        )?;
        if let Some(authority) = rotated {
            return named::find_id(&tx, &authority);
        }

        let mut authority: Authority = named::find_named(&tx, self.scope, &target)?;
        let number = authority.root()?.number + 1;
        let trusted_until = now.after(authority.max_lifetime_ms);
        for root in &mut authority.roots {
            if root.trusted_until.is_none() {
                root.trusted_until = Some(trusted_until);
            }
        }

        let (root, key) = generate_root(&authority, number, now)?;
        put_root_key(&tx, &sealing, epoch, &authority, number, &key)?;
        authority.roots.insert(0, root);
        authority.retire(now);
        authority.rotated_at = now;
        update(&tx, &authority)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Authority,
            request,
            &Rotation {
                target: target.to_string(),
                authority: authority.id,
            },
            now,
        )?;
        tx.commit()?;
        Ok(authority)
    }

    pub fn update_ca(
        &mut self,
        target: impl Into<Target<AuthorityId>>,
        change: &AuthorityUpdate,
    ) -> Result<Authority> {
        let tx = self.connection.write()?;
        let mut authority: Authority = named::find_named(&tx, self.scope, target)?;
        change.apply(&mut authority)?;
        update(&tx, &authority)?;
        tx.commit()?;
        Ok(authority)
    }

    pub fn remove_ca(&mut self, target: impl Into<Target<AuthorityId>>) -> Result<Authority> {
        let tx = self.connection.write()?;
        let authority: Authority = named::find_named(&tx, self.scope, target)?;
        access::remove_ssh_authority(&tx, authority.id)?;
        AUTHORITY_KEYS.delete(&tx, authority.id)?;
        records::execute(&tx, DELETE_AUTHORITY, [authority.id])?;
        tx.commit()?;
        Ok(authority)
    }

    // A leaf of an authority in `scope`, signed on the leader; neither the leaf nor its key is stored.
    pub fn issue_ca_certificate(
        &self,
        keyring: &Keyring,
        scope: Scope,
        target: impl Into<Target<AuthorityId>>,
        request: &IssueRequest,
        now: UnixMillis,
    ) -> Result<Issued> {
        let tx = self.connection.snapshot()?;
        let authority: Authority = named::find_named(&tx, scope, target)?;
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
        let epoch = self.authority_epoch().uuid();
        let key = open_key(&tx, &sealing, epoch, &authority)?;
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
            expires_at: leaf.expires_at,
        })
    }

    // An SSH certificate of an authority in `scope`: a user's, for principals the authority allows, or a host's, for names
    // under its domains.
    pub fn sign_ca_ssh_certificate(
        &self,
        keyring: &Keyring,
        scope: Scope,
        target: impl Into<Target<AuthorityId>>,
        kind: CertificateKind,
        request: &SignRequest,
        now: UnixMillis,
    ) -> Result<Signed> {
        let tx = self.connection.snapshot()?;
        let authority: Authority = named::find_named(&tx, scope, target)?;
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
        let epoch = self.authority_epoch().uuid();
        let key = open_key(&tx, &sealing, epoch, &authority)?;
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
            expires_at: certificate.expires_at,
        })
    }

    pub fn ca_bundle(
        &self,
        scope: Scope,
        target: impl Into<Target<AuthorityId>>,
        now: UnixMillis,
    ) -> Result<String> {
        let authority: Authority = named::find_named(&self.connection, scope, target)?;
        Ok(authority.bundle(now))
    }
}

#[cfg(test)]
mod tests;
