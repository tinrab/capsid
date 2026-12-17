use std::slice;

use capsid_core::millis;
use capsid_database::{Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey, Value};
use capsid_identity::ssh;
use capsid_model::{
    ca::{Authority, CertificateKind, Kind, Signed},
    oidc::Session,
    time::UnixMillis,
};
use rusqlite::{OptionalExtension as _, params};
use uuid::Uuid;

use crate::controller::ControllerStore;

const KEY: &str = "SELECT key, public_key, envelope FROM ssh_gateway_keys WHERE role = ?1";

const PUBLIC_KEY: &str = "SELECT public_key FROM ssh_gateway_keys WHERE role = ?1";

const PUT_KEY: &str =
    "INSERT INTO ssh_gateway_keys (role, key, public_key, envelope) VALUES (?1, ?2, ?3, ?4)";

const AUTHORITIES: &str = "SELECT record FROM authorities ORDER BY id";

// The keys of the SSH gateway: the host key every controller presents, and
// the authority key that certifies people's sessions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Host,
    SignIn,
}

impl Role {
    const ALL: [Self; 2] = [Self::Host, Self::SignIn];

    fn name(self) -> &'static str {
        match self {
            Self::Host => "host",
            Self::SignIn => "sign_in",
        }
    }

    fn comment(self) -> &'static str {
        match self {
            Self::Host => "capsid-ssh-gateway",
            Self::SignIn => "capsid-sign-in",
        }
    }

    fn context(self, authority: Uuid, key: Uuid) -> capsid_host::Result<Context> {
        match self {
            Self::Host => Context::ssh_host_key(authority, key),
            Self::SignIn => Context::sign_in_ssh_key(authority, key),
        }
    }
}

// A key of the SSH gateway: its public key as an `authorized_keys` line, and
// the private key in PKCS#8.
pub struct GatewayKey {
    pub public_key: String,

    pub key: Value,
}

// The algorithm and key of an OpenSSH public key line, without its comment.
fn key_of(line: &str) -> Option<(&str, &str)> {
    let mut fields = line.split_whitespace();
    Some((fields.next()?, fields.next()?))
}

impl ControllerStore {
    // Makes the gateway's keys it has not got yet; true when it made one.
    pub fn ensure_ssh_gateway_keys(&mut self, root: &SealingKey) -> Result<bool> {
        let authority = self.authority_epoch()?.uuid();
        let tx = self.connection.write()?;
        let mut made = false;
        for role in Role::ALL {
            if records::exists(
                &tx,
                "SELECT EXISTS(SELECT 1 FROM ssh_gateway_keys WHERE role = ?1)",
                [role.name()],
            )? {
                continue;
            }

            let key = ssh::generate_root(role.comment())?;
            let id = Uuid::new_v4();
            let envelope = root.seal(role.context(authority, id)?, &key.key)?;
            records::execute(
                &tx,
                PUT_KEY,
                params![
                    role.name(),
                    id.to_string(),
                    key.public_key.trim_end(),
                    envelope
                ],
            )?;
            made = true;
        }

        tx.commit()?;
        Ok(made)
    }

    pub fn ssh_host_public_key(&self) -> Result<Option<String>> {
        self.gateway_public_key(Role::Host)
    }

    // `None` until the leader has made it.
    pub fn ssh_host_key(&self, keyring: &Keyring) -> Result<Option<GatewayKey>> {
        self.gateway_key(keyring, Role::Host)
    }

    // The key of the authority that certifies sessions, as an OpenSSH public
    // key line.
    pub fn sign_in_ssh_public_key(&self) -> Result<Option<String>> {
        self.gateway_public_key(Role::SignIn)
    }

    // Whether `signing_key`, an OpenSSH public key line, is the sign-in
    // authority's.
    pub fn is_sign_in_ssh_key(&self, signing_key: &str) -> Result<bool> {
        let authority = self.gateway_public_key(Role::SignIn)?;
        Ok(authority.is_some_and(|authority| {
            key_of(&authority).is_some() && key_of(&authority) == key_of(signing_key)
        }))
    }

    // A user certificate for a session's person, with the session's ID as
    // its key ID, that ends when the session does.
    pub fn sign_session_ssh_certificate(
        &self,
        keyring: &Keyring,
        session: &Session,
        public_key: &str,
        now: UnixMillis,
    ) -> Result<Signed> {
        let authority = self.gateway_key(keyring, Role::SignIn)?.ok_or_else(|| {
            StoreError::busy("the leader has not made the sign-in SSH authority yet")
        })?;
        let certificate = ssh::sign(
            authority.key.expose(),
            &ssh::CertificateSpec {
                kind: CertificateKind::User,
                public_key,
                key_id: &session.id.to_string(),
                principals: slice::from_ref(&session.person),
                lifetime_ms: millis(session.expires_at.duration_since(now)),
                now,
            },
        )?;
        Ok(Signed {
            certificate: certificate.line,
            expires_at_ms: certificate.expires_at.as_ms(),
        })
    }

    fn gateway_public_key(&self, role: Role) -> Result<Option<String>> {
        Ok(self
            .connection
            .prepare_cached(PUBLIC_KEY)?
            .query_row([role.name()], |row| row.get::<_, String>(0))
            .optional()?)
    }

    fn gateway_key(&self, keyring: &Keyring, role: Role) -> Result<Option<GatewayKey>> {
        let stored = self
            .connection
            .prepare_cached(KEY)?
            .query_row([role.name()], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                ))
            })
            .optional()?;
        let Some((id, public_key, envelope)) = stored else {
            return Ok(None);
        };
        let id: Uuid = id.parse().map_err(|error| {
            StoreError::corrupt("an SSH gateway key's ID is not a UUID").with_source(error)
        })?;
        let authority = self.authority_epoch()?.uuid();
        let key = keyring
            .root()?
            .open(role.context(authority, id)?, &envelope)
            .map_err(|error| {
                StoreError::corrupt("a stored SSH gateway key is corrupt").with_source(error)
            })?;
        Ok(Some(GatewayKey { public_key, key }))
    }

    // The SSH authority, in any project, of which a root still trusted at
    // `now` has `signing_key`, an OpenSSH public key line.
    pub fn find_ssh_authority(
        &self,
        signing_key: &str,
        now: UnixMillis,
    ) -> Result<Option<Authority>> {
        let Some(wanted) = key_of(signing_key) else {
            return Ok(None);
        };
        let authorities: Vec<Authority> = records::list(&self.connection, AUTHORITIES, [])?;
        Ok(authorities.into_iter().find(|authority| {
            authority.kind == Kind::Ssh
                && authority
                    .trusted_roots(now)
                    .any(|root| key_of(&root.certificate) == Some(wanted))
        }))
    }
}

#[cfg(test)]
mod tests;
