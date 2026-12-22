use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    SessionId,
    oauth::{
        Authorization, Client, MAX_REGISTRATIONS, MAX_REQUESTS, MAX_REQUESTS_PER_ADDRESS,
        REGISTRATION_TTL_MS,
    },
    oidc::Session,
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::controller::{ControllerStore, sessions};

const DELETE_EXPIRED_REQUESTS: &str = "DELETE FROM oauth_requests WHERE expires_at <= ?1";

const COUNT_REQUESTS: &str = "SELECT COUNT(*) FROM oauth_requests";

const COUNT_PEER_REQUESTS: &str = "SELECT COUNT(*) FROM oauth_requests WHERE peer IS ?1";

const INSERT_REQUEST: &str = "
    INSERT INTO oauth_requests (id, state_sha256, code_sha256, peer, expires_at, record)
    VALUES (?1, NULL, NULL, ?2, ?3, ?4)";

const REQUEST_BY_HANDLE: &str =
    "SELECT id, record FROM oauth_requests WHERE id = ?1 AND expires_at > ?2";

const REQUEST_BY_STATE: &str =
    "SELECT id, record FROM oauth_requests WHERE state_sha256 = ?1 AND expires_at > ?2";

const REQUEST_BY_CODE: &str =
    "SELECT id, record FROM oauth_requests WHERE code_sha256 = ?1 AND expires_at > ?2";

const UPDATE_REQUEST: &str = "
    UPDATE oauth_requests
    SET state_sha256 = IFNULL(?2, state_sha256), code_sha256 = IFNULL(?3, code_sha256),
        expires_at = ?4, record = ?5
    WHERE id = ?1";

const DELETE_REQUEST: &str = "DELETE FROM oauth_requests WHERE id = ?1";

const REFRESH_TOKEN_BY_SHA256: &str =
    "SELECT session, current FROM oauth_refresh_tokens WHERE sha256 = ?1";

const INSERT_REFRESH_TOKEN: &str =
    "INSERT INTO oauth_refresh_tokens (sha256, session, current) VALUES (?1, ?2, 1)";

const RETIRE_REFRESH_TOKENS: &str =
    "UPDATE oauth_refresh_tokens SET current = 0 WHERE session = ?1";

const DELETE_UNUSED_CLIENTS: &str = "DELETE FROM oauth_clients WHERE used_at <= ?1";

const COUNT_CLIENTS: &str = "SELECT COUNT(*) FROM oauth_clients";

// Anyone may register, so a full table gives up the client that was unused
// for longest and that no session belongs to, instead of refusing every new one.
const DELETE_IDLEST_CLIENT: &str = "
    DELETE FROM oauth_clients
    WHERE (SELECT COUNT(*) FROM oauth_clients) >= ?1 AND id = (
        SELECT id FROM oauth_clients
        WHERE id NOT IN (
            SELECT json_extract(record, '$.grant.client') FROM sessions
            WHERE json_extract(record, '$.grant.client') IS NOT NULL
        )
        ORDER BY used_at, id LIMIT 1
    )";

const INSERT_CLIENT: &str = "INSERT INTO oauth_clients (id, used_at, record) VALUES (?1, ?2, ?3)";

const CLIENT_BY_ID: &str = "SELECT record FROM oauth_clients WHERE id = ?1";

const UPDATE_CLIENT_USE: &str = "UPDATE oauth_clients SET used_at = ?2 WHERE id = ?1";

// What a pending sign-in is found by: the SHA-256 of its handle, of the state
// the provider sends back, or of the code the client redeems.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignInKey {
    Handle,
    State,
    Code,
}

impl SignInKey {
    fn sql(self) -> &'static str {
        match self {
            Self::Handle => REQUEST_BY_HANDLE,
            Self::State => REQUEST_BY_STATE,
            Self::Code => REQUEST_BY_CODE,
        }
    }
}

// A pending sign-in and the ID it is kept under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingSignIn {
    pub id: String,

    pub authorization: Authorization,
}

// What changes with a step of a pending sign-in.
#[derive(Debug, Clone)]
pub struct SignInStep<'a> {
    pub state_sha256: Option<&'a str>,

    pub code_sha256: Option<&'a str>,
}

// How a refresh token turned out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refreshed {
    Renewed(Box<Session>),

    // An older token of the session came back: someone else may hold it, so
    // the session ends.
    Reused,

    Unknown,
}

// The new secrets of a refreshed session.
#[derive(Debug, Clone, Copy)]
pub struct Rotation<'a> {
    pub client: &'a str,

    pub secret_sha256: &'a str,

    pub refresh_sha256: &'a str,

    pub access_expires_at: UnixMillis,
}

fn get_pending(
    connection: &Connection,
    lookup: SignInKey,
    digest: &str,
    now: UnixMillis,
) -> Result<Option<PendingSignIn>> {
    let row: Option<(String, String)> =
        records::row(connection, lookup.sql(), params![digest, now], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    row.map(|(id, record)| {
        Ok(PendingSignIn {
            id,
            authorization: records::decode(&record)?,
        })
    })
    .transpose()
}

pub(crate) fn add_refresh(connection: &Connection, session: SessionId, sha256: &str) -> Result<()> {
    records::execute(connection, INSERT_REFRESH_TOKEN, params![sha256, session])?;
    Ok(())
}

impl ControllerStore {
    // Keeps a new sign-in in a browser, dropping those that expired; a full
    // table, or one with too many from the same address, refuses it.
    pub fn open_authorization(
        &mut self,
        id: &str,
        authorization: &Authorization,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(&tx, DELETE_EXPIRED_REQUESTS, [now])?;
        records::ensure_capacity(&tx, COUNT_REQUESTS, [], MAX_REQUESTS, || {
            StoreError::busy(format!(
                "a cluster has at most {MAX_REQUESTS} sign-ins in browsers at once"
            ))
        })?;
        records::ensure_capacity(
            &tx,
            COUNT_PEER_REQUESTS,
            [&authorization.peer],
            MAX_REQUESTS_PER_ADDRESS,
            || {
                StoreError::busy(format!(
                    "an address has at most {MAX_REQUESTS_PER_ADDRESS} sign-ins in browsers at once"
                ))
            },
        )?;
        records::execute(
            &tx,
            INSERT_REQUEST,
            params![
                id,
                authorization.peer,
                authorization.expires_at,
                records::encode(authorization)?
            ],
        )?;
        tx.commit()
    }

    pub fn get_authorization(
        &self,
        lookup: SignInKey,
        digest: &str,
        now: UnixMillis,
    ) -> Result<Option<PendingSignIn>> {
        get_pending(&self.connection, lookup, digest, now)
    }

    pub fn update_authorization(
        &mut self,
        pending: &PendingSignIn,
        step: &SignInStep<'_>,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        records::update(
            &tx,
            UPDATE_REQUEST,
            params![
                pending.id,
                step.state_sha256,
                step.code_sha256,
                pending.authorization.expires_at,
                records::encode(&pending.authorization)?
            ],
            Resource::SignIn,
            "a sign-in in a browser",
        )?;
        tx.commit()
    }

    pub fn remove_authorization(&mut self, id: &str) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(&tx, DELETE_REQUEST, [id])?;
        tx.commit()
    }

    // The sign-in a code belongs to, which the code ends: a code works once.
    pub fn redeem_code(
        &mut self,
        code_sha256: &str,
        now: UnixMillis,
    ) -> Result<Option<Authorization>> {
        let tx = self.connection.write()?;
        let pending = get_pending(&tx, SignInKey::Code, code_sha256, now)?;
        if let Some(pending) = &pending {
            records::execute(&tx, DELETE_REQUEST, [&pending.id])?;
        }

        tx.commit()?;
        Ok(pending.map(|pending| pending.authorization))
    }

    // Gives a session a new access token and refresh token for the current
    // refresh token; an old one ends the session.
    pub fn refresh_session(
        &mut self,
        refresh_sha256: &str,
        rotation: Rotation<'_>,
        now: UnixMillis,
    ) -> Result<Refreshed> {
        let tx = self.connection.write()?;
        let row: Option<(SessionId, bool)> =
            records::row(&tx, REFRESH_TOKEN_BY_SHA256, [refresh_sha256], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?;
        let Some((id, current)) = row else {
            return Ok(Refreshed::Unknown);
        };
        let Some(mut session) = sessions::get(&tx, id)? else {
            return Ok(Refreshed::Unknown);
        };
        if !current {
            if session.revoked_at.is_none() {
                session.revoked_at = Some(now);
                sessions::update_session(&tx, &session, None)?;
            }

            tx.commit()?;
            return Ok(Refreshed::Reused);
        }

        let granted = session
            .grant
            .as_ref()
            .is_some_and(|grant| grant.client == rotation.client);
        if !granted || !session.usable(now) {
            return Ok(Refreshed::Unknown);
        }

        session.access_expires_at = Some(rotation.access_expires_at.min(session.expires_at));
        sessions::update_session(&tx, &session, Some(rotation.secret_sha256))?;
        records::execute(&tx, RETIRE_REFRESH_TOKENS, [id])?;
        add_refresh(&tx, id, rotation.refresh_sha256)?;
        tx.commit()?;
        Ok(Refreshed::Renewed(Box::new(session)))
    }

    // The session a refresh token belongs to, current or not.
    pub fn get_refresh_token_session(&self, refresh_sha256: &str) -> Result<Option<SessionId>> {
        records::row(
            &self.connection,
            REFRESH_TOKEN_BY_SHA256,
            [refresh_sha256],
            |row| row.get(0),
        )
    }

    // Keeps a client that registered, dropping those unused for longer than
    // a registration lasts, and in a full table the one unused for longest.
    pub fn register_client(&mut self, client: &Client, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(
            &tx,
            DELETE_UNUSED_CLIENTS,
            [now.before(REGISTRATION_TTL_MS)],
        )?;
        records::execute(&tx, DELETE_IDLEST_CLIENT, [MAX_REGISTRATIONS])?;
        records::ensure_capacity(&tx, COUNT_CLIENTS, [], MAX_REGISTRATIONS, || {
            StoreError::quota_exceeded(format!(
                "a cluster keeps at most {MAX_REGISTRATIONS} registered clients"
            ))
        })?;
        records::execute(
            &tx,
            INSERT_CLIENT,
            params![client.id, now, records::encode(client)?],
        )?;
        tx.commit()
    }

    // Notes that somebody signs in through a registered client, and returns it.
    pub fn use_client(&mut self, id: &str, now: UnixMillis) -> Result<Option<Client>> {
        let tx = self.connection.write()?;
        let client: Option<Client> = records::get(&tx, CLIENT_BY_ID, [id])?;
        if client.is_some() {
            records::execute(&tx, UPDATE_CLIENT_USE, params![id, now])?;
        }

        tx.commit()?;
        Ok(client)
    }
}

#[cfg(test)]
mod tests;
