use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    OidcId, SessionId,
    oidc::{MAX_SESSIONS_PER_PERSON, Session},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, oauth, tokens::same_digest},
    scope::in_scope,
};

const INSERT_SESSION: &str = "
    INSERT INTO sessions (id, provider, project, person, secret_sha256, expires_at, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";

const DIGEST_BY_ID: &str = "SELECT secret_sha256, record FROM sessions WHERE id = ?1";

const SESSION_BY_ID: &str = "SELECT record FROM sessions WHERE id = ?1";

const UPDATE_SESSION: &str =
    "UPDATE sessions SET record = ?2, secret_sha256 = IFNULL(?3, secret_sha256) WHERE id = ?1";

// A person's sessions, the oldest first.
const LIST_PERSON_SESSIONS: &str = "
    SELECT record FROM sessions WHERE provider = ?1 AND person = ?2
    ORDER BY json_extract(record, '$.created_at'), id";

const LIST_SESSIONS: &str = concat!(
    "
    SELECT record FROM sessions
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY json_extract(record, '$.created_at') DESC, id"
);

const DELETE_EXPIRED_SESSIONS: &str = "DELETE FROM sessions WHERE expires_at <= ?1";

const DELETE_PROVIDER_SESSIONS: &str = "DELETE FROM sessions WHERE provider = ?1";

const DELETE_EXPIRED_REFRESH_TOKENS: &str = "
    DELETE FROM oauth_refresh_tokens
    WHERE session IN (SELECT id FROM sessions WHERE expires_at <= ?1)";

const DELETE_PROVIDER_REFRESH_TOKENS: &str = "
    DELETE FROM oauth_refresh_tokens
    WHERE session IN (SELECT id FROM sessions WHERE provider = ?1)";

pub(crate) fn remove_provider(connection: &Connection, provider: OidcId) -> Result<()> {
    records::execute(connection, DELETE_PROVIDER_REFRESH_TOKENS, [provider])?;
    records::execute(connection, DELETE_PROVIDER_SESSIONS, [provider])?;
    Ok(())
}

pub(crate) fn get(connection: &Connection, id: SessionId) -> Result<Option<Session>> {
    records::get(connection, SESSION_BY_ID, [id])
}

pub(crate) fn find(connection: &Connection, id: SessionId) -> Result<Session> {
    get(connection, id)?.ok_or_else(|| StoreError::missing(Resource::Session, id))
}

// Writes a session's record, and with `secret_sha256` the digest of its new
// bearer.
pub(crate) fn update_session(
    connection: &Connection,
    session: &Session,
    secret_sha256: Option<&str>,
) -> Result<()> {
    records::update(
        connection,
        UPDATE_SESSION,
        params![session.id, records::encode(session)?, secret_sha256],
        Resource::Session,
        session.id,
    )
}

impl ControllerStore {
    // Opens a session, with the refresh token of a client's grant, dropping
    // expired ones, and revokes the person's oldest live sessions past the
    // limit; returns those it revoked.
    pub fn open_session(
        &mut self,
        session: &Session,
        secret_sha256: &str,
        refresh_sha256: Option<&str>,
    ) -> Result<Vec<Session>> {
        let now = session.created_at;
        let tx = self.connection.write()?;
        records::execute(&tx, DELETE_EXPIRED_REFRESH_TOKENS, [now])?;
        records::execute(&tx, DELETE_EXPIRED_SESSIONS, [now])?;
        records::execute(
            &tx,
            INSERT_SESSION,
            params![
                session.id,
                session.provider,
                session.project,
                session.person,
                secret_sha256,
                session.expires_at,
                records::encode(session)?
            ],
        )?;
        if let Some(refresh) = refresh_sha256 {
            oauth::add_refresh(&tx, session.id, refresh)?;
        }

        let live: Vec<Session> = records::list(
            &tx,
            LIST_PERSON_SESSIONS,
            params![session.provider, session.person],
        )?
        .into_iter()
        .filter(|old: &Session| old.usable(now))
        .collect();
        let mut revoked = Vec::new();
        for mut old in live.into_iter().rev().skip(MAX_SESSIONS_PER_PERSON) {
            old.revoked_at = Some(now);
            update_session(&tx, &old, None)?;
            revoked.push(old);
        }

        tx.commit()?;
        Ok(revoked)
    }

    // The session whose secret has this digest, if its access token still
    // works.
    pub fn authenticate_session(
        &self,
        id: SessionId,
        secret_sha256: &str,
        now: UnixMillis,
    ) -> Result<Option<Session>> {
        let row: Option<(String, String)> =
            records::row(&self.connection, DIGEST_BY_ID, [id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?;
        let Some((digest, record)) = row else {
            return Ok(None);
        };
        if !same_digest(&digest, secret_sha256) {
            return Ok(None);
        }

        let session: Session = records::decode(&record)?;
        Ok(session.accessible(now).then_some(session))
    }

    // A live session by ID, for the SSH gateway's certificates.
    pub fn live_session(&self, id: SessionId, now: UnixMillis) -> Result<Option<Session>> {
        Ok(get(&self.connection, id)?.filter(|session| session.usable(now)))
    }

    // The sessions of the projects in scope, with the cluster providers'
    // for `Scope::All`, the newest first.
    pub fn list_sessions(&self) -> Result<Vec<Session>> {
        records::list(&self.connection, LIST_SESSIONS, [self.scope.glob()])
    }

    pub fn person_sessions(&self, provider: OidcId, person: &str) -> Result<Vec<Session>> {
        records::list(
            &self.connection,
            LIST_PERSON_SESSIONS,
            params![provider, person],
        )
    }

    pub fn find_session(&self, id: SessionId) -> Result<Session> {
        find(&self.connection, id)
    }

    pub fn revoke_session(&mut self, id: SessionId, now: UnixMillis) -> Result<Session> {
        let tx = self.connection.write()?;
        let mut session = find(&tx, id)?;
        if session.revoked_at.is_none() {
            session.revoked_at = Some(now);
            update_session(&tx, &session, None)?;
        }

        tx.commit()?;
        Ok(session)
    }
}

#[cfg(test)]
mod tests;
