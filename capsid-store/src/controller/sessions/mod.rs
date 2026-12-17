use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    OidcId, SessionId,
    oidc::{MAX_SESSIONS_PER_PERSON, Session},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, tokens::same_digest},
    scope::in_scope,
};

const INSERT: &str = "
    INSERT INTO sessions (id, provider, project, person, secret_sha256, expires_at, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";

const DIGEST: &str = "SELECT secret_sha256, record FROM sessions WHERE id = ?1";

const BY_ID: &str = "SELECT record FROM sessions WHERE id = ?1";

const UPDATE: &str = "UPDATE sessions SET record = ?2 WHERE id = ?1";

// A person's sessions, the oldest first.
const OF_PERSON: &str = "
    SELECT record FROM sessions WHERE provider = ?1 AND person = ?2
    ORDER BY json_extract(record, '$.created_at'), id";

const LIST: &str = concat!(
    "
    SELECT record FROM sessions
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY json_extract(record, '$.created_at') DESC, id"
);

const PRUNE: &str = "DELETE FROM sessions WHERE expires_at <= ?1";

const REMOVE_PROVIDER: &str = "DELETE FROM sessions WHERE provider = ?1";

pub(crate) fn remove_provider(connection: &Connection, provider: OidcId) -> Result<()> {
    records::execute(connection, REMOVE_PROVIDER, [provider])?;
    Ok(())
}

fn update(connection: &Connection, session: &Session) -> Result<()> {
    records::update(
        connection,
        UPDATE,
        params![session.id, records::encode(session)?],
        Resource::Session,
        session.id,
    )
}

impl ControllerStore {
    // Opens a session, dropping expired ones, and revokes the person's
    // oldest live sessions past the limit; returns those it revoked.
    pub fn open_session(&mut self, session: &Session, secret_sha256: &str) -> Result<Vec<Session>> {
        let now = session.created_at;
        let tx = self.connection.write()?;
        records::execute(&tx, PRUNE, [now])?;
        records::execute(
            &tx,
            INSERT,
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
        let live: Vec<Session> =
            records::list(&tx, OF_PERSON, params![session.provider, session.person])?
                .into_iter()
                .filter(|session: &Session| session.usable(now))
                .collect();
        let mut revoked = Vec::new();
        for mut old in live.into_iter().rev().skip(MAX_SESSIONS_PER_PERSON) {
            old.revoked_at = Some(now);
            update(&tx, &old)?;
            revoked.push(old);
        }

        tx.commit()?;
        Ok(revoked)
    }

    // The session whose secret has this digest, if it is still usable.
    pub fn authenticate_session(
        &self,
        id: SessionId,
        secret_sha256: &str,
        now: UnixMillis,
    ) -> Result<Option<Session>> {
        let row: Option<(String, String)> = records::row(&self.connection, DIGEST, [id], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
        let Some((digest, record)) = row else {
            return Ok(None);
        };
        if !same_digest(&digest, secret_sha256) {
            return Ok(None);
        }

        let session: Session = records::decode(&record)?;
        Ok(session.usable(now).then_some(session))
    }

    // A live session by ID, for the SSH gateway's certificates.
    pub fn live_session(&self, id: SessionId, now: UnixMillis) -> Result<Option<Session>> {
        let session: Option<Session> = records::get(&self.connection, BY_ID, [id])?;
        Ok(session.filter(|session| session.usable(now)))
    }

    // The sessions of the projects in scope, with the cluster providers'
    // for `Scope::All`, the newest first.
    pub fn list_sessions(&self) -> Result<Vec<Session>> {
        records::list(&self.connection, LIST, [self.scope.glob()])
    }

    pub fn person_sessions(&self, provider: OidcId, person: &str) -> Result<Vec<Session>> {
        records::list(&self.connection, OF_PERSON, params![provider, person])
    }

    pub fn find_session(&self, id: SessionId) -> Result<Session> {
        records::get(&self.connection, BY_ID, [id])?
            .ok_or_else(|| StoreError::missing(Resource::Session, id))
    }

    pub fn revoke_session(&mut self, id: SessionId, now: UnixMillis) -> Result<Session> {
        let tx = self.connection.write()?;
        let mut session: Session = records::get(&tx, BY_ID, [id])?
            .ok_or_else(|| StoreError::missing(Resource::Session, id))?;
        if session.revoked_at.is_none() {
            session.revoked_at = Some(now);
            update(&tx, &session)?;
        }

        tx.commit()?;
        Ok(session)
    }
}

#[cfg(test)]
mod tests;
