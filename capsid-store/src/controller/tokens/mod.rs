use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    ProjectId, RequestId, TokenId,
    access::{Relationship, Subject, Token},
    project::Limit,
    time::UnixMillis,
};
use rusqlite::{Connection, OptionalExtension, params};

use crate::{
    controller::{
        ControllerStore, access,
        projects::{self, quota},
    },
    receipts::{self, RequestKind},
    scope::Scope,
};

const BY_ID: &str = "SELECT record FROM api_tokens WHERE id = ?1";

const DIGEST: &str = "SELECT secret_sha256, record FROM api_tokens WHERE id = ?1";

const BY_NAME: &str = "
    SELECT record FROM api_tokens
    WHERE name = ?1
        AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";

const LIST: &str = "
    SELECT record FROM api_tokens
    WHERE (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))
    ORDER BY name, id";

const LIST_PROJECT: &str = "SELECT record FROM api_tokens WHERE project IS ?1 ORDER BY name, id";

const INSERT: &str =
    "INSERT INTO api_tokens (id, project, name, secret_sha256, record) VALUES (?1, ?2, ?3, ?4, ?5)";

const UPDATE: &str = "UPDATE api_tokens SET record = ?2 WHERE id = ?1";

const DELETE_PROJECT: &str = "DELETE FROM api_tokens WHERE project = ?1";

pub(crate) fn remove_project_tokens(connection: &Connection, project: ProjectId) -> Result<()> {
    connection.execute(DELETE_PROJECT, [project])?;
    Ok(())
}

// Digests have one length, so comparing every byte keeps the time independent
// of where they differ.
fn same_digest(left: &str, right: &str) -> bool {
    left.len() == right.len()
        && left
            .bytes()
            .zip(right.bytes())
            .fold(0_u8, |difference, (a, b)| difference | (a ^ b))
            == 0
}

impl ControllerStore {
    // Creates a token and, when given, the relationship that grants it a role.
    pub fn create_token(
        &mut self,
        request: RequestId,
        token: &Token,
        secret_sha256: &str,
        relationship: Option<&Relationship>,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        if let Some(id) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Token,
            request,
            |id: TokenId| Some(id),
        )? {
            return Err(StoreError::conflict(format!(
                "request already created token {id}; a token's secret is shown only once"
            )));
        }

        match token.project {
            Some(project) => quota::admit_record(&tx, self.home, project, Limit::Tokens)?,
            None => quota::admit_cluster_record(&tx, Limit::Tokens)?,
        }

        tx.execute(
            INSERT,
            params![
                token.id,
                token.project,
                token.name,
                secret_sha256,
                records::encode(token)?
            ],
        )?;
        if let Some(relationship) = relationship {
            access::insert(&tx, relationship, token.created_at)?;
        }

        receipts::insert(&tx, self.scope, RequestKind::Token, request, &token.id)?;
        tx.commit()?;
        Ok(())
    }

    // The token whose secret has this digest, if it is still usable.
    pub fn authenticate_token(
        &self,
        id: TokenId,
        secret_sha256: &str,
        now: UnixMillis,
    ) -> Result<Option<Token>> {
        let row: Option<(String, String)> = self
            .connection
            .prepare_cached(DIGEST)?
            .query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        let Some((digest, record)) = row else {
            return Ok(None);
        };
        if !same_digest(&digest, secret_sha256) {
            return Ok(None);
        }

        let token: Token = records::decode(&record)?;
        Ok(token.usable(now).then_some(token))
    }

    // The tokens of the projects in scope, with the cluster's for `Scope::All`.
    pub fn list_tokens(&self, scope: Scope) -> Result<Vec<Token>> {
        records::list(&self.connection, LIST, [scope.glob()])
    }

    pub fn list_cluster_tokens(&self) -> Result<Vec<Token>> {
        records::list(&self.connection, LIST_PROJECT, [Option::<ProjectId>::None])
    }

    // Finds a token by ID or name among the tokens in `scope`.
    pub fn find_token(&self, target: impl Into<Target<TokenId>>, scope: Scope) -> Result<Token> {
        find(&self.connection, target.into(), scope)
    }

    pub fn revoke_token(
        &mut self,
        target: impl Into<Target<TokenId>>,
        scope: Scope,
        now: UnixMillis,
    ) -> Result<Token> {
        let tx = self.connection.write()?;
        let mut token = find(&tx, target.into(), scope)?;
        if token.revoked_at.is_none() {
            token.revoked_at = Some(now);
            records::update(
                &tx,
                UPDATE,
                params![token.id, records::encode(&token)?],
                Resource::Token,
                token.id,
            )?;
        }

        access::remove_subject(&tx, &Subject::Token { id: token.id })?;
        tx.commit()?;
        Ok(token)
    }
}

fn find(connection: &Connection, target: Target<TokenId>, scope: Scope) -> Result<Token> {
    let not_found = || StoreError::not_found(Resource::Token, target.to_string());
    let token = match &target {
        Target::Id(id) => records::get::<Token>(connection, BY_ID, [id])?,
        Target::Name(name) => {
            let mut found: Vec<Token> =
                records::list(connection, BY_NAME, params![name, scope.glob()])?;
            if found.len() > 1 {
                return Err(StoreError::conflict(format!(
                    "several tokens are named {name}; use the token's ID"
                )));
            }
            found.pop()
        }
    }
    .ok_or_else(not_found)?;
    let visible = match token.project {
        Some(project) => projects::visible(connection, scope, project)?,
        None => scope == Scope::All,
    };
    if !visible {
        return Err(not_found());
    }
    Ok(token)
}

#[cfg(test)]
mod tests;
