use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    ProjectId, RequestId, TokenId,
    access::{Relationship, Subject, Token},
    project::Limit,
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, access, projects::quota},
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const DIGEST_BY_ID: &str = "SELECT secret_sha256, record FROM api_tokens WHERE id = ?1";

// A cluster token has no project, so only a request across every project
// sees it.
named::named!(Token {
    id: TokenId,
    resource: Token,
    table: "api_tokens"
});

const LIST_TOKENS: &str = concat!(
    "
    SELECT record FROM api_tokens
    WHERE (",
    in_scope!("?1"),
    ")
    ORDER BY name, id"
);

const INSERT_TOKEN: &str =
    "INSERT INTO api_tokens (id, project, name, secret_sha256, record) VALUES (?1, ?2, ?3, ?4, ?5)";

const UPDATE_TOKEN: &str = "UPDATE api_tokens SET record = ?2 WHERE id = ?1";

const DELETE_PROJECT_TOKENS: &str = "DELETE FROM api_tokens WHERE project = ?1";

pub(crate) fn remove_project_tokens(connection: &Connection, project: ProjectId) -> Result<()> {
    records::execute(connection, DELETE_PROJECT_TOKENS, [project])?;
    Ok(())
}

// Digests have one length, so comparing every byte keeps the time independent
// of where they differ.
pub(crate) fn same_digest(left: &str, right: &str) -> bool {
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
            None => quota::admit_cluster_records(&tx, Limit::Tokens, 1)?,
        }

        records::execute(
            &tx,
            INSERT_TOKEN,
            params![
                token.id,
                token.project,
                token.name,
                secret_sha256,
                records::encode(token)?
            ],
        )?;
        if let Some(relationship) = relationship {
            access::put(&tx, relationship, token.created_at)?;
        }

        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Token,
            request,
            &token.id,
            token.created_at,
        )?;
        tx.commit()
    }

    // The token whose secret has this digest, if it is still usable.
    pub fn authenticate_token(
        &self,
        id: TokenId,
        secret_sha256: &str,
        now: UnixMillis,
    ) -> Result<Option<Token>> {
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

        let token: Token = records::decode(&record)?;
        Ok(token.usable(now).then_some(token))
    }

    // The tokens of the projects in scope, with the cluster's for `Scope::All`.
    pub fn list_tokens(&self, scope: Scope) -> Result<Vec<Token>> {
        records::list(&self.connection, LIST_TOKENS, [scope.glob()])
    }

    // Finds a token by ID or name among the tokens in `scope`.
    pub fn find_token(&self, target: impl Into<Target<TokenId>>, scope: Scope) -> Result<Token> {
        named::find_named(&self.connection, scope, target)
    }

    pub fn revoke_token(
        &mut self,
        target: impl Into<Target<TokenId>>,
        scope: Scope,
        now: UnixMillis,
    ) -> Result<Token> {
        let tx = self.connection.write()?;
        let mut token: Token = named::find_named(&tx, scope, target)?;
        if token.revoked_at.is_none() {
            token.revoked_at = Some(now);
            records::update(
                &tx,
                UPDATE_TOKEN,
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

#[cfg(test)]
mod tests;
