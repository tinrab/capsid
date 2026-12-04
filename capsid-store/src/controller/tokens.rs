use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    ProjectId, RequestId, TokenId,
    access::{Grant, MAX_TOKENS, Token},
    time::UnixMillis,
};
use rusqlite::{Connection, OptionalExtension, params};

use crate::{
    controller::ControllerStore,
    receipts::{self, RequestKind},
};

const BY_ID: &str = "SELECT record FROM api_tokens WHERE id = ?1";

const DIGEST: &str = "SELECT secret_sha256, record FROM api_tokens WHERE id = ?1";

const BY_NAME: &str =
    "SELECT record FROM api_tokens WHERE name = ?1 AND (?2 IS NULL OR project IS ?2)";

const LIST: &str =
    "SELECT record FROM api_tokens WHERE (?1 IS NULL OR project IS ?1) ORDER BY name, id";

const LIST_PROJECT: &str = "SELECT record FROM api_tokens WHERE project IS ?1 ORDER BY name, id";

const INSERT: &str =
    "INSERT INTO api_tokens (id, project, name, secret_sha256, record) VALUES (?1, ?2, ?3, ?4, ?5)";

const UPDATE: &str = "UPDATE api_tokens SET record = ?2 WHERE id = ?1";

const COUNT: &str = "SELECT COUNT(*) FROM api_tokens";

const COUNT_PROJECT: &str = "SELECT COUNT(*) FROM api_tokens WHERE project = ?1";

const DELETE_PROJECT: &str = "DELETE FROM api_tokens WHERE project = ?1";

fn project_of(grant: Grant) -> Option<ProjectId> {
    match grant {
        Grant::Project { project, .. } => Some(project),
        Grant::Cluster => None,
    }
}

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
    pub fn create_token(
        &mut self,
        request: RequestId,
        token: &Token,
        secret_sha256: &str,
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

        records::ensure_capacity(
            &tx,
            COUNT,
            [],
            MAX_TOKENS,
            StoreError::quota_exceeded("the cluster holds the maximum number of tokens"),
        )?;
        tx.execute(
            INSERT,
            params![
                token.id,
                project_of(token.grant),
                token.name,
                secret_sha256,
                records::encode(token)?
            ],
        )?;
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

    // Tokens of one project, or with `None` every token.
    pub fn list_tokens(&self, project: Option<ProjectId>) -> Result<Vec<Token>> {
        records::list(&self.connection, LIST, [project])
    }

    pub fn list_cluster_tokens(&self) -> Result<Vec<Token>> {
        records::list(&self.connection, LIST_PROJECT, [Option::<ProjectId>::None])
    }

    pub fn count_tokens(&self, project: ProjectId) -> Result<u64> {
        records::count(&self.connection, COUNT_PROJECT, [project])
    }

    // Finds a token by ID or name among the tokens `project` may see.
    pub fn find_token(
        &self,
        target: impl Into<Target<TokenId>>,
        project: Option<ProjectId>,
    ) -> Result<Token> {
        find(&self.connection, target.into(), project)
    }

    pub fn revoke_token(
        &mut self,
        target: impl Into<Target<TokenId>>,
        project: Option<ProjectId>,
        now: UnixMillis,
    ) -> Result<Token> {
        let tx = self.connection.write()?;
        let mut token = find(&tx, target.into(), project)?;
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

        tx.commit()?;
        Ok(token)
    }
}

fn find(
    connection: &Connection,
    target: Target<TokenId>,
    project: Option<ProjectId>,
) -> Result<Token> {
    let not_found = || StoreError::not_found(Resource::Token, target.to_string());
    let token = match &target {
        Target::Id(id) => records::get::<Token>(connection, BY_ID, [id])?,
        Target::Name(name) => {
            let mut found: Vec<Token> = records::list(connection, BY_NAME, params![name, project])?;
            if found.len() > 1 {
                return Err(StoreError::conflict(format!(
                    "several tokens are named {name}; use the token's ID"
                )));
            }
            found.pop()
        }
    }
    .ok_or_else(not_found)?;
    if project.is_some_and(|project| project_of(token.grant) != Some(project)) {
        return Err(not_found());
    }
    Ok(token)
}

#[cfg(test)]
mod tests {
    use capsid_model::access::{Principal, Role};

    use super::*;
    use crate::testing::{self, Result};

    fn token(project: Option<ProjectId>, name: &str, expires_at: u64) -> Token {
        Token {
            id: TokenId::new(),
            name: name.into(),
            grant: project.map_or(Grant::Cluster, |project| Grant::Project {
                project,
                role: Role::Member,
            }),
            project_name: None,
            created_at: UnixMillis::from_ms(0),
            expires_at: UnixMillis::from_ms(expires_at),
            created_by: Principal::Root,
            revoked_at: None,
        }
    }

    #[test]
    fn test_a_token_authenticates_only_with_its_digest_until_expiry_or_revocation() -> Result {
        let mut store = testing::store()?;
        let project = ProjectId::new();
        let issued = token(Some(project), "ci", 1000);
        store.create_token(RequestId::new(), &issued, "aa")?;
        let now = UnixMillis::from_ms(10);
        assert_eq!(
            store.authenticate_token(issued.id, "aa", now)?,
            Some(issued.clone())
        );
        assert_eq!(store.authenticate_token(issued.id, "ab", now)?, None);
        assert_eq!(
            store.authenticate_token(issued.id, "aa", UnixMillis::from_ms(1000))?,
            None
        );
        assert!(store.find_token("ci", Some(ProjectId::new())).is_err());
        store.revoke_token("ci", Some(project), now)?;
        assert_eq!(store.authenticate_token(issued.id, "aa", now)?, None);
        Ok(())
    }

    #[test]
    fn test_a_replayed_token_request_never_returns_a_second_secret() -> Result {
        let mut store = testing::store()?;
        let request = RequestId::new();
        store.create_token(request, &token(None, "admin", 1000), "aa")?;
        assert!(matches!(
            store.create_token(request, &token(None, "admin", 1000), "bb"),
            Err(StoreError::Conflict(_))
        ));
        assert_eq!(store.list_cluster_tokens()?.len(), 1);
        Ok(())
    }
}
