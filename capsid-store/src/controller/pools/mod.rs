mod catalogue;
mod claims;
mod members;

use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    PoolId, ProjectId, RequestId, TemplateId,
    pool::{self, Pool, State},
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::Scope,
};

pub use self::claims::PoolAccess;
pub(crate) use self::{claims::access, members::launch_source};

const TEMPLATE_CONSUMERS: &str = "
    SELECT id FROM sandbox_pools
    WHERE template = ?1 AND name IS NOT NULL
        AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))
    ORDER BY id";

const UPDATE_POOL: &str = "UPDATE sandbox_pools SET name = ?2, record = ?3 WHERE id = ?1";

const CLAIMS: &str = "
    SELECT COUNT(*) FROM pool_claims c JOIN sandbox_pools p ON p.id = c.pool
    WHERE p.project = ?1";

const CLAIM_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM pool_claims WHERE request = ?1)";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    pool: PoolId,
    input: String,
}

impl Named for Pool {
    type Id = PoolId;

    const RESOURCE: Resource = Resource::Pool;

    const BY_ID: &'static str = "
        SELECT record FROM sandbox_pools
        WHERE id = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";

    const BY_NAME: &'static str = "
        SELECT record FROM sandbox_pools
        WHERE name = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";
}

fn find_by_id(connection: &Connection, id: PoolId) -> Result<Pool> {
    named::find_id::<Pool>(connection, &id)
}

fn update_pool(connection: &Connection, record: &Pool) -> Result<()> {
    records::update(
        connection,
        UPDATE_POOL,
        params![
            record.id,
            (record.state != State::Removed).then_some(&record.spec.name),
            records::encode(record)?
        ],
        Resource::Pool,
        record.id,
    )
}

// A project's pool receipts and the claims on its pools share one request
// budget.
fn budget(connection: &Connection, project: ProjectId) -> Result<()> {
    let claims = records::count(connection, CLAIMS, [project])?;
    receipts::ensure_capacity(
        connection,
        RequestKind::Pool,
        Scope::Project(project),
        claims,
        u64::from(pool::MAX_REQUESTS),
    )
}

fn previous(
    connection: &Connection,
    scope: Scope,
    request: RequestId,
    input: &str,
) -> Result<Option<Pool>> {
    let replayed = receipts::replay(
        connection,
        scope,
        RequestKind::Pool,
        request,
        |old: Receipt| (old.input == input).then_some(old.pool),
    )?;
    if let Some(pool) = replayed {
        return find_by_id(connection, pool).map(Some);
    }

    if records::exists(connection, CLAIM_EXISTS, [request])? {
        return Err(StoreError::conflict(
            "request ID already belongs to a pool claim",
        ));
    }
    Ok(None)
}

pub(crate) fn template_consumers(
    connection: &Connection,
    scope: Scope,
    template: TemplateId,
) -> Result<Vec<PoolId>> {
    records::values(
        connection,
        TEMPLATE_CONSUMERS,
        params![template, scope.glob()],
    )
}

#[cfg(test)]
mod tests;
