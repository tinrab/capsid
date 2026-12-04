mod catalogue;
mod claims;
mod members;

use capsid_model::{
    PoolId, ProjectId, RequestId, TemplateId,
    pool::{self, Pool, State},
};
pub use claims::PoolAccess;
pub(crate) use claims::access;
pub(crate) use members::launch_source;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, INSTANCE_BY_CREATION, Resource, StoreError, Target, find_instance,
        find_intent,
        receipts::{self, RequestKind},
        records, templates,
    },
    named::{self, Named},
};

const TEMPLATE_CONSUMERS: &str = "
    SELECT id FROM sandbox_pools WHERE template = ?1 AND name IS NOT NULL ORDER BY id";

#[derive(Serialize, Deserialize)]
struct Receipt {
    pool: PoolId,
    input: String,
}

impl Named for Pool {
    type Id = PoolId;

    const RESOURCE: Resource = Resource::Pool;

    const BY_ID: &'static str =
        "SELECT record FROM sandbox_pools WHERE id = ?1 AND (?2 IS NULL OR project = ?2)";

    const BY_NAME: &'static str =
        "SELECT record FROM sandbox_pools WHERE name = ?1 AND (?2 IS NULL OR project = ?2)";
}

fn find_pool(connection: &Connection, id: PoolId) -> Result<Pool, StoreError> {
    named::find_id::<Pool>(connection, &id)
}

fn save(connection: &Connection, record: &Pool) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE sandbox_pools SET name = ?2, record = ?3 WHERE id = ?1",
        params![
            record.id,
            (record.state != State::Removed).then_some(&record.spec.name),
            records::encode(record)?
        ],
    )?;
    Ok(())
}

fn budget(connection: &Connection) -> Result<(), StoreError> {
    let claims = records::count(connection, "SELECT COUNT(*) FROM pool_claims", [])?;
    if receipts::count(connection, RequestKind::Pool)? + claims >= u64::from(pool::MAX_REQUESTS) {
        return Err(StoreError::busy("pool receipt catalogue is full"));
    }
    Ok(())
}

fn previous(
    connection: &Connection,
    project: Option<ProjectId>,
    request: RequestId,
    input: &str,
) -> Result<Option<Pool>, StoreError> {
    let replayed = receipts::replay(
        connection,
        project,
        RequestKind::Pool,
        request,
        |old: Receipt| (old.input == input).then_some(old.pool),
    )?;
    if let Some(pool) = replayed {
        return find_pool(connection, pool).map(Some);
    }

    if records::exists(
        connection,
        "SELECT EXISTS(SELECT 1 FROM pool_claims WHERE request = ?1)",
        [request],
    )? {
        return Err(StoreError::conflict(
            "request ID already belongs to a pool claim",
        ));
    }
    Ok(None)
}

pub(crate) fn template_consumers(
    connection: &Connection,
    template: TemplateId,
) -> Result<Vec<PoolId>, StoreError> {
    records::values(connection, TEMPLATE_CONSUMERS, [template])
}

#[cfg(test)]
mod tests;
