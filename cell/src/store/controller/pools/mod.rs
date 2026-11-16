mod catalogue;
mod claims;
mod members;

use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

pub(crate) use claims::{PoolAccess, access};
pub(crate) use members::launch_source;

use super::{
    ControllerStore, INSTANCE_BY_CREATION, Resource, Selector, StoreError, find_instance,
    find_intent,
    receipts::{self, RequestKind},
    records::{self, Named},
    templates,
};
use crate::{
    domain::{PoolId, RequestId, TemplateId},
    pool::{self, Pool, State},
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

    const BY_ID: &'static str = "SELECT record FROM sandbox_pools WHERE id = ?1";

    const BY_NAME: &'static str = "SELECT record FROM sandbox_pools WHERE name = ?1";
}

fn find_pool(connection: &Connection, id: PoolId) -> Result<Pool, StoreError> {
    records::find(connection, Pool::BY_ID, [id], Resource::Pool, id)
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
        return Err(StoreError::Busy("pool receipt catalogue is full"));
    }
    Ok(())
}

fn previous(
    connection: &Connection,
    request: RequestId,
    input: &str,
) -> Result<Option<Pool>, StoreError> {
    if let Some(receipt) = receipts::get::<Receipt>(connection, RequestKind::Pool, request)? {
        if receipt.input != input {
            return Err(StoreError::Conflict(
                "pool request ID already has different input".into(),
            ));
        }
        return find_pool(connection, receipt.pool).map(Some);
    }

    if records::exists(
        connection,
        "SELECT EXISTS(SELECT 1 FROM pool_claims WHERE request = ?1)",
        [request],
    )? {
        return Err(StoreError::Conflict(
            "request ID already belongs to a pool claim".into(),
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
