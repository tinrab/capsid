mod catalogue;
mod claims;
mod members;

use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    PoolId, ProjectId, RequestId,
    event::{Detail, Kind as EventKind},
    pool::{self, Pool, State},
    time::UnixMillis,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::events,
    named,
    receipts::{self, RequestKind},
    scope::Scope,
};

pub use self::claims::PoolAccess;
pub(crate) use self::{
    claims::{access, arm, delivered_secrets, observe_lease, owning_member},
    members::{by_worker, launch_source, pool as member_pool, retire, waiting},
};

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

named::named!(Pool {
    id: PoolId,
    resource: Pool,
    table: "sandbox_pools"
});

impl events::Evented for Pool {
    const KIND: EventKind = EventKind::Pool;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.spec.name.to_string())
    }

    fn state(&self) -> String {
        self.state.to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let mut details = Vec::new();
        if before.is_none_or(|before| before.revision != after.revision) {
            details.push(Detail::Deployed {
                revision: after.revision,
            });
        }

        details.extend(events::new_reason(
            before.and_then(|before| before.blocked.as_ref()),
            after.blocked.as_ref(),
        ));
        details
    }
}

const HAS_WAITING_CLAIMS: &str = "
    SELECT EXISTS(
        SELECT 1 FROM pool_claims
        WHERE pool = ?1 AND json_extract(record, '$.state.kind') = 'waiting'
    )";

pub(crate) fn has_waiting_claims(connection: &Connection, id: PoolId) -> Result<bool> {
    records::exists(connection, HAS_WAITING_CLAIMS, [id])
}

pub(crate) fn name(connection: &Connection, id: PoolId) -> Result<String> {
    Ok(find(connection, id)?.spec.name.to_string())
}

fn find(connection: &Connection, id: PoolId) -> Result<Pool> {
    named::find_id::<Pool>(connection, &id)
}

fn update_pool(connection: &Connection, record: &Pool) -> Result<()> {
    let before: Pool = named::find_id(connection, &record.id)?;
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
    )?;
    events::record(connection, Some(&before), record, UnixMillis::now())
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
        return find(connection, pool).map(Some);
    }

    if records::exists(connection, CLAIM_EXISTS, [request])? {
        return Err(StoreError::conflict(
            "request ID already belongs to a pool claim",
        ));
    }
    Ok(None)
}

#[cfg(test)]
mod tests;
