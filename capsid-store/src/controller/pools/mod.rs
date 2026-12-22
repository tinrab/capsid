mod catalogue;
mod claims;
mod members;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    PoolId, ProjectId, RequestId,
    event::{Detail, Kind as EventKind},
    pool::{self, Change, Pool, State},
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
    claims::{access, arm, delivered_secrets, get_owning_member, observe_lease},
    members::{count_by_worker, get_member_pool, get_waiting_member, launch_source, retire},
};

const UPDATE_POOL: &str = "UPDATE sandbox_pools SET name = ?2, record = ?3 WHERE id = ?1";

const COUNT_PROJECT_CLAIMS: &str = "
    SELECT COUNT(*) FROM pool_claims c JOIN sandbox_pools p ON p.id = c.pool
    WHERE p.project = ?1";

const CLAIM_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM pool_claims WHERE request = ?1)";

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Deploy {
        pool: PoolId,

        spec: Box<pool::Spec>,

        recreate: bool,
    },

    Change {
        pool: PoolId,

        target: String,

        change: Change,
    },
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

fn update_pool(connection: &Connection, record: &Pool, now: UnixMillis) -> Result<()> {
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
    events::record(connection, Some(&before), record, now)
}

// A project's pool receipts and the claims on its pools share one request
// budget.
fn check_budget(connection: &Connection, project: ProjectId, now: UnixMillis) -> Result<()> {
    let claims = records::count(connection, COUNT_PROJECT_CLAIMS, [project])?;
    receipts::ensure_capacity(
        connection,
        RequestKind::Pool,
        Scope::Project(project),
        claims,
        u64::from(pool::MAX_REQUESTS),
        now,
    )
}

fn replay(
    connection: &Connection,
    scope: Scope,
    request: RequestId,
    select: impl FnOnce(Receipt) -> Option<PoolId>,
) -> Result<Option<Pool>> {
    if let Some(pool) = receipts::replay(connection, scope, RequestKind::Pool, request, select)? {
        return find(connection, pool).map(Some);
    }

    if records::exists(connection, CLAIM_EXISTS, [request])? {
        return Err(RequestKind::Pool.reused());
    }
    Ok(None)
}

fn replay_deploy(
    connection: &Connection,
    scope: Scope,
    request: &pool::DeployRequest,
) -> Result<Option<Pool>> {
    replay(connection, scope, request.request_id, |old| match old {
        Receipt::Deploy {
            pool,
            spec,
            recreate,
        } => (*spec == request.spec && recreate == request.recreate).then_some(pool),
        Receipt::Change { .. } => None,
    })
}

fn replay_change(
    connection: &Connection,
    scope: Scope,
    target: &Target<PoolId>,
    request: &pool::ChangeRequest,
) -> Result<Option<Pool>> {
    replay(connection, scope, request.request_id, |old| match old {
        Receipt::Change {
            pool,
            target: original,
            change,
        } => (target.matches(&pool, &original) && change == request.change).then_some(pool),
        Receipt::Deploy { .. } => None,
    })
}

#[cfg(test)]
mod tests;
