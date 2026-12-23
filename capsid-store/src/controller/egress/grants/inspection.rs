use std::collections::BTreeMap;

use capsid_core::Category;
use capsid_database::{Result, StoreError, records};
use capsid_egress::{
    access::{Definition, Limits},
    grants::{
        Authorization, BrokerInspection, Inspection, OperationFilter, OperationPage, Reservation,
        State,
    },
};
use capsid_model::{
    EgressGrantId, RequestId,
    egress::{Allowance, Usage},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore,
    egress::{
        grants::{execution, find, get_operation, policy},
        resolve_any,
    },
};

const OPERATION_PAGE: usize = 64;

// State and outcome indexes keep closed history out of open and uncertain
// queries, and ID ranges avoid rescanning preceding pages. The index is named
// so ORDER BY does not choose a full history scan for the sparse open set;
// there are at most `MAX_PENDING_OPERATIONS` to sort.
const LIST_OPERATIONS: &str = "
    SELECT record FROM egress_operations INDEXED BY egress_operations_grant_id
    WHERE grant_id = ?1 AND id > COALESCE(?2, '')
    ORDER BY id
    LIMIT ?3";

const LIST_OPEN_OPERATIONS: &str = "
    SELECT record FROM egress_operations INDEXED BY egress_operations_state
    WHERE grant_id = ?1 AND id > COALESCE(?2, '') AND state IN ('admitted', 'dispatched')
    ORDER BY id
    LIMIT ?3";

const LIST_CLOSED_OPERATIONS: &str = "
    SELECT record FROM egress_operations INDEXED BY egress_operations_state
    WHERE grant_id = ?1 AND id > COALESCE(?2, '') AND state = 'closed'
    ORDER BY id
    LIMIT ?3";

const LIST_UNCERTAIN_OPERATIONS: &str = "
    SELECT record FROM egress_operations INDEXED BY egress_operations_outcome
    WHERE grant_id = ?1 AND id > COALESCE(?2, '') AND outcome = 'uncertain'
    ORDER BY id
    LIMIT ?3";

fn balances(limits: &Limits, usage: &Usage) -> Allowance {
    Allowance {
        concurrent: limits.concurrent.saturating_sub(usage.active),
        requests: limits.requests.saturating_sub(usage.requests),
        bytes: limits.bytes.saturating_sub(usage.bytes),
    }
}

fn page(
    connection: &Connection,
    grant: EgressGrantId,
    filter: OperationFilter,
    after: Option<RequestId>,
) -> Result<OperationPage> {
    if let Some(id) = after {
        let cursor = get_operation(connection, id)?
            .ok_or_else(|| StoreError::conflict("network operation cursor not found"))?;
        if cursor.grant != grant {
            return Err(StoreError::conflict(
                "network operation cursor belongs to another grant",
            ));
        }
    }

    let mut operations: Vec<Reservation> = records::list(
        connection,
        operation_query(filter),
        params![grant, after, OPERATION_PAGE + 1],
    )?;
    let next = if operations.len() > OPERATION_PAGE {
        operations.truncate(OPERATION_PAGE);
        operations.last().map(|operation| operation.id)
    } else {
        None
    };
    Ok(OperationPage { operations, next })
}

pub(crate) fn operation_query(filter: OperationFilter) -> &'static str {
    match filter {
        OperationFilter::All => LIST_OPERATIONS,
        OperationFilter::Open => LIST_OPEN_OPERATIONS,
        OperationFilter::Closed => LIST_CLOSED_OPERATIONS,
        OperationFilter::Uncertain => LIST_UNCERTAIN_OPERATIONS,
    }
}

impl ControllerStore {
    pub fn inspect_egress_grant(&self, id: EgressGrantId, now: UnixMillis) -> Result<Inspection> {
        let tx = self.connection.snapshot()?;
        let grant = find(&tx, id)?;
        let policy = policy(&tx, &grant)?;
        let authorization = if matches!(grant.state, State::Revoked { .. }) {
            Authorization::Revoked
        } else if now < grant.observed_at {
            Authorization::ClockInvalid
        } else if grant.expires_at.reached_by(now) {
            Authorization::Expired
        } else {
            match execution(&tx, &grant.scope) {
                Ok(instance) if instance.spec.egress.policy() == Some(grant.policy) => {
                    Authorization::Active
                }
                Ok(_) => Authorization::ExecutionChanged,
                Err(error) if error.is_not_found() || error.category() == Category::Conflict => {
                    Authorization::ExecutionChanged
                }
                Err(error) => return Err(error),
            }
        };
        let remaining = balances(&policy.limits, &grant.usage);
        let mut brokers = BTreeMap::new();
        for (name, reference) in &policy.brokers {
            let Definition::Broker(route) = resolve_any(&tx, *reference)?.definition else {
                return Err(StoreError::corrupt("invalid broker revision"));
            };
            let usage = grant.brokers.get(name).cloned().unwrap_or_default();
            let available = balances(&route.limits, &usage);
            brokers.insert(
                name.clone(),
                BrokerInspection {
                    reference: *reference,
                    route,
                    usage,
                    remaining: Allowance {
                        concurrent: available.concurrent.min(remaining.concurrent),
                        requests: available.requests.min(remaining.requests),
                        bytes: available.bytes.min(remaining.bytes),
                    },
                },
            );
        }

        let open = page(&tx, id, OperationFilter::Open, None)?;
        if open.next.is_some() || usize::from(grant.usage.active) != open.operations.len() {
            return Err(StoreError::conflict(
                "network cleanup accounting is inconsistent",
            ));
        }

        Ok(Inspection {
            grant,
            inspected_at: now,
            authorization,
            policy,
            remaining,
            brokers,
            open_operations: open.operations,
        })
    }

    pub fn list_egress_operations(
        &self,
        id: EgressGrantId,
        filter: OperationFilter,
        after: Option<RequestId>,
    ) -> Result<OperationPage> {
        let tx = self.connection.snapshot()?;
        find(&tx, id)?;
        page(&tx, id, filter, after)
    }
}
