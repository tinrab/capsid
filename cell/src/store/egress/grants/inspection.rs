//! Read-only, bounded administrator inspection of pinned authority and evidence.

use super::{ControllerStore, StoreError, conflict, execution, load, operation, policy, resolve};
use crate::{
    domain::{EgressGrantId, RequestId},
    egress::{
        access::{Definition, Limits},
        grants::{
            Allowance, Authorization, BrokerInspection, Inspection, OperationFilter, OperationPage,
            Reservation, State, Usage,
        },
    },
};
use rusqlite::{Connection, params};
use std::collections::BTreeMap;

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
) -> Result<OperationPage, StoreError> {
    if let Some(id) = after {
        let cursor = operation(connection, id)?
            .ok_or_else(|| conflict("network operation cursor not found"))?;
        if cursor.grant != grant {
            return Err(conflict(
                "network operation cursor belongs to another grant",
            ));
        }
    }
    let mut query = connection.prepare(&operation_query(filter))?;
    let mut operations = query
        .query_map(
            params![
                grant.to_string(),
                after.map(|id| id.to_string()).unwrap_or_default()
            ],
            |row| row.get::<_, String>(0),
        )?
        .map(|record| Ok(serde_json::from_str::<Reservation>(&record?)?))
        .collect::<Result<Vec<_>, StoreError>>()?;
    let next = if operations.len() > 64 {
        operations.truncate(64);
        operations.last().map(|operation| operation.id)
    } else {
        None
    };
    Ok(OperationPage { operations, next })
}

pub(super) fn operation_query(filter: OperationFilter) -> String {
    // Predicates are fixed by the enum. State/outcome indexes keep closed history
    // out of open/uncertain queries; ID ranges avoid rescanning preceding pages.
    let (index, predicate) = match filter {
        OperationFilter::All => ("egress_operations_grant_id", "1"),
        OperationFilter::Open => (
            "egress_operations_state",
            "json_extract(record, '$.state.kind') IN ('admitted', 'dispatched')",
        ),
        OperationFilter::Closed => (
            "egress_operations_state",
            "json_extract(record, '$.state.kind') = 'closed'",
        ),
        OperationFilter::Uncertain => (
            "egress_operations_outcome",
            "json_extract(record, '$.state.outcome') = 'uncertain'",
        ),
    };
    // Do not let ORDER BY choose a full history scan for the sparse open set.
    // There are at most 64 outstanding operations to sort.
    format!(
        "SELECT record FROM egress_operations INDEXED BY {index} WHERE
            grant_id=?1 AND id>?2 AND {predicate} ORDER BY id LIMIT 65"
    )
}

impl ControllerStore {
    /// Inspect effective pins and retained balances without renewing or authorizing
    /// network I/O. Revoked and superseded executions remain inspectable.
    pub fn inspect_egress_grant(
        &self,
        id: EgressGrantId,
        now_millis: i64,
    ) -> Result<Inspection, StoreError> {
        if now_millis < 0 {
            return Err(conflict("invalid network inspection time"));
        }
        let tx = self.connection.unchecked_transaction()?;
        let grant = load(&tx, id)?;
        let policy = policy(&tx, &grant)?;
        let authorization = if matches!(grant.state, State::Revoked { .. }) {
            Authorization::Revoked
        } else if now_millis < grant.observed_millis {
            Authorization::ClockInvalid
        } else if now_millis >= grant.deadline_millis {
            Authorization::Expired
        } else {
            match execution(&tx, &grant.scope) {
                Ok(instance) if instance.spec.egress.policy() == Some(grant.policy) => {
                    Authorization::Active
                }
                Ok(_) | Err(StoreError::Conflict(_) | StoreError::NotFound { .. }) => {
                    Authorization::ExecutionChanged
                }
                Err(error) => return Err(error),
            }
        };
        let remaining = balances(&policy.limits, &grant.usage);
        let mut brokers = BTreeMap::new();
        for (name, reference) in &policy.brokers {
            let Definition::Broker(route) = resolve(&tx, *reference)?.definition else {
                return Err(conflict("invalid broker revision"));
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
            return Err(conflict("network cleanup accounting is inconsistent"));
        }
        tx.commit()?;
        Ok(Inspection {
            grant,
            inspected_millis: now_millis,
            authorization,
            policy,
            remaining,
            brokers,
            open_operations: open.operations,
        })
    }

    /// Read at most 64 operations in ID order from one grant, including after
    /// revocation/removal. A cursor from a different grant is rejected.
    pub fn egress_operations(
        &self,
        id: EgressGrantId,
        filter: OperationFilter,
        after: Option<RequestId>,
    ) -> Result<OperationPage, StoreError> {
        let tx = self.connection.unchecked_transaction()?;
        load(&tx, id)?;
        let result = page(&tx, id, filter, after)?;
        tx.commit()?;
        Ok(result)
    }
}
