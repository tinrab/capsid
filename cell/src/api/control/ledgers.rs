//! Ledger catalogue and operator entries.

use super::Owners;
use crate::{
    api::{Action, ApiError, encode},
    guest, host,
    ledger::Writer,
};
use serde_json::Value;

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
    let Owners { root, store, .. } = owners;
    match action {
        Action::LedgerCreate(request) => {
            encode(store.create_ledger(request.request_id, request.spec)?)
        }
        Action::Ledgers => encode(store.ledgers()?),
        Action::Ledger(target) => encode(store.ledger(&target)?),
        Action::LedgerRemove(target, request) => encode(store.remove_ledger(&target, request)?),
        Action::LedgerAppend(target, request) => {
            let ledger = store.ledger(&target)?.id;
            let now = host::unix_millis()?;
            encode(store.append_ledger(ledger, Writer::Operator, &request, now)?)
        }
        Action::LedgerRead(target, query) => {
            let ledger = store.ledger(&target)?.id;
            encode(store.read_ledger(ledger, query)?)
        }
        Action::LedgerSnapshot(target, request) => {
            let ledger = store.ledger(&target)?.id;
            let now = host::unix_millis()?;
            encode(store.snapshot_ledger(ledger, Writer::Operator, &request, now)?)
        }
        Action::Guest(call) => encode(guest::execute(
            root,
            store,
            None,
            &call,
            host::unix_millis()?,
        )?),
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
