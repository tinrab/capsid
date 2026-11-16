use serde_json::Value;

use super::Owners;
use crate::{
    api::{LedgerAction, encode},
    error::Result,
    guest, host,
    ledger::Writer,
};

pub(crate) fn dispatch(action: LedgerAction, owners: Owners<'_>) -> Result<Value> {
    let Owners { root, store, .. } = owners;
    match action {
        LedgerAction::Create { request } => {
            encode(store.create_ledger(request.request_id, request.spec)?)
        }
        LedgerAction::List => encode(store.list_ledgers()?),
        LedgerAction::Get { target } => encode(store.find_ledger(&target)?),
        LedgerAction::Remove {
            target,
            request_id: request,
        } => encode(store.remove_ledger(&target, request)?),
        LedgerAction::Append { target, request } => {
            let ledger = store.find_ledger(&target)?.id;
            let now = host::unix_millis()?;
            encode(store.append_ledger(ledger, Writer::Operator, &request, now)?)
        }
        LedgerAction::Read { target, query } => {
            let ledger = store.find_ledger(&target)?.id;
            encode(store.read_ledger(ledger, query)?)
        }
        LedgerAction::Snapshot { target, request } => {
            let ledger = store.find_ledger(&target)?.id;
            let now = host::unix_millis()?;
            encode(store.snapshot_ledger(ledger, Writer::Operator, &request, now)?)
        }
        LedgerAction::Guest { call } => encode(guest::execute(
            root,
            store,
            None,
            &call,
            host::unix_millis()?,
        )?),
    }
}
