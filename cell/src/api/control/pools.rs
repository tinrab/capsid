use serde_json::Value;

use super::Owners;
use crate::{
    api::{PoolAction, encode},
    error::Result,
    host,
    pool::{End, State, controller},
    template::files,
};

pub(crate) fn dispatch(action: PoolAction, owners: Owners<'_>) -> Result<Value> {
    let Owners {
        root,
        worker,
        store,
        ..
    } = owners;
    match action {
        PoolAction::Create { request } => {
            if let Some(record) = store.replay_create_pool(&request)? {
                return encode(store.inspect_pool(record.id)?);
            }

            request.spec.validate()?;
            let run = request.spec.run();
            let template = store.find_template(&request.spec.template)?;
            let (manifest, sandbox) = files::select(root, &template, &run)?;
            worker.validate(&sandbox)?;
            let record = store.create_pool(request, template.id, manifest, sandbox)?;
            encode(store.inspect_pool(record.id)?)
        }
        PoolAction::List => encode(
            store
                .list_pools()?
                .into_iter()
                .filter(|record| record.state != State::Removed)
                .collect::<Vec<_>>(),
        ),
        PoolAction::Get { target } => encode(store.inspect_pool(&target)?),
        PoolAction::Change { target, request } => encode(store.put_pool(&target, request)?),
        PoolAction::Claim { target, request } => {
            let claim =
                store.claim_pool(&target, request, &host::boot_time()?, host::unix_millis()?)?;
            encode(controller::commit_claim(root, store, claim)?)
        }
        PoolAction::ClaimStatus { target } => encode(store.find_pool_claim(&target)?),
        PoolAction::ClaimCancel { target } => {
            encode(store.end_pool_claim(&target, End::Cancelled, None)?)
        }
        PoolAction::Release {
            target,
            attempt: expected,
        } => encode(store.end_pool_claim(&target, End::Released, Some(expected))?),
    }
}
