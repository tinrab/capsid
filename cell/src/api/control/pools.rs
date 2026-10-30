//! Warm sandbox pools.

use super::Owners;
use crate::{
    api::{Action, ApiError, encode},
    host,
    pool::{End, State, runtime},
    template::files,
};
use serde_json::Value;

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
    let Owners {
        root,
        worker,
        store,
        ..
    } = owners;
    match action {
        Action::PoolCreate(request) => {
            if let Some(record) = store.pool_create_replay(&request)? {
                return encode(store.inspect_pool(&record.id.to_string())?);
            }
            request.spec.validate()?;
            let run = request.spec.run();
            let template = store.template(&request.spec.template)?;
            let (manifest, sandbox) = files::select(root, &template, &run)?;
            worker.validate(&sandbox)?;
            let record = store.create_pool(request, template.id, manifest, sandbox)?;
            encode(store.inspect_pool(&record.id.to_string())?)
        }
        Action::Pools => encode(
            store
                .pools()?
                .into_iter()
                .filter(|record| record.state != State::Removed)
                .collect::<Vec<_>>(),
        ),
        Action::Pool(target) => encode(store.inspect_pool(&target)?),
        Action::PoolMutate(target, request) => encode(store.mutate_pool(&target, request)?),
        Action::PoolClaim(target, request) => {
            let claim =
                store.claim_pool(&target, request, &host::boot_time()?, host::unix_millis()?)?;
            encode(runtime::commit_claim(root, store, claim)?)
        }
        Action::PoolClaimLookup(target) => encode(store.pool_claim(&target)?),
        Action::PoolClaimCancel(target) => {
            encode(store.end_pool_claim(&target, End::Cancelled, None)?)
        }
        Action::PoolRelease(target, expected) => {
            encode(store.end_pool_claim(&target, End::Released, Some(expected))?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
