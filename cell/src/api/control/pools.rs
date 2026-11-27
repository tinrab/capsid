use std::path::Path;

use cell_model::{
    AttemptId, RequestId,
    pool::{
        ChangeRequest, Claim as PoolClaim, ClaimRequest, ClaimState, CreateRequest, End, Pool,
        State,
    },
    time::UnixMillis,
};

use super::{Owners, Reply, Request};
use crate::{
    error::{Error, Result},
    host,
    pool::{Inspection, controller},
    store::ControllerStore,
    template::files,
};

pub(crate) struct Create {
    pub(crate) request: CreateRequest,
}

impl Request for Create {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, owners: Owners<'_>) -> Result<Inspection> {
        let Owners {
            root,
            worker,
            store,
            ..
        } = owners;
        let request = self.request;
        if let Some(record) = store.replay_create_pool(&request)? {
            return Ok(store.inspect_pool(record.id)?);
        }

        request.spec.validate()?;
        let run = request.spec.run();
        let template = store.find_template(&request.spec.template)?;
        let (manifest, sandbox) = files::select(root, &template, &run)?;
        worker.validate(&sandbox)?;
        let record = store.create_pool(request, template.id, manifest, sandbox)?;
        Ok(store.inspect_pool(record.id)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Pool>;

    fn run(self, owners: Owners<'_>) -> Result<Vec<Pool>> {
        Ok(owners
            .store
            .list_pools()?
            .into_iter()
            .filter(|record| record.state != State::Removed)
            .collect())
    }
}

pub(crate) struct Get {
    pub(crate) target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, owners: Owners<'_>) -> Result<Inspection> {
        Ok(owners.store.inspect_pool(&self.target)?)
    }
}

pub(crate) struct Change {
    pub(crate) target: String,

    pub(crate) request: ChangeRequest,
}

impl Request for Change {
    type Reply = Pool;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, owners: Owners<'_>) -> Result<Pool> {
        Ok(owners.store.put_pool(&self.target, self.request)?)
    }
}

pub(crate) struct Claim {
    pub(crate) target: String,

    pub(crate) request: ClaimRequest,
}

impl Request for Claim {
    type Reply = PoolClaim;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Owners { root, store, .. }: Owners<'_>) -> Result<PoolClaim> {
        self.commit(root, store)
    }

    // A waiting or reserved claim answers once the pool controller settles it.
    fn respond(self, owners: Owners<'_>, reply: Reply<PoolClaim>) {
        let Owners {
            root,
            store,
            pool_claims,
            ..
        } = owners;
        if reply.is_closed() {
            // No claim was accepted before this connection disappeared.
            return;
        }

        if pool_claims.full() {
            let _ = reply.send(Err(Error::busy("pool reply queue is full")));
            return;
        }

        let request = self.request.request_id;
        match self.commit(root, store) {
            Ok(claim)
                if matches!(
                    claim.state,
                    ClaimState::Waiting { .. } | ClaimState::Reserved { .. }
                ) =>
            {
                pool_claims.hold(request, reply);
            }
            // Accepted mutations and committed claims remain replayable.
            result => {
                let _ = reply.send(result);
            }
        }
    }
}

impl Claim {
    fn commit(self, root: &Path, store: &mut ControllerStore) -> Result<PoolClaim> {
        let claim = store.claim_pool(
            &self.target,
            self.request,
            &host::boot_time()?,
            UnixMillis::now(),
        )?;
        controller::commit_claim(root, store, claim)
    }
}

pub(crate) struct ClaimStatus {
    pub(crate) target: String,
}

impl Request for ClaimStatus {
    type Reply = PoolClaim;

    fn run(self, owners: Owners<'_>) -> Result<PoolClaim> {
        Ok(owners.store.find_pool_claim(&self.target)?)
    }
}

pub(crate) struct ClaimCancel {
    pub(crate) target: String,
}

impl Request for ClaimCancel {
    type Reply = PoolClaim;

    fn run(self, owners: Owners<'_>) -> Result<PoolClaim> {
        Ok(owners
            .store
            .end_pool_claim(&self.target, End::Cancelled, None)?)
    }
}

pub(crate) struct Release {
    pub(crate) target: String,

    pub(crate) attempt: AttemptId,
}

impl Request for Release {
    type Reply = PoolClaim;

    fn run(self, owners: Owners<'_>) -> Result<PoolClaim> {
        Ok(owners
            .store
            .end_pool_claim(&self.target, End::Released, Some(self.attempt))?)
    }
}
