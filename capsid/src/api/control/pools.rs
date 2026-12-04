use capsid_model::{
    AttemptId, RequestId, Valid,
    pool::{
        ChangeRequest, Claim as PoolClaim, ClaimRequest, ClaimState, CreateRequest, End,
        Inspection, Pool, State,
    },
};

use capsid_controller::{Context, Reply, Request};
use capsid_workload::pool::controller;
use capsid_template::files;
use capsid_error::{Error, Result};

pub(crate) struct Create {
    pub(crate) request: CreateRequest,
}

impl Request for Create {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let Context {
            root,
            worker,
            store,
            ..
        } = context;
        let request = self.request;
        if let Some(record) = store.replay_create_pool(&request)? {
            return Ok(store.inspect_pool(record.id)?);
        }

        let spec = Valid::create(request.spec)?;
        let run = spec.run();
        let template = store.find_template(&spec.template)?;
        let (manifest, sandbox) = files::select(root, &template, &run)?;
        worker.validate(&sandbox)?;
        let record = store.create_pool(request.request_id, spec, template.id, manifest, sandbox)?;
        Ok(store.inspect_pool(record.id)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Pool>;

    fn run(self, context: Context<'_>) -> Result<Vec<Pool>> {
        Ok(context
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

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_pool(&self.target)?)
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

    fn run(self, context: Context<'_>) -> Result<Pool> {
        Ok(context.store.put_pool(&self.target, self.request)?)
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

    fn run(self, mut context: Context<'_>) -> Result<PoolClaim> {
        self.commit(&mut context)
    }

    // A waiting or reserved claim answers once the pool controller settles it.
    fn respond(self, mut context: Context<'_>, reply: Reply<PoolClaim>) {
        if reply.is_closed() {
            // No claim was accepted before this connection disappeared.
            return;
        }

        if context.pool_claims.full() {
            let _ = reply.send(Err(Error::busy("pool reply queue is full")));
            return;
        }

        let request = self.request.request_id;
        match self.commit(&mut context) {
            Ok(claim)
                if matches!(
                    claim.state,
                    ClaimState::Waiting { .. } | ClaimState::Reserved { .. }
                ) =>
            {
                context.pool_claims.hold(request, reply);
            }
            // Accepted mutations and committed claims remain replayable.
            result => {
                let _ = reply.send(result);
            }
        }
    }
}

impl Claim {
    fn commit(self, context: &mut Context<'_>) -> Result<PoolClaim> {
        let claim =
            context
                .store
                .claim_pool(&self.target, self.request, &context.boot, context.wall)?;
        controller::commit_claim(context.root, context.store, claim)
    }
}

pub(crate) struct ClaimStatus {
    pub(crate) target: String,
}

impl Request for ClaimStatus {
    type Reply = PoolClaim;

    fn run(self, context: Context<'_>) -> Result<PoolClaim> {
        Ok(context.store.find_pool_claim(&self.target)?)
    }
}

pub(crate) struct ClaimCancel {
    pub(crate) target: String,
}

impl Request for ClaimCancel {
    type Reply = PoolClaim;

    fn run(self, context: Context<'_>) -> Result<PoolClaim> {
        Ok(context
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

    fn run(self, context: Context<'_>) -> Result<PoolClaim> {
        Ok(context
            .store
            .end_pool_claim(&self.target, End::Released, Some(self.attempt))?)
    }
}
