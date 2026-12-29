use capsid_controller::{Context, Reply, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId, Valid,
    api::ClaimRelease,
    pool::{
        ChangeRequest, Claim as PoolClaim, ClaimRequest, DeployRequest, End, Inspection, Pool,
        RenewRequest, State,
    },
};
use capsid_worker as worker;
use capsid_workload::pool::online;

use crate::control::secrets::require_no_restart;

pub(crate) struct Deploy {
    pub request: DeployRequest,
}

impl Request for Deploy {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let mut request = self.request;
        context.store.resolve_egress(&mut request.spec.egress)?;
        if let Some(record) = context.store.replay_deploy_pool(&request)? {
            return Ok(context.store.inspect_pool(record.id)?);
        }

        let request = Valid::create(request)?;
        let (manifest, sandbox) = context.resolve_prepared(&request.spec.run())?;
        worker::validate_image(context.root, &sandbox)?;
        let record = context
            .store
            .deploy_pool(request, manifest, sandbox, context.wall)?;
        Ok(context.store.inspect_pool(record.id)?)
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
    pub target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_pool(&self.target)?)
    }
}

pub(crate) struct Change {
    pub target: String,

    pub request: ChangeRequest,
}

impl Request for Change {
    type Reply = Pool;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Pool> {
        Ok(context
            .store
            .change_pool(&self.target, &self.request, context.wall)?)
    }
}

pub(crate) struct Claim {
    pub target: String,

    pub request: ClaimRequest,
}

impl Request for Claim {
    type Reply = PoolClaim;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, mut context: Context<'_>) -> Result<PoolClaim> {
        self.commit(&mut context)
    }

    // The answer waits until a worker holds a member for the claim.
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
            Ok(claim) if !claim.settled() => context.pool_claims.hold(request, reply),
            // Accepted mutations and committed claims remain replayable.
            result => {
                let _ = reply.send(result);
            }
        }
    }
}

impl Claim {
    fn commit(self, context: &mut Context<'_>) -> Result<PoolClaim> {
        let request = Valid::create(self.request)?;
        let secrets = &request.settings.secrets;
        require_no_restart(secrets)?;
        context.store.check_bindings(secrets)?;
        let online = online(context)?;
        Ok(context
            .store
            .claim_pool(&self.target, request, &online, context.wall)?)
    }
}

pub(crate) struct GetClaim {
    pub target: String,
}

impl Request for GetClaim {
    type Reply = PoolClaim;

    fn run(self, context: Context<'_>) -> Result<PoolClaim> {
        Ok(context.store.find_pool_claim(&self.target)?)
    }
}

pub(crate) struct Renew {
    pub target: String,

    pub request: RenewRequest,
}

impl Renew {
    fn commit(&self, context: &mut Context<'_>) -> Result<PoolClaim> {
        Ok(context
            .store
            .renew_pool_claim(&self.target, &self.request, context.wall)?)
    }
}

impl Request for Renew {
    type Reply = PoolClaim;

    fn run(self, mut context: Context<'_>) -> Result<PoolClaim> {
        self.commit(&mut context)
    }

    // The answer waits until the worker started the lease anew.
    fn respond(self, mut context: Context<'_>, reply: Reply<PoolClaim>) {
        if context.pool_claims.full() {
            let _ = reply.send(Err(Error::busy("pool reply queue is full")));
            return;
        }

        match self.commit(&mut context) {
            Ok(claim) => context.pool_claims.hold(claim.request.request_id, reply),
            Err(error) => {
                let _ = reply.send(Err(error));
            }
        }
    }
}

pub(crate) struct CancelClaim {
    pub target: String,
}

impl Request for CancelClaim {
    type Reply = PoolClaim;

    fn run(self, context: Context<'_>) -> Result<PoolClaim> {
        Ok(context
            .store
            .end_pool_claim(&self.target, End::Cancelled, None)?)
    }
}

pub(crate) struct Release {
    pub target: String,

    pub request: ClaimRelease,
}

impl Request for Release {
    type Reply = PoolClaim;

    fn run(self, context: Context<'_>) -> Result<PoolClaim> {
        let attempt = self.request.expected_attempt;
        Ok(context
            .store
            .end_pool_claim(&self.target, End::Released, Some(attempt))?)
    }
}
