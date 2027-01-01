use std::time::Duration;

use capsid_client::Client;
use capsid_core::{Category, random::Rng};
use capsid_model::{
    FaultId, IdempotentRequest, Instance, InstanceId, Name,
    api::route,
    fault::{self, Fault},
    ledger::{Claimed, ShardStatus, Tail, Writer},
    workload::{Inspection, State},
};
use capsid_protocol::RequestId;
use tokio::time;

use crate::error::{Error, Result};

// The leader may be busy, or move, while faults hit what it runs.
const TRIES: u32 = 5;

const RETRY_DELAY: Duration = Duration::from_secs(1);

// The replicas that have a sandbox, by their numbers.
pub(crate) fn running(inspection: Inspection) -> Vec<(u16, Instance)> {
    inspection
        .replicas
        .into_iter()
        .filter(|entry| matches!(entry.replica.state, State::Bound { .. }))
        .filter_map(|entry| Some((entry.replica.ordinal, entry.instance?)))
        .collect()
}

// What a check asks of Capsid.
pub(crate) struct Api<'c>(pub(crate) &'c Client);

impl Api<'_> {
    // Tries again what may work a moment later. A request that changes
    // something carries an ID, so it's done once however often it is sent.
    async fn patiently<T>(
        &self,
        ask: impl AsyncFn(&Client) -> capsid_client::Result<T>,
    ) -> Result<T> {
        let mut tries = 1;
        loop {
            match ask(self.0).await {
                Err(error)
                    if tries < TRIES
                        && matches!(
                            error.category(),
                            Category::Busy | Category::TimedOut | Category::Internal
                        ) =>
                {
                    tries += 1;
                    time::sleep(RETRY_DELAY).await;
                }
                answered => return Ok(answered?),
            }
        }
    }

    // The instances of the workload's replicas that serve, by their numbers.
    pub(crate) async fn workload(&self, workload: &Name) -> Result<Inspection> {
        let path = route::workload(workload);
        self.patiently(async |client| client.get(&path).await).await
    }

    pub(crate) async fn replicas(&self, workload: &Name) -> Result<Vec<(u16, Instance)>> {
        Ok(running(self.workload(workload).await?))
    }

    // The first page of the ledger's shards.
    pub(crate) async fn shards(&self, ledger: &Name) -> Result<Vec<ShardStatus>> {
        let path = route::ledger_shards(ledger);
        self.patiently(async |client| client.get(&path).await).await
    }

    // One of the shards that take entries, which `number` chooses.
    pub(crate) async fn shard(&self, ledger: &Name, number: u32) -> Result<u32> {
        let mut current: Vec<_> = self
            .shards(ledger)
            .await?
            .into_iter()
            .filter(|status| status.shard.is_current())
            .map(|status| status.shard.number)
            .collect();
        if current.is_empty() {
            return Err(Error::busy("no shard of the ledger takes entries"));
        }

        current.sort_unstable();
        Ok(current[Rng::new(number.into()).index(current.len())])
    }

    async fn tail(&self, ledger: &Name, shard: u32) -> Result<Tail> {
        let path = format!("{}?shard={shard}", route::ledger_tail(ledger));
        self.patiently(async |client| client.get(&path).await).await
    }

    // Whether anybody ever claimed a shard of the ledger.
    pub(crate) async fn claimed(&self, ledger: &Name) -> Result<bool> {
        for status in self.shards(ledger).await? {
            if self.tail(ledger, status.shard.number).await?.epoch > 0 {
                return Ok(true);
            }
        }
        Ok(false)
    }

    // The instance that holds the shard's claim.
    pub(crate) async fn holder(&self, ledger: &Name, shard: u32) -> Result<Option<InstanceId>> {
        let tail = self.tail(ledger, shard).await?;
        Ok(tail.holder.and_then(|holder| match holder.writer {
            Writer::Attempt { instance, .. } => Some(instance),
            Writer::Operator => None,
        }))
    }

    // Leaves the shard without a holder, whoever had its claim.
    pub(crate) async fn take_claim(&self, ledger: &Name, shard: u32) -> Result<()> {
        let claim = format!("{}?shard={shard}", route::ledger_claim(ledger));
        let claimed = self.write(&claim).await?;
        let release = format!(
            "{}?shard={shard}&epoch={}",
            route::ledger_release(ledger),
            claimed.epoch
        );
        let _: Claimed = self.write(&release).await?;
        Ok(())
    }

    async fn write(&self, path: &str) -> Result<Claimed> {
        let request = RequestId::new();
        self.patiently(async |client| client.ledger_write(path, request, Vec::new()).await)
            .await
    }

    pub(crate) async fn inject(&self, spec: fault::Spec) -> Result<Fault> {
        let request = fault::CreateRequest {
            request_id: RequestId::new(),
            spec,
        };
        self.patiently(async |client| client.post(route::FAULTS, &request).await)
            .await
    }

    pub(crate) async fn fault(&self, fault: FaultId) -> Result<Fault> {
        let path = route::fault(fault);
        self.patiently(async |client| client.get(&path).await).await
    }

    pub(crate) async fn end(&self, fault: FaultId) -> Result<Fault> {
        let request = IdempotentRequest {
            request_id: RequestId::new(),
        };
        let path = route::fault_remove(fault);
        self.patiently(async |client| client.post(&path, &request).await)
            .await
    }
}
