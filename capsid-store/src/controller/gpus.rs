use std::collections::BTreeMap;

use capsid_database::{Result, records};
use capsid_model::{
    DesiredState, Instance, NodeId, ProjectId,
    event::{Detail, Kind as EventKind},
    gpu::{Gpu, Kind, State},
    time::UnixMillis,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::controller::{
    ControllerStore, events, functions, instances, placement, pools, workloads,
};

// A GPU that is back keeps its row, so that the change names its worker.
const PUT_WITHDRAWAL: &str = "
    INSERT INTO gpu_withdrawals (uuid, node, reason) VALUES (?1, ?2, ?3)
    ON CONFLICT(uuid) DO UPDATE SET node = excluded.node, reason = excluded.reason";

const LIST_WITHDRAWN_GPUS: &str = "
    SELECT uuid, reason FROM gpu_withdrawals
    WHERE node = ?1 AND reason IS NOT NULL ORDER BY uuid";

const GPU_STATE: &str = "SELECT record FROM gpu_states WHERE node = ?1 AND uuid = ?2";

const PUT_GPU_STATE: &str =
    "INSERT OR REPLACE INTO gpu_states (node, uuid, record) VALUES (?1, ?2, ?3)";

// What the last report said about a GPU.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Observed {
    uuid: String,

    node: NodeId,

    kind: Kind,

    state: State,
}

// GPUs belong to the operator, whose project is the default one.
impl events::Evented for Observed {
    const KIND: EventKind = EventKind::Gpu;

    fn project(&self) -> ProjectId {
        ProjectId::DEFAULT
    }

    fn object(&self) -> String {
        self.uuid.clone()
    }

    fn name(&self) -> Option<String> {
        Some(self.kind.to_string())
    }

    fn state(&self) -> String {
        self.state.kind().to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let mut details = Vec::new();
        if before.is_none() {
            details.push(Detail::Worker { worker: after.node });
        }

        if let Some(reason) = after.state.reason()
            && before.and_then(|before| before.state.reason()) != Some(reason)
        {
            details.push(Detail::Reason {
                reason: reason.to_owned(),
            });
        }
        details
    }
}

// Whether an owner starts another instance in the place of this one. A job or
// a single instance ends as its program does.
fn replaceable(connection: &Connection, instance: &Instance) -> Result<bool> {
    Ok(instance.desired == DesiredState::Running
        && (functions::owning_runner(connection, instance.id)?.is_some()
            || pools::get_waiting_member(connection, instance.id)?.is_some()
            || workloads::get_owner(connection, instance.id)?
                .is_some_and(|workload| workload.job.is_none())))
}

impl ControllerStore {
    // Tells what changed about a worker's GPUs, and replaces what runs on one
    // that failed.
    pub fn observe_gpus(&mut self, node: NodeId, gpus: &[Gpu], now: UnixMillis) -> Result<()> {
        for gpu in gpus {
            let seen = Observed {
                uuid: gpu.uuid.clone(),
                node,
                kind: gpu.kind.clone(),
                state: gpu.state.clone(),
            };
            let before: Option<Observed> =
                records::get(&self.connection, GPU_STATE, params![node, gpu.uuid])?;
            let holder = match (&gpu.state, gpu.holder) {
                (State::Unhealthy { .. }, Some(holder)) => {
                    instances::get(&self.connection, holder)?
                        .filter(|instance| instance.worker == node)
                }
                _ => None,
            };
            let failed = match holder {
                Some(instance) if replaceable(&self.connection, &instance)? => Some(instance.id),
                _ => None,
            };
            if before.as_ref() == Some(&seen) && failed.is_none() {
                continue;
            }

            let tx = self.connection.write()?;
            if before.as_ref() != Some(&seen) {
                records::execute(
                    &tx,
                    PUT_GPU_STATE,
                    params![node, gpu.uuid, records::encode(&seen)?],
                )?;
                events::record(&tx, before.as_ref(), &seen, now)?;
            }

            if let (Some(instance), Some(reason)) = (failed, gpu.state.reason()) {
                let reason = format!("its GPU failed: {reason}");
                placement::displace(&tx, instance, &reason, now)?;
            }

            tx.commit()?;
        }
        Ok(())
    }

    // Takes a GPU out of service for a reason, or puts it back without one. What
    // runs on it goes on.
    pub fn withdraw_gpu(&mut self, node: NodeId, uuid: &str, reason: Option<&str>) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(&tx, PUT_WITHDRAWAL, params![uuid, node, reason])?;
        tx.commit()
    }

    pub fn list_withdrawn_gpus(&self, node: NodeId) -> Result<BTreeMap<String, String>> {
        Ok(
            records::rows(&self.connection, LIST_WITHDRAWN_GPUS, [node], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .into_iter()
            .collect(),
        )
    }
}
