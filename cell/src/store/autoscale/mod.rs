use rusqlite::{Connection, params};

use super::{
    ControllerStore, StoreError,
    receipts::{self, RequestKind},
    records, workloads,
};
use crate::{
    autoscale::{Action, Control, Decision, Mode, Mutation, Policy, Progress, Source},
    domain::{RequestId, WorkloadId, restart::BootTime},
    workload::{DesiredSelection, Lifecycle, Workload},
};

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS autoscale_policies(workload TEXT PRIMARY KEY
        REFERENCES workloads(id),record TEXT NOT NULL);",
    )?;
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS autoscale_queues(workload TEXT PRIMARY KEY
        REFERENCES workloads(id),record TEXT NOT NULL);",
    )?;
    Ok(())
}

const PUT: &str = "
    INSERT INTO autoscale_policies (workload, record) VALUES (?1, ?2)
    ON CONFLICT(workload) DO UPDATE SET record = excluded.record";

const ACTIVE: &str = "
    SELECT p.record FROM autoscale_policies p
    JOIN workloads w ON w.id = p.workload
    WHERE json_extract(w.record, '$.state.kind') = 'active'
    ORDER BY p.workload";

pub(crate) fn get(connection: &Connection, id: WorkloadId) -> Result<Option<Control>, StoreError> {
    records::get(
        connection,
        "SELECT record FROM autoscale_policies WHERE workload = ?1",
        [id],
    )
}

pub(crate) fn put(connection: &Connection, control: &Control) -> Result<(), StoreError> {
    connection.execute(PUT, params![control.workload, records::encode(control)?])?;
    Ok(())
}

fn increment(value: u64) -> Result<u64, StoreError> {
    value
        .checked_add(1)
        .ok_or_else(|| StoreError::Conflict("autoscale generation exhausted".into()))
}

pub(crate) fn configured_count(
    connection: &Connection,
    workload: &Workload,
    policy: Option<&Policy>,
    initial: u16,
) -> Result<u16, StoreError> {
    Ok(
        if let Some(current) = get(connection, workload.id)?
            && Some(&current.policy) == policy
        {
            // An unchanged declaration does not seize the scaler's count or undo a manual pause.
            workload.desired_replicas
        } else {
            initial
        },
    )
}

pub(crate) fn configure(
    connection: &Connection,
    workload: &Workload,
    policy: Option<&Policy>,
) -> Result<bool, StoreError> {
    let old = get(connection, workload.id)?;
    let Some(policy) = policy else {
        if old.is_some() {
            super::autoscale_queue::supersede(connection, workload.id, "policy removed")?;
            connection.execute(
                "DELETE FROM autoscale_policies WHERE workload = ?1",
                [workload.id],
            )?;
            return Ok(true);
        }
        return Ok(false);
    };
    if matches!(
        policy.source,
        Source::Connections { .. } | Source::Http { .. }
    ) && !workload.managed_publications()
    {
        return Err(StoreError::Conflict(
            "autoscaling requires service-owned publications".into(),
        ));
    }

    if old.as_ref().is_some_and(|old| old.policy == *policy) {
        return Ok(false);
    }

    super::autoscale_queue::supersede(connection, workload.id, "policy replaced")?;
    let mode = old.as_ref().map_or(Mode::Active, |old| old.mode.clone());
    let progress = if matches!(mode, Mode::Paused { .. }) {
        Progress::Paused
    } else {
        Progress::Blocked {
            reason: "waiting for fresh demand observations".into(),
        }
    };
    let control = Control {
        workload: workload.id,
        generation: old
            .as_ref()
            .map_or(Ok(1), |old| increment(old.generation))?,
        policy: policy.clone(),
        mode,
        demand: None,
        window: None,
        cooldown_until: None,
        last_decision: old.and_then(|old| old.last_decision),
        progress,
        observer: None,
        observer_started: None,
    };
    put(connection, &control)?;
    Ok(true)
}

pub(crate) fn pause(
    connection: &Connection,
    id: WorkloadId,
    reason: &str,
) -> Result<(), StoreError> {
    super::autoscale_queue::supersede(connection, id, reason)?;
    if let Some(mut control) = get(connection, id)? {
        control.generation = increment(control.generation)?;
        control.mode = Mode::Paused {
            reason: reason.into(),
        };
        control.window = None;
        control.progress = Progress::Paused;
        put(connection, &control)?;
    }
    Ok(())
}

impl ControllerStore {
    pub fn autoscale(&self, workload: WorkloadId) -> Result<Option<Control>, StoreError> {
        get(&self.connection, workload)
    }

    pub(crate) fn autoscale_controls(&self) -> Result<Vec<Control>, StoreError> {
        records::list(&self.connection, ACTIVE, [])
    }

    pub fn mutate_autoscale(
        &mut self,
        target: &str,
        mutation: &Mutation,
    ) -> Result<Workload, StoreError> {
        let tx = self.connection.write()?;
        if let Some(old) =
            receipts::get::<workloads::Request>(&tx, RequestKind::Workload, mutation.request_id)?
        {
            return match old {
                workloads::Request::Autoscale {
                    target: original,
                    workload,
                    action,
                } if mutation.action == action
                    && (target == original || target == workload.to_string()) =>
                {
                    workloads::find_by_id(&tx, workload)
                }
                _ => Err(StoreError::Conflict(
                    "workload request ID already belongs to another mutation or target".into(),
                )),
            };
        }

        let workload = workloads::find(&tx, target)?;
        if workload.state != Lifecycle::Active {
            return Err(StoreError::Conflict(
                "autoscale ownership requires an active service".into(),
            ));
        }

        let mut control = get(&tx, workload.id)?
            .ok_or_else(|| StoreError::Conflict("service has no autoscale policy".into()))?;
        match mutation.action {
            Action::Pause => pause(&tx, workload.id, "operator pause")?,
            Action::Resume => {
                let revision = workloads::revision(&tx, workload.revision)?;
                control.policy.validate(&revision.spec)?;
                if workload.desired_replicas < control.policy.min_replicas
                    || workload.desired_replicas > control.policy.max_replicas
                {
                    return Err(StoreError::Conflict(
                        "scale the service within autoscale bounds before resuming the policy"
                            .into(),
                    ));
                }

                control.generation = increment(control.generation)?;
                control.mode = Mode::Active;
                control.window = None;
                control.demand = None;
                control.observer = None;
                control.progress = Progress::Blocked {
                    reason: "waiting for fresh demand observations".into(),
                };
                put(&tx, &control)?;
            }
        }

        receipts::insert(
            &tx,
            RequestKind::Workload,
            mutation.request_id,
            &workloads::Request::Autoscale {
                target: target.into(),
                workload: workload.id,
                action: mutation.action,
            },
        )?;
        tx.commit()?;
        Ok(workload)
    }

    pub(crate) fn observe_autoscale(
        &mut self,
        expected_workload: u64,
        mut next: Control,
        target: Option<u16>,
        now: &BootTime,
    ) -> Result<bool, StoreError> {
        let tx = self.connection.write()?;
        let Some(current) = get(&tx, next.workload)? else {
            return Ok(false);
        };
        let mut workload = workloads::find_by_id(&tx, next.workload)?;
        if workload.state != Lifecycle::Active
            || workload.generation != expected_workload
            || current.generation != next.generation
            || current.policy != next.policy
            || current.mode != next.mode
        {
            return Ok(false);
        }

        if let Some(target) = target {
            if current.mode != Mode::Active
                || target < current.policy.min_replicas
                || target > current.policy.max_replicas
                || workload.desired_replicas.abs_diff(target) != 1
            {
                return Err(StoreError::Conflict(
                    "automatic count change no longer satisfies policy ownership or bounds".into(),
                ));
            }

            let demand = next.demand.clone().ok_or_else(|| {
                StoreError::Conflict("automatic decision has no complete demand sample".into())
            })?;
            let decision = Decision {
                request_id: RequestId::new(),
                accepted_at: now.clone(),
                policy_generation: current.generation,
                workload_generation: workload.generation,
                previous_replicas: workload.desired_replicas,
                desired_replicas: target,
                demand,
                reason: match current.policy.source {
                    Source::Connections { .. } => "sustained connection demand".into(),
                    Source::Http { .. } if workload.desired_replicas == 0 => {
                        "HTTP activation from zero".into()
                    }
                    Source::Http { .. } => "sustained waiting and active HTTP requests".into(),
                    Source::Queue { .. } if workload.desired_replicas == 0 => {
                        "queue activation from zero".into()
                    }
                    Source::Queue { .. } => "sustained queued and active task demand".into(),
                },
            };
            if target < workload.desired_replicas
                && matches!(current.policy.source, Source::Queue { .. })
            {
                super::autoscale_queue::commit_retirement(&tx, &mut workload, &current, &decision)?;
            }

            workloads::scale_in_transaction(&tx, &mut workload, target)?;
            let selection = DesiredSelection {
                revision: workload.revision,
                replicas: workload.desired_replicas,
                generation: workload.generation,
                template_generation: workload.template_generation,
            };
            receipts::insert(
                &tx,
                RequestKind::Workload,
                decision.request_id,
                &workloads::Request::AutomaticScale {
                    workload: workload.id,
                    selection,
                },
            )?;
            next.last_decision = Some(decision);
            next.cooldown_until = Some(now.after(next.policy.cooldown_ms));
            next.window = None;
            next.progress = Progress::Scaling;
        }

        if next != current {
            put(&tx, &next)?;
        }

        tx.commit()?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
