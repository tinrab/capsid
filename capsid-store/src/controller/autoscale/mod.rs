use capsid_model::{
    RequestId, WorkloadId,
    autoscale::{Action, Control, Decision, Mode, Mutation, Policy, Progress, Source},
    time::BootTime,
    workload::{DesiredSelection, Lifecycle, Workload},
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore, StoreError,
    receipts::{self, RequestKind},
    records, workloads,
};

const PUT: &str = "
    INSERT INTO autoscale_policies (workload, record) VALUES (?1, ?2)
    ON CONFLICT(workload) DO UPDATE SET record = excluded.record";

const ACTIVE: &str = "
    SELECT p.record FROM autoscale_policies p
    JOIN workloads w ON w.id = p.workload
    WHERE w.state = 'active'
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
        .ok_or_else(|| StoreError::conflict("autoscale generation exhausted"))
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
        return Err(StoreError::conflict(
            "autoscaling requires service-owned publications",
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
    pub fn get_autoscale(&self, workload: WorkloadId) -> Result<Option<Control>, StoreError> {
        get(&self.connection, workload)
    }

    pub fn list_autoscale_controls(&self) -> Result<Vec<Control>, StoreError> {
        records::list(&self.connection, ACTIVE, [])
    }

    pub fn put_autoscale(
        &mut self,
        target: &str,
        mutation: &Mutation,
    ) -> Result<Workload, StoreError> {
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Workload,
            mutation.request_id,
            |old: workloads::Request| match old {
                workloads::Request::Autoscale {
                    target: original,
                    workload,
                    action,
                } if mutation.action == action
                    && (target == original || target == workload.to_string()) =>
                {
                    Some(workload)
                }
                _ => None,
            },
        )?;
        if let Some(workload) = replayed {
            return workloads::find_by_id(&tx, workload);
        }

        let workload = workloads::find(&tx, self.scope, target)?;
        if workload.state != Lifecycle::Active {
            return Err(StoreError::conflict(
                "autoscale ownership requires an active service",
            ));
        }

        let mut control = get(&tx, workload.id)?
            .ok_or_else(|| StoreError::conflict("service has no autoscale policy"))?;
        match mutation.action {
            Action::Pause => pause(&tx, workload.id, "operator pause")?,
            Action::Resume => {
                let revision = workloads::revision(&tx, workload.revision)?;
                revision.spec.validate_autoscale(&control.policy)?;
                if workload.desired_replicas < control.policy.min_replicas
                    || workload.desired_replicas > control.policy.max_replicas
                {
                    return Err(StoreError::conflict(
                        "scale the service within autoscale bounds before resuming the policy",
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
            self.scope,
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

    pub fn observe_autoscale(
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
                return Err(StoreError::conflict(
                    "automatic count change no longer satisfies policy ownership or bounds",
                ));
            }

            let demand = next.demand.clone().ok_or_else(|| {
                StoreError::conflict("automatic decision has no complete demand sample")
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
                self.scope,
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
