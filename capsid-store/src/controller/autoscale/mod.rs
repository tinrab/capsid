use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    RequestId, WorkloadId,
    autoscale::{Action, Control, Decision, Mode, Mutation, Policy, Progress, Source},
    profile::Ceiling,
    time::{BootTime, UnixMillis},
    workload::{DesiredSelection, Lifecycle, Workload},
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, autoscale_queue, projects, workloads},
    named,
    receipts::{self, RequestKind},
};

const PUT_AUTOSCALE_POLICY: &str = "
    INSERT INTO autoscale_policies (workload, record) VALUES (?1, ?2)
    ON CONFLICT(workload) DO UPDATE SET record = excluded.record";

const ACTIVE_AUTOSCALE_POLICIES: &str = "
    SELECT p.record FROM autoscale_policies p
    JOIN workloads w ON w.id = p.workload
    WHERE w.state = 'active'
    ORDER BY p.workload";

const AUTOSCALE_POLICY_BY_WORKLOAD: &str =
    "SELECT record FROM autoscale_policies WHERE workload = ?1";

const DELETE_AUTOSCALE_POLICY_BY_WORKLOAD: &str =
    "DELETE FROM autoscale_policies WHERE workload = ?1";

pub(crate) fn get(connection: &Connection, id: WorkloadId) -> Result<Option<Control>> {
    records::get(connection, AUTOSCALE_POLICY_BY_WORKLOAD, [id])
}

pub(crate) fn put(connection: &Connection, control: &Control) -> Result<()> {
    records::execute(
        connection,
        PUT_AUTOSCALE_POLICY,
        params![control.workload, records::encode(control)?],
    )?;
    Ok(())
}

fn increment(value: u64) -> Result<u64> {
    value
        .checked_add(1)
        .ok_or_else(|| StoreError::conflict("autoscale generation exhausted"))
}

pub(crate) fn configured_count(
    connection: &Connection,
    workload: &Workload,
    policy: Option<&Policy>,
    initial: u16,
) -> Result<u16> {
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
) -> Result<bool> {
    let old = get(connection, workload.id)?;
    let Some(policy) = policy else {
        if old.is_some() {
            autoscale_queue::supersede(connection, workload.id, "policy removed")?;
            records::execute(
                connection,
                DELETE_AUTOSCALE_POLICY_BY_WORKLOAD,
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

    autoscale_queue::supersede(connection, workload.id, "policy replaced")?;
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

pub(crate) fn pause(connection: &Connection, id: WorkloadId, reason: &str) -> Result<()> {
    autoscale_queue::supersede(connection, id, reason)?;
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
    pub fn get_autoscale(&self, workload: WorkloadId) -> Result<Option<Control>> {
        get(&self.connection, workload)
    }

    pub fn list_autoscale_controls(&self) -> Result<Vec<Control>> {
        records::list(&self.connection, ACTIVE_AUTOSCALE_POLICIES, [])
    }

    pub fn put_autoscale(
        &mut self,
        target: impl Into<Target<WorkloadId>>,
        mutation: &Mutation,
    ) -> Result<Workload> {
        let target = target.into();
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
                } if mutation.action == action && target.matches(&workload, &original) => {
                    Some(workload)
                }
                _ => None,
            },
        )?;
        if let Some(workload) = replayed {
            return workloads::find(&tx, workload);
        }

        let workload = named::find_named::<Workload>(&tx, self.scope, &target)?;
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
                target: target.to_string(),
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
        wall: UnixMillis,
        boot: &BootTime,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let Some(current) = get(&tx, next.workload)? else {
            return Ok(false);
        };
        let mut workload = workloads::find(&tx, next.workload)?;
        if workload.state != Lifecycle::Active
            || workload.generation != expected_workload
            || current.generation != next.generation
            || current.policy != next.policy
            || current.mode != next.mode
        {
            return Ok(false);
        }

        if let Some(target) = within_ceiling(&tx, &workload, target, &mut next)? {
            let decision = decide(&current, &next, &workload, target, boot)?;
            if target < workload.desired_replicas
                && matches!(current.policy.source, Source::Queue { .. })
            {
                autoscale_queue::commit_retirement(&tx, &mut workload, &current, &decision)?;
            }

            workloads::scale_in_transaction(&tx, &mut workload, target, wall)?;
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
            next.cooldown_until = Some(boot.after(next.policy.cooldown_ms));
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

// A ceiling lowered under the policy's maximum holds the workload where it is
// instead of failing every decision; `next` says why it is blocked.
fn within_ceiling(
    tx: &Connection,
    workload: &Workload,
    target: Option<u16>,
    next: &mut Control,
) -> Result<Option<u16>> {
    let Some(wanted) = target.filter(|wanted| *wanted > workload.desired_replicas) else {
        return Ok(target);
    };
    let terms = projects::terms(tx, workload.project)?;
    match terms.check(Ceiling::WorkloadReplicas, u64::from(wanted)) {
        Ok(()) => Ok(Some(wanted)),
        Err(refused) => {
            next.progress = Progress::Blocked {
                reason: refused.to_string(),
            };
            Ok(None)
        }
    }
}

fn decide(
    current: &Control,
    next: &Control,
    workload: &Workload,
    target: u16,
    boot: &BootTime,
) -> Result<Decision> {
    if current.mode != Mode::Active
        || target < current.policy.min_replicas
        || target > current.policy.max_replicas
        || workload.desired_replicas.abs_diff(target) != 1
    {
        return Err(StoreError::conflict(
            "automatic count change no longer satisfies policy ownership or bounds",
        ));
    }

    let demand = next
        .demand
        .clone()
        .ok_or_else(|| StoreError::conflict("automatic decision has no complete demand sample"))?;
    Ok(Decision {
        request_id: RequestId::new(),
        accepted_at: boot.clone(),
        policy_generation: current.generation,
        workload_generation: workload.generation,
        previous_replicas: workload.desired_replicas,
        desired_replicas: target,
        demand,
        reason: reason(&current.policy.source, workload.desired_replicas).into(),
    })
}

fn reason(source: &Source, replicas: u16) -> &'static str {
    match source {
        Source::Connections { .. } => "sustained connection demand",
        Source::Http { .. } if replicas == 0 => "HTTP activation from zero",
        Source::Http { .. } => "sustained waiting and active HTTP requests",
        Source::Queue { .. } if replicas == 0 => "queue activation from zero",
        Source::Queue { .. } => "sustained queued and active task demand",
    }
}

#[cfg(test)]
mod tests;
