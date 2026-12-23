use std::collections::BTreeMap;

use capsid_core::ErrorReport as _;
use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, RequestId, WorkloadId,
    autoscale::{Action, Control, Decision, Measured, Mode, Mutation, Policy, Source},
    profile::Ceiling,
    time::UnixMillis,
    workload::{DesiredSelection, Lifecycle, Workload},
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, autoscale_queue, projects, workloads},
    named,
    receipts::{self, RequestKind},
    scope::Scope,
};

const PUT_AUTOSCALE_POLICY: &str = "
    INSERT INTO autoscale_policies (workload, record) VALUES (?1, ?2)
    ON CONFLICT(workload) DO UPDATE SET record = excluded.record";

const LIST_ACTIVE_AUTOSCALE_POLICIES: &str = "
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

fn next_generation(control: &Control) -> Result<u64> {
    records::next_sequence(control.generation, "autoscale generation")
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
            // An unchanged declaration does not seize the scaler's count or
            // undo a manual pause.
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
    let control = Control {
        workload: workload.id,
        generation: old.as_ref().map_or(Ok(1), next_generation)?,
        policy: policy.clone(),
        mode,
        last_decision: old.and_then(|old| old.last_decision),
    };
    put(connection, &control)?;
    Ok(true)
}

pub(crate) fn pause(connection: &Connection, id: WorkloadId, reason: &str) -> Result<()> {
    autoscale_queue::supersede(connection, id, reason)?;
    if let Some(mut control) = get(connection, id)? {
        control.generation = next_generation(&control)?;
        control.mode = Mode::Paused {
            reason: reason.into(),
        };
        put(connection, &control)?;
    }
    Ok(())
}

impl ControllerStore {
    pub fn get_autoscale(&self, workload: WorkloadId) -> Result<Option<Control>> {
        get(&self.connection, workload)
    }

    pub fn list_autoscale_controls(&self) -> Result<Vec<Control>> {
        records::list(&self.connection, LIST_ACTIVE_AUTOSCALE_POLICIES, [])
    }

    pub fn put_autoscale(
        &mut self,
        target: impl Into<Target<WorkloadId>>,
        mutation: &Mutation,
        now: UnixMillis,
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
                let revision = workloads::find_revision(&tx, workload.revision)?;
                revision.spec.validate_autoscale(&control.policy)?;
                if workload.desired_replicas < control.policy.min_replicas
                    || workload.desired_replicas > control.policy.max_replicas
                {
                    return Err(StoreError::conflict(
                        "scale the service within autoscale bounds before resuming the policy",
                    ));
                }

                control.generation = next_generation(&control)?;
                control.mode = Mode::Active;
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
            now,
        )?;
        tx.commit()?;
        Ok(workload)
    }

    // Applies a count that the autoscaler chose from what it last read. `busy`
    // says how much each attempt carries, to stop the ones with the least.
    pub fn scale_automatically(
        &mut self,
        read: &Workload,
        control: &Control,
        target: u16,
        measured: Measured,
        busy: &BTreeMap<AttemptId, u32>,
        now: UnixMillis,
    ) -> Result<Scaled> {
        let tx = self.connection.write()?;
        let Some(mut current) = get(&tx, read.id)? else {
            return Ok(Scaled::Superseded);
        };
        let mut workload = workloads::find(&tx, read.id)?;
        if workload.state != Lifecycle::Active
            || workload.generation != read.generation
            || current != *control
            || current.mode != Mode::Active
        {
            return Ok(Scaled::Superseded);
        }

        let policy = &current.policy;
        if !(policy.min_replicas..=policy.max_replicas).contains(&target) {
            return Err(StoreError::conflict(
                "automatic count change is outside the policy's bounds",
            ));
        }

        // A ceiling lowered under the policy's maximum holds the workload where
        // it is instead of failing every decision.
        let terms = projects::terms(&tx, workload.project)?;
        if target > workload.desired_replicas
            && let Err(refused) = terms.check(Ceiling::WorkloadReplicas, u64::from(target))
        {
            return Ok(Scaled::Refused(refused.report().to_string()));
        }

        let decision = Decision {
            request_id: RequestId::new(),
            accepted_at: now,
            policy_generation: current.generation,
            workload_generation: workload.generation,
            previous_replicas: workload.desired_replicas,
            desired_replicas: target,
            measured,
        };
        if target < workload.desired_replicas && matches!(policy.source, Source::Queue { .. }) {
            autoscale_queue::commit_retirement(&tx, &mut workload, &current, &decision, now)?;
        }

        workloads::scale_in_transaction(&tx, &mut workload, target, busy, now)?;
        // The control actor acts outside any project, but the workload's own
        // project looks its decisions up.
        receipts::insert(
            &tx,
            Scope::Project(workload.project),
            RequestKind::Workload,
            decision.request_id,
            &workloads::Request::AutomaticScale {
                workload: workload.id,
                selection: DesiredSelection {
                    revision: workload.revision,
                    replicas: workload.desired_replicas,
                    generation: workload.generation,
                    template_generation: workload.template_generation,
                },
            },
            now,
        )?;
        current.last_decision = Some(decision);
        put(&tx, &current)?;
        tx.commit()?;
        Ok(Scaled::Applied)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scaled {
    Applied,

    // Something changed since the autoscaler read it; it looks again.
    Superseded,

    Refused(String),
}

#[cfg(test)]
mod tests;
