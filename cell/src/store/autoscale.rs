//! Policy ownership shares the declaration transaction and workload receipt namespace.

use super::{ControllerStore, StoreError, workloads};
use crate::{
    autoscale::{Action, Control, Decision, Mode, Mutation, Policy, Progress, Source},
    domain::{RequestId, WorkloadId},
    restart::BootTime,
    workload::{DesiredSelection, Lifecycle, Workload},
};
use rusqlite::{Connection, OptionalExtension as _, TransactionBehavior, params};

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch("CREATE TABLE IF NOT EXISTS autoscale_policies(workload TEXT PRIMARY KEY REFERENCES workloads(id),record TEXT NOT NULL);")?;
    connection.execute_batch("CREATE TABLE IF NOT EXISTS autoscale_queues(workload TEXT PRIMARY KEY REFERENCES workloads(id),record TEXT NOT NULL);")?;
    Ok(())
}

pub(super) fn read(connection: &Connection, id: WorkloadId) -> Result<Option<Control>, StoreError> {
    connection
        .query_row(
            "SELECT record FROM autoscale_policies WHERE workload=?1",
            [id.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|value| serde_json::from_str(&value).map_err(StoreError::from))
        .transpose()
}
pub(super) fn save(connection: &Connection, value: &Control) -> Result<(), StoreError> {
    connection.execute("INSERT INTO autoscale_policies(workload,record) VALUES(?1,?2) ON CONFLICT(workload) DO UPDATE SET record=excluded.record", params![value.workload.to_string(), serde_json::to_string(value)?])?;
    Ok(())
}
fn increment(value: u64) -> Result<u64, StoreError> {
    value
        .checked_add(1)
        .ok_or_else(|| StoreError::Conflict("autoscale generation exhausted".into()))
}

pub(super) fn configured_count(
    connection: &Connection,
    workload: &Workload,
    policy: Option<&Policy>,
    initial: u16,
) -> Result<u16, StoreError> {
    Ok(
        if let Some(current) = read(connection, workload.id)?
            && Some(&current.policy) == policy
        {
            // An unchanged declaration does not seize the scaler's count or undo a manual pause.
            workload.desired_replicas
        } else {
            initial
        },
    )
}

pub(super) fn configure(
    connection: &Connection,
    workload: &Workload,
    policy: Option<&Policy>,
) -> Result<bool, StoreError> {
    let old = read(connection, workload.id)?;
    let Some(policy) = policy else {
        if old.is_some() {
            super::autoscale_queue::supersede(connection, workload.id, "policy removed")?;
            connection.execute(
                "DELETE FROM autoscale_policies WHERE workload=?1",
                [workload.id.to_string()],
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
    save(connection, &control)?;
    Ok(true)
}

pub(super) fn pause(
    connection: &Connection,
    id: WorkloadId,
    reason: &str,
) -> Result<(), StoreError> {
    super::autoscale_queue::supersede(connection, id, reason)?;
    if let Some(mut control) = read(connection, id)? {
        control.generation = increment(control.generation)?;
        control.mode = Mode::Paused {
            reason: reason.into(),
        };
        control.window = None;
        control.progress = Progress::Paused;
        save(connection, &control)?;
    }
    Ok(())
}

impl ControllerStore {
    /// Inspect current policy ownership separately from immutable application revisions.
    pub fn autoscale(&self, workload: WorkloadId) -> Result<Option<Control>, StoreError> {
        read(&self.connection, workload)
    }
    pub(crate) fn autoscale_controls(&self) -> Result<Vec<Control>, StoreError> {
        self.connection.prepare("SELECT p.record FROM autoscale_policies p JOIN workloads w ON w.id=p.workload WHERE json_extract(w.record,'$.state.kind')='active' ORDER BY p.workload")?
            .query_map([], |row| row.get::<_,String>(0))?
            .map(|row| Ok(serde_json::from_str(&row?)?)).collect()
    }
    /// Explicitly transfer desired-count ownership, preserving receipt identity across name reuse.
    pub fn mutate_autoscale(
        &mut self,
        target: &str,
        mutation: &Mutation,
    ) -> Result<Workload, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = workloads::request(&tx, mutation.request_id)? {
            return match old {
                workloads::Request::Autoscale {
                    target: original,
                    workload,
                    action,
                } if mutation.action == action
                    && (target == original || target == workload.to_string()) =>
                {
                    workloads::find(&tx, &workload.to_string())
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
        let mut control = read(&tx, workload.id)?
            .ok_or_else(|| StoreError::Conflict("service has no autoscale policy".into()))?;
        match mutation.action {
            Action::Pause => pause(&tx, workload.id, "operator pause")?,
            Action::Resume => {
                let revision = workloads::revision(&tx, workload.revision)?;
                control
                    .policy
                    .validate(&revision.spec)
                    .map_err(|error| StoreError::Conflict(error.to_string()))?;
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
                save(&tx, &control)?;
            }
        }
        tx.execute(
            "INSERT INTO requests(kind,request,record) VALUES('workload',?1,?2)",
            params![
                mutation.request_id.to_string(),
                serde_json::to_string(&workloads::Request::Autoscale {
                    target: target.into(),
                    workload: workload.id,
                    action: mutation.action
                })?
            ],
        )?;
        tx.commit()?;
        Ok(workload)
    }

    /// Accept an observation and optional one-replica decision only under its original generations.
    pub(crate) fn observe_autoscale(
        &mut self,
        expected_workload: u64,
        mut next: Control,
        target: Option<u16>,
        now: &BootTime,
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(current) = read(&tx, next.workload)? else {
            return Ok(false);
        };
        let mut workload = workloads::find(&tx, &next.workload.to_string())?;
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
            tx.execute(
                "INSERT INTO requests(kind,request,record) VALUES('workload',?1,?2)",
                params![
                    decision.request_id.to_string(),
                    serde_json::to_string(&workloads::Request::AutomaticScale {
                        workload: workload.id,
                        selection
                    })?
                ],
            )?;
            next.last_decision = Some(decision);
            next.cooldown_until = Some(now.after(next.policy.cooldown_ms));
            next.window = None;
            next.progress = Progress::Scaling;
        }
        if next != current {
            save(&tx, &next)?;
        }
        tx.commit()?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        autoscale::{ConnectionDemand, Demand},
        domain::ProcessIdentity,
        workload::{Spec, State},
    };

    fn spec() -> Result<Spec, serde_json::Error> {
        serde_json::from_value(
            serde_json::json!({"name":"web","kind":"service","image":"fixture","egress":"none","publish":["8080:80"],"autoscale":{}}),
        )
    }
    fn demand() -> Demand {
        Demand::Connections(ConnectionDemand {
            publisher: ProcessIdentity {
                pid: 1,
                start_ticks: 1,
            },
            route_generation: 1,
            collected_at: BootTime {
                boot_id: "boot".into(),
                millis: 1,
            },
            serving_connections: 9,
            draining_connections: 0,
            ready_replicas: 1,
            targets: Vec::new(),
        })
    }

    #[test]
    fn test_manual_scale_replay_cannot_pause_resumed_policy_and_stale_proposal_is_fenced()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let original = store.deploy_workload(RequestId::new(), spec()?)?;
        let stale = store.autoscale(original.id)?.ok_or("missing policy")?;
        let manual = RequestId::new();
        store.scale_workload("web", manual, 1)?;
        assert!(matches!(
            store.autoscale(original.id)?.ok_or("missing policy")?.mode,
            Mode::Paused { .. }
        ));
        let resume = Mutation {
            request_id: RequestId::new(),
            action: Action::Resume,
        };
        store.mutate_autoscale("web", &resume)?;
        store.scale_workload("web", manual, 1)?;
        assert_eq!(
            store.autoscale(original.id)?.ok_or("missing policy")?.mode,
            Mode::Active
        );
        assert!(!store.observe_autoscale(
            original.generation,
            stale,
            Some(2),
            demand().collected_at()
        )?);
        assert_eq!(store.workload("web")?.desired_replicas, 1);
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        assert_eq!(
            store.autoscale(original.id)?.ok_or("missing policy")?.mode,
            Mode::Active
        );
        store.mutate_autoscale("web", &resume)?;
        assert_eq!(store.workload("web")?.revision, original.revision);
        Ok(())
    }

    #[test]
    fn test_automatic_decision_and_deployment_reapply_preserve_count_and_revision()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let original = store.deploy_workload(RequestId::new(), spec()?)?;
        let mut observed = store.autoscale(original.id)?.ok_or("missing policy")?;
        observed.demand = Some(demand());
        store.observe_autoscale(
            original.generation,
            observed,
            Some(2),
            demand().collected_at(),
        )?;
        let selected = store.workload("web")?;
        assert_eq!(selected.desired_replicas, 2);
        let decision = store
            .autoscale(original.id)?
            .ok_or("missing policy")?
            .last_decision
            .ok_or("missing decision")?;
        assert_eq!(decision.previous_replicas, 1);
        assert_eq!(
            store
                .workload_selection(decision.request_id)?
                .ok_or("missing receipt")?
                .replicas,
            2
        );
        assert_eq!(
            store
                .deploy_workload(RequestId::new(), spec()?)?
                .desired_replicas,
            2
        );
        assert_eq!(store.workload("web")?.revision, original.revision);
        Ok(())
    }

    #[test]
    fn test_manual_zero_policy_replacement_and_disable_preserve_operator_ownership()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let original = store.deploy_workload(RequestId::new(), spec()?)?;
        store.scale_workload("web", RequestId::new(), 0)?;
        assert_eq!(
            store
                .deploy_workload(RequestId::new(), spec()?)?
                .desired_replicas,
            0
        );
        assert!(
            store
                .mutate_autoscale(
                    "web",
                    &Mutation {
                        request_id: RequestId::new(),
                        action: Action::Resume
                    }
                )
                .is_err()
        );
        let mut changed = spec()?;
        changed
            .autoscale
            .as_mut()
            .ok_or("missing policy")?
            .max_replicas = 3;
        let replaced = store.deploy_workload(RequestId::new(), changed.clone())?;
        assert_eq!(replaced.revision, original.revision);
        assert_eq!(replaced.desired_replicas, 1);
        assert!(matches!(
            store.autoscale(original.id)?.ok_or("missing policy")?.mode,
            Mode::Paused { .. }
        ));
        changed.autoscale = None;
        store.deploy_workload(RequestId::new(), changed)?;
        assert!(store.autoscale(original.id)?.is_none());
        assert_eq!(store.workload("web")?.revision, original.revision);
        Ok(())
    }

    #[test]
    fn test_policy_receipts_keep_original_target_after_name_reuse()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let original = store.deploy_workload(RequestId::new(), spec()?)?;
        let pause = Mutation {
            request_id: RequestId::new(),
            action: Action::Pause,
        };
        store.mutate_autoscale("web", &pause)?;
        let deleting = store.remove_workload("web", RequestId::new())?;
        for replica in &deleting.replicas {
            store.observe_replica(original.id, replica.id, &replica.state, State::Removed)?;
        }
        store.finish_workload_removal(original.id)?;
        let next = store.deploy_workload(RequestId::new(), spec()?)?;
        assert_ne!(next.id, original.id);
        assert_eq!(store.mutate_autoscale("web", &pause)?.id, original.id);
        assert_eq!(
            store.autoscale(next.id)?.ok_or("missing policy")?.mode,
            Mode::Active
        );
        assert!(
            store
                .mutate_autoscale(
                    "web",
                    &Mutation {
                        action: Action::Resume,
                        ..pause
                    }
                )
                .is_err()
        );
        Ok(())
    }
}
