use capsid_database::{Result, target::Target};
use capsid_model::{
    DesiredState, OperationKind, RequestId, WorkloadId,
    time::{BootTime, UnixMillis},
    workload::{Lifecycle, State, Workload},
};

use crate::{
    controller::{
        ControllerStore, autoscale,
        instances::{get_intent, update_intent},
        job_groups, jobs,
        workloads::{Request, cleanup_request, created, find, find_by_id, update_workload},
    },
    receipts::{self, RequestKind},
};

impl ControllerStore {
    // Stops a workload's replicas and removes it once they are gone, with the
    // volumes they own when `volumes` is set.
    pub fn remove_workload(
        &mut self,
        target: impl Into<Target<WorkloadId>>,
        id: RequestId,
        volumes: bool,
        wall: UnixMillis,
        boot: &BootTime,
    ) -> Result<Workload> {
        let target = target.into();
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Workload,
            id,
            |old: Request| match old {
                Request::Remove {
                    target: original,
                    workload,
                } if target.matches(&workload, &original) => Some(workload),
                _ => None,
            },
        )?;
        if let Some(workload) = replayed {
            return find_by_id(&tx, workload);
        }

        let mut workload = find(&tx, self.scope, &target)?;
        job_groups::admit_member_removal(&tx, workload.id)?;
        if workload.state == Lifecycle::Active {
            jobs::deleting(&tx, &workload, boot)?;
            autoscale::pause(&tx, workload.id, "declaration removal")?;
            workload.state = Lifecycle::Deleting;
            workload.remove_volumes = volumes;
            for replica in &mut workload.replicas {
                if !matches!(replica.state, State::Deleting { .. } | State::Removed) {
                    let (stop, remove) = match replica.state {
                        State::Retiring { stop, remove, .. } => (stop, remove),
                        _ => (RequestId::new(), RequestId::new()),
                    };
                    replica.state = State::Deleting { stop, remove };
                }
            }

            update_workload(&tx, &workload, wall)?;
        }

        for replica in &workload.replicas {
            let State::Deleting { stop, .. } = replica.state else {
                continue;
            };
            let mut launches = vec![(replica.run_request, stop)];
            if let Some(rollout) = &replica.rollout {
                launches.push((rollout.selection.run_request, rollout.cancel_stop));
                launches.push((rollout.previous.run_request, rollout.stop));
            }
            for (request, stop) in launches {
                if let Some(instance) = created(&tx, request)?
                    && instance.desired != DesiredState::Absent
                {
                    cleanup_request(&tx, instance.id, stop, OperationKind::Stop)?;
                }
                if let Some(mut intent) = get_intent(&tx, request)?
                    && matches!(intent.state, capsid_model::run::State::Pending { .. })
                {
                    intent.state = capsid_model::run::State::Cancelled;
                    update_intent(&tx, &intent)?;
                }
            }
        }

        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Workload,
            id,
            &Request::Remove {
                target: target.to_string(),
                workload: workload.id,
            },
        )?;
        tx.commit()?;
        Ok(workload)
    }

    pub fn finish_workload_removal(&mut self, id: WorkloadId, wall: UnixMillis) -> Result<()> {
        let workload = find_by_id(&self.connection, id)?;
        // Before the workload goes, so that a failure here is tried again.
        if workload.remove_volumes
            && workload.state == Lifecycle::Deleting
            && workload
                .replicas
                .iter()
                .all(|replica| replica.state == State::Removed)
        {
            self.remove_owned_volumes(id)?;
        }

        let tx = self.connection.write()?;
        let mut workload = find_by_id(&tx, id)?;
        if workload.state == Lifecycle::Deleting
            && workload
                .replicas
                .iter()
                .all(|replica| replica.state == State::Removed)
        {
            jobs::removed(&tx, &workload)?;
            workload.state = Lifecycle::Removed;
            update_workload(&tx, &workload, wall)?;
        }

        tx.commit()?;
        Ok(())
    }
}
