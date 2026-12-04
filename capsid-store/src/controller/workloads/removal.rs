use capsid_model::{
    DesiredState, OperationKind, RequestId, WorkloadId,
    workload::{Lifecycle, State, Workload},
};

use crate::{
    controller::{
        autoscale, find_intent, job_groups, jobs, save_intent,
        workloads::{
            ControllerStore, Request, StoreError, cleanup_request, created, find, find_by_id,
            receipts, save,
        },
    },
    receipts::RequestKind,
};

impl ControllerStore {
    pub fn remove_workload(&mut self, target: &str, id: RequestId) -> Result<Workload, StoreError> {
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
                } if target == original || target == workload.to_string() => Some(workload),
                _ => None,
            },
        )?;
        if let Some(workload) = replayed {
            return find_by_id(&tx, workload);
        }

        let mut workload = find(&tx, self.scope, target)?;
        job_groups::admit_member_removal(&tx, workload.id)?;
        if workload.state == Lifecycle::Active {
            jobs::deleting(&tx, &workload)?;
            autoscale::pause(&tx, workload.id, "declaration removal")?;
            workload.state = Lifecycle::Deleting;
            for replica in &mut workload.replicas {
                if !matches!(replica.state, State::Deleting { .. } | State::Removed) {
                    let (stop, remove) = match replica.state {
                        State::Retiring { stop, remove, .. } => (stop, remove),
                        _ => (RequestId::new(), RequestId::new()),
                    };
                    replica.state = State::Deleting { stop, remove };
                }
            }

            save(&tx, &workload)?;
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
                if let Some(mut intent) = find_intent(&tx, request)?
                    && matches!(intent.state, capsid_model::run::State::Pending { .. })
                {
                    intent.state = capsid_model::run::State::Cancelled;
                    save_intent(&tx, &intent)?;
                }
            }
        }

        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Workload,
            id,
            &Request::Remove {
                target: target.to_owned(),
                workload: workload.id,
            },
        )?;
        tx.commit()?;
        Ok(workload)
    }

    pub fn finish_workload_removal(&mut self, id: WorkloadId) -> Result<(), StoreError> {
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
            save(&tx, &workload)?;
        }

        tx.commit()?;
        Ok(())
    }
}
