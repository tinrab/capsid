use capsid_database::{Result, target::Target};
use capsid_model::{
    RequestId, WorkloadId,
    access::Subject,
    time::UnixMillis,
    workload::{Lifecycle, State, Workload},
};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore, access, autoscale, job_groups, jobs,
        scripts::refuse_managed,
        workloads::{Request, find, stop_launch, update_workload},
    },
    named,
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
        now: UnixMillis,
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
            return find(&tx, workload);
        }

        let mut workload = named::find_named::<Workload>(&tx, self.scope, &target)?;
        refuse_managed(&workload)?;
        begin_removal(&tx, &mut workload, volumes, now)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Workload,
            id,
            &Request::Remove {
                target: target.to_string(),
                workload: workload.id,
            },
            now,
        )?;
        tx.commit()?;
        Ok(workload)
    }

    pub fn finish_workload_removal(&mut self, id: WorkloadId, now: UnixMillis) -> Result<()> {
        let mut workload = find(&self.connection, id)?;
        if workload.state != Lifecycle::Deleting
            || workload
                .replicas
                .iter()
                .any(|replica| replica.state != State::Removed)
        {
            return Ok(());
        }

        // Before the workload goes, so that a failure here is tried again.
        if workload.remove_volumes {
            self.remove_owned_volumes(id, now)?;
        }

        let tx = self.connection.write()?;
        jobs::removed(&tx, &workload, now)?;
        workload.state = Lifecycle::Removed;
        update_workload(&tx, &workload, now)?;
        tx.commit()
    }
}

// Stops the workload's replicas; the workload goes once they are gone.
pub(crate) fn begin_removal(
    connection: &Connection,
    workload: &mut Workload,
    volumes: bool,
    now: UnixMillis,
) -> Result<()> {
    job_groups::admit_member_removal(connection, workload.id, now)?;
    if workload.state == Lifecycle::Active {
        access::remove_subject(connection, &Subject::Workload { id: workload.id })?;
        jobs::deleting(connection, workload, now)?;
        autoscale::pause(connection, workload.id, "declaration removal")?;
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

        update_workload(connection, workload, now)?;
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
            stop_launch(connection, request, stop, now)?;
        }
    }
    Ok(())
}
