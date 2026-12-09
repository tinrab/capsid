use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    RequestId, RevisionId,
    workload::{Acquisition, AcquisitionState, Lifecycle, Revision},
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, projects::quota, workloads},
    scope::in_scope,
};

const MAX_PENDING_ACQUISITIONS: u64 = 1024;

const PENDING: &str = concat!(
    "
    SELECT COUNT(*) FROM workload_sources s
    JOIN workload_revisions r ON r.id = s.revision
    JOIN workloads w ON w.id = r.workload
    WHERE w.name IS NOT NULL
        AND s.state IN ('queued', 'acquiring')
        AND (",
    in_scope!("w.project", "?1"),
    ")"
);

const LIVE: &str = "
    SELECT s.record FROM workload_sources s
    JOIN workload_revisions r ON r.id = s.revision
    JOIN workloads w ON w.id = r.workload
    WHERE w.name IS NOT NULL
    ORDER BY s.rowid";

const ACQUIRING: &str = "
    SELECT s.record FROM workload_sources s
    JOIN workload_revisions r ON r.id = s.revision
    JOIN workloads w ON w.id = r.workload
    WHERE w.state = 'active' AND s.state IN ('queued', 'acquiring')
    ORDER BY s.rowid";

const WORKLOAD_SOURCE_BY_REVISION: &str = "SELECT record FROM workload_sources WHERE revision = ?1";

const UPDATE_WORKLOAD_SOURCE: &str = "
    UPDATE workload_sources SET state = json_extract(?1, '$.state.kind'), record = ?1
    WHERE revision = ?2";

const INSERT_WORKLOAD_SOURCE: &str = "
    INSERT INTO workload_sources (revision, state, record)
    VALUES (?1, json_extract(?2, '$.state.kind'), ?2)";

pub(crate) fn find(connection: &Connection, revision: RevisionId) -> Result<Acquisition> {
    records::find(
        connection,
        WORKLOAD_SOURCE_BY_REVISION,
        [revision],
        Resource::Revision,
        revision,
    )
}

fn update_source(connection: &Connection, source: &Acquisition) -> Result<()> {
    records::execute(
        connection,
        UPDATE_WORKLOAD_SOURCE,
        params![records::encode(source)?, source.revision],
    )?;
    Ok(())
}

// Gives `next`, a new revision of the same spec, the source `previous`
// resolved, so it runs the same image. The name, volumes, and
// workspaces are `next`'s own.
pub(crate) fn carry(connection: &Connection, previous: RevisionId, next: &Revision) -> Result<()> {
    let AcquisitionState::Ready {
        manifest,
        mut resolved,
    } = find(connection, previous)?.state
    else {
        return Ok(());
    };
    resolved.name = next.spec.run(next.id).name;
    resolved.mounts.clone_from(&next.mounts);
    resolved.workspaces.clone_from(&next.workspaces);
    let mut source = find(connection, next.id)?;
    source.state = AcquisitionState::Ready { manifest, resolved };
    update_source(connection, &source)
}

pub(crate) fn insert(connection: &Connection, revision: RevisionId) -> Result<()> {
    let source = Acquisition {
        revision,
        request_id: RequestId::new(),
        state: AcquisitionState::Deferred,
    };
    records::execute(
        connection,
        INSERT_WORKLOAD_SOURCE,
        params![revision, records::encode(&source)?],
    )?;
    Ok(())
}

impl ControllerStore {
    pub fn find_revision_source(&self, revision: RevisionId) -> Result<Acquisition> {
        find(&self.connection, revision)
    }

    pub fn request_revision_source(&mut self, revision: RevisionId) -> Result<Acquisition> {
        let tx = self.connection.write()?;
        let mut source = find(&tx, revision)?;
        if source.state == AcquisitionState::Deferred {
            let definition = workloads::revision(&tx, revision)?;
            let workload = workloads::find(&tx, definition.workload)?;
            if workload.state == Lifecycle::Active {
                quota::admit_queued(
                    &tx,
                    workload.project,
                    PENDING,
                    MAX_PENDING_ACQUISITIONS,
                    "revision acquisition queue",
                )?;

                source.state = AcquisitionState::Queued;
                update_source(&tx, &source)?;
            }
        }

        tx.commit()?;
        Ok(source)
    }

    pub fn observe_revision_source(
        &mut self,
        expected: &Acquisition,
        state: AcquisitionState,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let revision = workloads::revision(&tx, expected.revision)?;
        let workload = workloads::find(&tx, revision.workload)?;
        if let AcquisitionState::Ready { resolved, .. } = &state
            && resolved.egress != revision.spec.launch.egress
        {
            return Err(StoreError::conflict(
                "resolved egress differs from its workload revision",
            ));
        }

        let mut current = find(&tx, expected.revision)?;
        if workload.state == Lifecycle::Active
            && &current == expected
            && !matches!(
                current.state,
                AcquisitionState::Ready { .. } | AcquisitionState::Failed { .. }
            )
        {
            current.state = state;
            update_source(&tx, &current)?;
        }

        tx.commit()?;
        Ok(())
    }

    // The sources whose image still has to be pulled or prepared.
    pub fn list_acquiring_sources(&self) -> Result<Vec<Acquisition>> {
        records::list(&self.connection, ACQUIRING, [])
    }

    pub fn list_revision_sources(&self) -> Result<Vec<Acquisition>> {
        records::list(&self.connection, LIVE, [])
    }
}

#[cfg(test)]
mod tests;
