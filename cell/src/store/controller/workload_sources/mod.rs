use rusqlite::{Connection, params};

use super::{ControllerStore, StoreError, records, workloads};
use crate::{
    domain::{RequestId, RevisionId, Source},
    runs::RunSource,
    workload::{Acquisition, AcquisitionState, Lifecycle, Placement, Revision},
};

const MAX_PENDING_ACQUISITIONS: u64 = 128;

const PENDING: &str = "
    SELECT COUNT(*) FROM workload_sources s
    JOIN workload_revisions r ON r.id = s.revision
    JOIN workloads w ON w.id = r.workload
    WHERE w.name IS NOT NULL
        AND json_extract(s.record, '$.state.kind') IN ('queued', 'acquiring')";

const LIVE: &str = "
    SELECT s.record FROM workload_sources s
    JOIN workload_revisions r ON r.id = s.revision
    JOIN workloads w ON w.id = r.workload
    WHERE w.name IS NOT NULL
    ORDER BY s.rowid";

pub(crate) fn find(
    connection: &Connection,
    revision: RevisionId,
) -> Result<Acquisition, StoreError> {
    records::decode(&connection.query_row(
        "SELECT record FROM workload_sources WHERE revision = ?1",
        [revision],
        |row| row.get::<_, String>(0),
    )?)
}

fn save(connection: &Connection, source: &Acquisition) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE workload_sources SET record = ?1 WHERE revision = ?2",
        params![records::encode(source)?, source.revision],
    )?;
    Ok(())
}

pub(crate) fn accept_template(
    connection: &Connection,
    revision: &Revision,
    selection: &RunSource,
) -> Result<(), StoreError> {
    let RunSource::Template {
        template,
        manifest,
        spec,
    } = selection
    else {
        return Err(StoreError::Conflict(
            "workload requires a resolved filesystem-template selection".into(),
        ));
    };
    super::templates::admit_source(connection, selection)?;
    if !matches!(revision.spec.launch.source, Source::Template(_))
        || !matches!(revision.spec.placement, Placement::Local)
        || spec.egress != revision.spec.launch.egress
        || spec.mounts != revision.mounts
        || spec.workspaces != revision.workspaces
    {
        return Err(StoreError::Conflict(
            "template selection differs from the accepted workload configuration".into(),
        ));
    }

    let mut source = find(connection, revision.id)?;
    if source.state != AcquisitionState::Deferred {
        return Err(StoreError::Conflict(
            "revision source was already selected".into(),
        ));
    }

    let mut resolved = spec.clone();
    resolved.name = revision.spec.run(revision.id).name;
    source.state = AcquisitionState::Ready {
        template: Some(*template),
        manifest: manifest.clone(),
        resolved,
    };
    save(connection, &source)
}

pub(crate) fn insert(connection: &Connection, revision: RevisionId) -> Result<(), StoreError> {
    let source = Acquisition {
        revision,
        request_id: RequestId::new(),
        state: AcquisitionState::Deferred,
    };
    connection.execute(
        "INSERT INTO workload_sources (revision, record) VALUES (?1, ?2)",
        params![revision, records::encode(&source)?],
    )?;
    Ok(())
}

impl ControllerStore {
    pub fn find_revision_source(&self, revision: RevisionId) -> Result<Acquisition, StoreError> {
        find(&self.connection, revision)
    }

    pub(crate) fn request_revision_source(
        &mut self,
        revision: RevisionId,
    ) -> Result<Acquisition, StoreError> {
        let tx = self.connection.write()?;
        let mut source = find(&tx, revision)?;
        if source.state == AcquisitionState::Deferred {
            let definition = workloads::revision(&tx, revision)?;
            let workload = workloads::find_by_id(&tx, definition.workload)?;
            if workload.state == Lifecycle::Active {
                records::ensure_capacity(
                    &tx,
                    PENDING,
                    [],
                    MAX_PENDING_ACQUISITIONS,
                    StoreError::Busy("revision acquisition queue is full"),
                )?;

                source.state = AcquisitionState::Queued;
                save(&tx, &source)?;
            }
        }

        tx.commit()?;
        Ok(source)
    }

    pub(crate) fn observe_revision_source(
        &mut self,
        expected: &Acquisition,
        state: AcquisitionState,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let revision = workloads::revision(&tx, expected.revision)?;
        let workload = workloads::find_by_id(&tx, revision.workload)?;
        if let AcquisitionState::Ready { resolved, .. } = &state
            && resolved.egress != revision.spec.launch.egress
        {
            return Err(StoreError::Conflict(
                "resolved egress differs from its workload revision".into(),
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
            save(&tx, &current)?;
        }

        tx.commit()?;
        Ok(())
    }

    pub(crate) fn list_revision_sources(&self) -> Result<Vec<Acquisition>, StoreError> {
        records::list(&self.connection, LIVE, [])
    }
}

#[cfg(test)]
mod tests;
