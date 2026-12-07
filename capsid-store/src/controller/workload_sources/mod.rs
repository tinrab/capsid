use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    RequestId, RevisionId, Source,
    run::RunSource,
    workload::{Acquisition, AcquisitionState, Lifecycle, Revision},
};
use rusqlite::{Connection, params};

use crate::controller::{ControllerStore, projects::quota, templates, workloads};

const MAX_PENDING_ACQUISITIONS: u64 = 128;

const PENDING: &str = "
    SELECT COUNT(*) FROM workload_sources s
    JOIN workload_revisions r ON r.id = s.revision
    JOIN workloads w ON w.id = r.workload
    WHERE w.name IS NOT NULL
        AND s.state IN ('queued', 'acquiring')
        AND (?1 IS NULL OR w.project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))";

const LIVE: &str = "
    SELECT s.record FROM workload_sources s
    JOIN workload_revisions r ON r.id = s.revision
    JOIN workloads w ON w.id = r.workload
    WHERE w.name IS NOT NULL
    ORDER BY s.rowid";

pub(crate) fn find(connection: &Connection, revision: RevisionId) -> Result<Acquisition> {
    records::find(
        connection,
        "SELECT record FROM workload_sources WHERE revision = ?1",
        [revision],
        Resource::Revision,
        revision,
    )
}

fn update_source(connection: &Connection, source: &Acquisition) -> Result<()> {
    connection.execute(
        "UPDATE workload_sources SET state = json_extract(?1, '$.state.kind'), record = ?1
        WHERE revision = ?2",
        params![records::encode(source)?, source.revision],
    )?;
    Ok(())
}

pub(crate) fn accept_template(
    connection: &Connection,
    revision: &Revision,
    selection: &RunSource,
) -> Result<()> {
    let RunSource::Template {
        template,
        manifest,
        spec,
    } = selection
    else {
        return Err(StoreError::conflict(
            "workload requires a resolved filesystem-template selection",
        ));
    };
    templates::admit_source(connection, selection)?;
    if !matches!(revision.spec.launch.source, Source::Template(_))
        || spec.egress != revision.spec.launch.egress
        || spec.mounts != revision.mounts
        || spec.workspaces != revision.workspaces
    {
        return Err(StoreError::conflict(
            "template selection differs from the accepted workload configuration",
        ));
    }

    let mut source = find(connection, revision.id)?;
    if source.state != AcquisitionState::Deferred {
        return Err(StoreError::conflict("revision source was already selected"));
    }

    let mut resolved = spec.clone();
    resolved.name = revision.spec.run(revision.id).name;
    source.state = AcquisitionState::Ready {
        template: Some(*template),
        manifest: manifest.clone(),
        resolved,
    };
    update_source(connection, &source)
}

// Gives `next`, a new revision of the same spec, the source `previous`
// resolved, so it runs the same image or template. The name, volumes, and
// workspaces are `next`'s own.
pub(crate) fn carry(connection: &Connection, previous: RevisionId, next: &Revision) -> Result<()> {
    let AcquisitionState::Ready {
        template,
        manifest,
        mut resolved,
    } = find(connection, previous)?.state
    else {
        return Ok(());
    };
    resolved.name = next.spec.run(next.id).name;
    resolved.mounts = next.mounts.clone();
    resolved.workspaces = next.workspaces.clone();
    let mut source = find(connection, next.id)?;
    source.state = AcquisitionState::Ready {
        template,
        manifest,
        resolved,
    };
    update_source(connection, &source)
}

pub(crate) fn insert(connection: &Connection, revision: RevisionId) -> Result<()> {
    let source = Acquisition {
        revision,
        request_id: RequestId::new(),
        state: AcquisitionState::Deferred,
    };
    connection.execute(
        "INSERT INTO workload_sources (revision, state, record)
        VALUES (?1, json_extract(?2, '$.state.kind'), ?2)",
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
            let workload = workloads::find_by_id(&tx, definition.workload)?;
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
        let workload = workloads::find_by_id(&tx, revision.workload)?;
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

    pub fn list_revision_sources(&self) -> Result<Vec<Acquisition>> {
        records::list(&self.connection, LIVE, [])
    }
}

#[cfg(test)]
mod tests;
