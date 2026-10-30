//! Revision image ownership shares declaration acceptance and the controller writer.

use rusqlite::{Connection, TransactionBehavior, params};

use super::{ControllerStore, StoreError, workloads};
use crate::{
    domain::{RequestId, RevisionId, RunSource},
    workload::{Acquisition, AcquisitionState, Lifecycle, Placement, Revision, Source},
};

pub(super) fn read(
    connection: &Connection,
    revision: RevisionId,
) -> Result<Acquisition, StoreError> {
    let record: String = connection.query_row(
        "SELECT record FROM workload_sources WHERE revision=?1",
        [revision.to_string()],
        |row| row.get(0),
    )?;
    Ok(serde_json::from_str(&record)?)
}

fn save(connection: &Connection, source: &Acquisition) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE workload_sources SET record=?1 WHERE revision=?2",
        params![serde_json::to_string(source)?, source.revision.to_string()],
    )?;
    Ok(())
}

/// Pin a template inside the transaction that accepts its workload revision.
pub(super) fn accept_template(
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
    if !matches!(revision.spec.source, Source::Template(_))
        || !matches!(revision.spec.placement, Placement::Local)
        || spec.egress != revision.spec.egress
        || spec.mounts != revision.mounts
        || spec.workspaces != revision.workspaces
    {
        return Err(StoreError::Conflict(
            "template selection differs from the accepted workload configuration".into(),
        ));
    }
    let mut source = read(connection, revision.id)?;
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

pub(super) fn insert(connection: &Connection, revision: RevisionId) -> Result<(), StoreError> {
    let source = Acquisition {
        revision,
        request_id: RequestId::new(),
        state: AcquisitionState::Deferred,
    };
    connection.execute(
        "INSERT INTO workload_sources(revision,record) VALUES(?1,?2)",
        params![revision.to_string(), serde_json::to_string(&source)?],
    )?;
    Ok(())
}

impl ControllerStore {
    /// Read the revision's image selection independently of replica existence.
    pub fn revision_source(&self, revision: RevisionId) -> Result<Acquisition, StoreError> {
        read(&self.connection, revision)
    }

    /// Activate acquisition once. Repeated requests cannot reset a pinned or failed source.
    pub(crate) fn request_revision_source(
        &mut self,
        revision: RevisionId,
    ) -> Result<Acquisition, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut source = read(&tx, revision)?;
        if source.state == AcquisitionState::Deferred {
            let definition: Revision = serde_json::from_str(&tx.query_row(
                "SELECT record FROM workload_revisions WHERE id=?1",
                [revision.to_string()],
                |row| row.get::<_, String>(0),
            )?)?;
            let workload = workloads::find(&tx, &definition.workload.to_string())?;
            if workload.state == Lifecycle::Active {
                let pending: u32 = tx.query_row(
                    "SELECT COUNT(*) FROM workload_sources s JOIN workload_revisions r ON
                    r.id=s.revision JOIN workloads w ON w.id=r.workload WHERE w.name IS NOT
                    NULL AND json_extract(s.record,'$.state.kind') IN ('queued','acquiring')",
                    [],
                    |row| row.get(0),
                )?;
                if pending >= 128 {
                    return Err(StoreError::Busy("revision acquisition queue is full"));
                }
                source.state = AcquisitionState::Queued;
                save(&tx, &source)?;
            }
        }
        tx.commit()?;
        Ok(source)
    }

    /// Commit progress only while its declaration remains active and selection agrees.
    pub(crate) fn observe_revision_source(
        &mut self,
        expected: &Acquisition,
        state: AcquisitionState,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let revision: Revision = serde_json::from_str(&tx.query_row(
            "SELECT record FROM workload_revisions WHERE id=?1",
            [expected.revision.to_string()],
            |row| row.get::<_, String>(0),
        )?)?;
        let workload = workloads::find(&tx, &revision.workload.to_string())?;
        if let AcquisitionState::Ready { resolved, .. } = &state
            && resolved.egress != revision.spec.egress
        {
            return Err(StoreError::Conflict(
                "resolved egress differs from its workload revision".into(),
            ));
        }
        let mut current = read(&tx, expected.revision)?;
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

    /// Sources retained by live declarations, including during teardown for safe pruning.
    pub(crate) fn revision_sources(&self) -> Result<Vec<Acquisition>, StoreError> {
        self.connection
            .prepare(
                "SELECT s.record FROM workload_sources s JOIN workload_revisions r ON
            r.id=s.revision JOIN workloads w ON w.id=r.workload WHERE w.name IS NOT
            NULL ORDER BY s.rowid",
            )?
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|row| serde_json::from_str(&row?).map_err(StoreError::from))
            .collect()
    }
}

#[cfg(test)]
mod tests;
