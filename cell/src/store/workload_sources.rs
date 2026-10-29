//! Revision image ownership shares declaration acceptance and the controller writer.

use rusqlite::{Connection, TransactionBehavior, params};

use super::{ControllerStore, StoreError, workloads};
use crate::{
    domain::{RequestId, RevisionId, RunSource},
    workload::{Acquisition, AcquisitionState, Lifecycle, Revision},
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
    if !matches!(revision.spec.source, crate::workload::Source::Template(_))
        || !matches!(revision.spec.placement, crate::workload::Placement::Local)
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
                let pending: u32 = tx.query_row("SELECT COUNT(*) FROM workload_sources s JOIN workload_revisions r ON r.id=s.revision JOIN workloads w ON w.id=r.workload WHERE w.name IS NOT NULL AND json_extract(s.record,'$.state.kind') IN ('queued','acquiring')", [], |row| row.get(0))?;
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
        self.connection.prepare("SELECT s.record FROM workload_sources s JOIN workload_revisions r ON r.id=s.revision JOIN workloads w ON w.id=r.workload WHERE w.name IS NOT NULL ORDER BY s.rowid")?
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|row| serde_json::from_str(&row?).map_err(StoreError::from)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{domain::NamedCreation, workload::Spec};

    fn definition() -> Result<Spec, serde_json::Error> {
        serde_json::from_value(
            serde_json::json!({"name":"web","kind":"service","image":"mutable","egress":"none"}),
        )
    }

    fn ready(revision: &Revision) -> Result<AcquisitionState, Box<dyn std::error::Error>> {
        Ok(AcquisitionState::Ready {
            template: None,
            manifest: cell_image::ContentDigest::read(b"pinned manifest".as_slice())?,
            resolved: Box::new(serde_json::from_value(
                serde_json::json!({"name":revision.spec.run(revision.id).name,"image":"a".repeat(64),"argv":["/bin/true"],"env":{},"resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}}),
            )?),
        })
    }

    #[test]
    fn ready_selection_survives_no_replicas_reopen_and_replay_then_releases_its_cache_root()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let receipt = RequestId::new();
        let mut workload = store.deploy_workload(receipt, definition()?)?;
        let revision = store.workload_revision(workload.revision)?;
        let source = store.request_revision_source(revision.id)?;
        assert_ne!(source.request_id, workload.replicas[0].run_request);
        let pin = ready(&revision)?;
        store.observe_revision_source(&source, pin.clone())?;
        // No VM was ever needed to select and retain this image.
        workload.replicas.clear();
        workload.desired_replicas = 0;
        let tx = store.connection.transaction()?;
        workloads::save(&tx, &workload)?;
        tx.commit()?;
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        let selected = store.request_revision_source(revision.id)?;
        assert_eq!(selected.request_id, source.request_id);
        assert_eq!(selected.state, pin);
        assert!(store.workload_images()?.contains(&"a".repeat(64)));
        assert_eq!(store.deploy_workload(receipt, definition()?)?, workload);
        store.observe_revision_source(&selected, AcquisitionState::Queued)?;
        assert_eq!(store.revision_source(revision.id)?, selected);
        store.remove_workload("web", RequestId::new())?;
        store.finish_workload_removal(workload.id)?;
        assert!(store.workload_images()?.is_empty());
        assert_eq!(store.revision_source(revision.id)?, selected);
        Ok(())
    }

    #[test]
    fn deletion_fences_creation_and_late_source_progress_in_the_acceptance_transaction()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let workload = store.deploy_workload(RequestId::new(), definition()?)?;
        let revision = store.workload_revision(workload.revision)?;
        let source = store.request_revision_source(revision.id)?;
        store.remove_workload("web", RequestId::new())?;
        let pin = ready(&revision)?;
        store.observe_revision_source(&source, pin.clone())?;
        assert_eq!(store.revision_source(revision.id)?, source);
        let AcquisitionState::Ready {
            manifest, resolved, ..
        } = pin
        else {
            unreachable!()
        };
        assert!(matches!(
            store.create_run(
                workload.replicas[0].run_request,
                NamedCreation {
                    run: revision.spec.run(revision.id),
                    manifest
                },
                *resolved
            ),
            Err(StoreError::Conflict(_))
        ));
        assert!(store.creation(workload.replicas[0].run_request)?.is_none());
        Ok(())
    }

    #[test]
    fn pending_source_limit_preserves_existing_progress_and_rejected_identity()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let workload = store.deploy_workload(RequestId::new(), definition()?)?;
        let revision = store.workload_revision(workload.revision)?;
        let first = store.request_revision_source(revision.id)?;
        for _ in 1..128 {
            let extra = Revision {
                id: RevisionId::new(),
                run_request: None,
                ..revision.clone()
            };
            store.connection.execute(
                "INSERT INTO workload_revisions(id,workload,record) VALUES(?1,?2,?3)",
                params![
                    extra.id.to_string(),
                    extra.workload.to_string(),
                    serde_json::to_string(&extra)?
                ],
            )?;
            let tx = store.connection.transaction()?;
            insert(&tx, extra.id)?;
            tx.commit()?;
            store.request_revision_source(extra.id)?;
        }
        let extra = Revision {
            id: RevisionId::new(),
            run_request: None,
            ..revision
        };
        store.connection.execute(
            "INSERT INTO workload_revisions(id,workload,record) VALUES(?1,?2,?3)",
            params![
                extra.id.to_string(),
                extra.workload.to_string(),
                serde_json::to_string(&extra)?
            ],
        )?;
        let tx = store.connection.transaction()?;
        insert(&tx, extra.id)?;
        tx.commit()?;
        let deferred = store.revision_source(extra.id)?;
        assert!(matches!(
            store.request_revision_source(extra.id),
            Err(StoreError::Busy(_))
        ));
        assert_eq!(store.revision_source(extra.id)?, deferred);
        assert_eq!(store.request_revision_source(first.revision)?, first);
        store.observe_revision_source(
            &first,
            AcquisitionState::Failed {
                reason: "known acquisition failure".into(),
            },
        )?;
        assert_eq!(
            store.request_revision_source(extra.id)?.request_id,
            deferred.request_id
        );
        assert_eq!(
            store.revision_source(extra.id)?.state,
            AcquisitionState::Queued
        );
        assert!(matches!(
            store.request_revision_source(first.revision)?.state,
            AcquisitionState::Failed { .. }
        ));
        Ok(())
    }
}
