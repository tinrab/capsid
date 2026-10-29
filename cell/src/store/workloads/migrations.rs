//! Legacy replica projection migration.

use super::*;

pub(in crate::store) fn migrate_replicas(connection: &Connection) -> Result<(), StoreError> {
    #[derive(Deserialize)]
    struct Legacy {
        id: WorkloadId,
        name: String,
        revision: RevisionId,
        run_request: RequestId,
        state: State,
        #[serde(default)]
        job: Option<crate::domain::JobRunId>,
        #[serde(default)]
        managed_publications: bool,
        #[serde(default)]
        rollout: Option<Rollout>,
    }
    let records = connection
        .prepare("SELECT record FROM workloads WHERE json_extract(record,'$.replicas') IS NULL")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for record in records {
        let old: Legacy = serde_json::from_str(&record)?;
        let lifecycle = match old.state {
            State::Deleting { .. } => Lifecycle::Deleting,
            State::Removed => Lifecycle::Removed,
            _ => Lifecycle::Active,
        };
        let desired = old
            .rollout
            .as_ref()
            .map_or(old.revision, |rollout| rollout.selection.revision);
        let settings = match &old.rollout {
            Some(rollout) => rollout.settings.clone(),
            None => revision(connection, desired)?.spec.update,
        };
        let replica = Replica {
            failure: None,
            generation: if old.revision == desired { 1 } else { 0 },
            id: crate::domain::ReplicaId::new(),
            ordinal: 0,
            revision: old.revision,
            run_request: old.run_request,
            state: old.state,
            blocked: None,
            rollout: old.rollout,
        };
        let workload = Workload {
            failover: crate::workload::FailoverPolicy::Retain,
            generation: 1,
            template_generation: 1,
            update: settings,
            id: old.id,
            name: old.name,
            revision: desired,
            state: lifecycle,
            desired_replicas: 1,
            replicas: vec![replica],
            job: old.job,
            managed_publications: old.managed_publications,
        };
        save(connection, &workload)?;
    }
    Ok(())
}
