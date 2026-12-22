use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{AttemptId, InstanceId, ProjectId, RevisionId};

use crate::controller::publications::*;

fn target() -> PublicationTarget {
    PublicationTarget {
        revision: RevisionId::new(),
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    }
}

#[test]
fn test_route_generations_advance_only_on_change_and_continue_after_reopening() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let workload = WorkloadId::new();
    let selected = vec![target()];
    let changed = {
        let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
        let tx = store.connection.write()?;
        tx.execute(
            "INSERT INTO workloads (id, project, name, state, revision, record)
            VALUES (?1, ?2, 'api', 'active', 'v1', '{}')",
            params![workload, ProjectId::DEFAULT],
        )?;
        tx.commit()?;
        let initial = store.publish_route(workload, Vec::new(), None)?;
        assert_eq!(initial.generation, 0);
        let changed = store.publish_route(workload, selected.clone(), None)?;
        assert_eq!(changed.generation, 1);
        assert_eq!(
            store.publish_route(workload, selected.clone(), None)?,
            changed
        );
        // A new split is a new generation, though the targets stay.
        let split = Split {
            revision: selected[0].revision,
            percent: 25,
        };
        let split = store.publish_route(workload, selected, Some(split))?;
        assert_eq!(split.generation, 2);
        split
    };
    // A later leader continues from the replicated generation.
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store.publish_route(workload, Vec::new(), None)?.generation,
        changed.generation + 1
    );
    Ok(())
}
