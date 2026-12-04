use capsid_host::StateLayout;
use capsid_model::{AttemptId, InstanceId, RevisionId};

use crate::controller::publications::*;
use capsid_authority::Authority;
use crate::testing::Result;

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
    let path = root.path().controller_db();
    let workload = WorkloadId::new();
    let selected = vec![target()];
    let changed = {
        let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
        let initial = store.publish_route(workload, Vec::new())?;
        assert_eq!(initial.generation, 0);
        let changed = store.publish_route(workload, selected.clone())?;
        assert_eq!(changed.generation, 1);
        assert_eq!(store.publish_route(workload, selected)?, changed);
        changed
    };
    // A later leader continues from the replicated generation.
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store.publish_route(workload, Vec::new())?.generation,
        changed.generation + 1
    );
    Ok(())
}
