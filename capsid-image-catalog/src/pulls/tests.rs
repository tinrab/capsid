use std::collections::BTreeMap;

use capsid_core::{testing::Result, units::DAY_MS};
use capsid_host::StateRoot;
use capsid_model::{ProjectId, RequestId, time::UnixMillis};

use crate::PullJournal;

const NAME: &str = "registry.example/app:1";

type Record = BTreeMap<String, BTreeMap<String, String>>;

fn pull(state: &str) -> Record {
    BTreeMap::from([(
        "state".to_owned(),
        BTreeMap::from([("kind".to_owned(), state.to_owned())]),
    )])
}

#[test]
fn test_a_registry_name_belongs_to_the_project_that_pulled_it() -> Result {
    let root = tempfile::tempdir()?;
    let mut journal = PullJournal::open(&StateRoot::new(root.path()))?;
    let (team, other) = (ProjectId::new(), ProjectId::new());
    let first = RequestId::new();
    journal.insert_pull(first, team, NAME, &"first")?;
    assert_eq!(journal.get_name_owner(team, NAME)?, Some(first));
    // Another project's pull of the same name is its own, fetched with its
    // own login, and does not move the first project's name.
    assert_eq!(journal.get_name_owner(other, NAME)?, None);
    let second = RequestId::new();
    journal.insert_pull(second, other, NAME, &"second")?;
    assert_eq!(journal.get_name_owner(team, NAME)?, Some(first));
    assert_eq!(journal.get_name_owner(other, NAME)?, Some(second));
    Ok(())
}

#[test]
fn test_a_finished_pull_goes_after_a_day_unless_something_waits_for_it() -> Result {
    let root = tempfile::tempdir()?;
    let mut journal = PullJournal::open(&StateRoot::new(root.path()))?;
    let project = ProjectId::new();
    let [ended, awaited, running] = [RequestId::new(), RequestId::new(), RequestId::new()];
    for (request, name, state) in [
        (ended, "ended", "ready"),
        (awaited, "awaited", "failed"),
        (running, "running", "transferring"),
    ] {
        journal.insert_pull(request, project, name, &pull(state))?;
    }

    let start = UnixMillis::from_ms(1);
    journal.sweep(&[awaited], start)?;
    journal.sweep(&[awaited], start.after(DAY_MS))?;
    assert!(journal.get_pull::<Record>(ended)?.is_some());
    journal.sweep(&[awaited], start.after(DAY_MS + 1))?;
    assert!(journal.get_pull::<Record>(ended)?.is_none());
    assert_eq!(journal.get_name_owner(project, "ended")?, None);
    assert!(journal.get_pull::<Record>(awaited)?.is_some());
    assert!(journal.get_pull::<Record>(running)?.is_some());

    // Nothing waits any more, and the running one counts from its end.
    journal.update_pull(running, &pull("ready"))?;
    journal.sweep(&[], start.after(DAY_MS + 1))?;
    assert!(journal.get_pull::<Record>(awaited)?.is_none());
    assert!(journal.get_pull::<Record>(running)?.is_some());
    Ok(())
}
