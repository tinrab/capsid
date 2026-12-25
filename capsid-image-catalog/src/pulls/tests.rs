use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{ProjectId, RequestId};

use crate::PullJournal;

const NAME: &str = "registry.example/app:1";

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
