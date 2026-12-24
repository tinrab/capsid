use std::fs;

use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_raft::LogStore;
use tokio::task::block_in_place;

use super::*;
use crate::{Authority, log::ERA_LABEL, log_path, replaced_path};

fn vote() -> Result<Request> {
    Ok(serde_json::from_value(serde_json::json!({
        "vote": {
            "vote": {"leader_id": {"term": 9, "node_id": 2}, "committed": false},
            "last_log_id": null
        }
    }))?)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_request_of_an_older_era_reaches_no_raft_and_learns_the_new_era() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    drop(block_in_place(|| Authority::isolated(&path))?);
    LogStore::open(&log_path(&path))?.put_label(ERA_LABEL, "5")?;

    let authority = block_in_place(|| Authority::isolated(&path))?;
    let term = authority.0.group.raft.metrics().borrow().current_term;
    let answer = authority
        .serve_raft(Fenced {
            era: 4,
            message: Some(vote()?),
        })
        .await?;
    assert_eq!(answer.era, 5);
    assert!(answer.message.is_none());
    assert_eq!(
        authority.0.group.raft.metrics().borrow().current_term,
        term,
        "a voter from before a restore started an election"
    );
    authority.check_replaced()?;

    // The controller that sent it learns from the answer that it was replaced.
    let older = Fence::new(4, root.path().join("older.db.replaced"));
    assert!(older.open(answer).is_err());
    assert!(older.is_replaced());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_newer_era_ends_a_controller_for_good() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let authority = block_in_place(|| Authority::isolated(&path))?;
    let refused = authority
        .serve_raft(Fenced {
            era: 1,
            message: Some(vote()?),
        })
        .await;
    assert!(refused.is_err());
    assert!(authority.check_replaced().is_err());
    assert_eq!(fs::read_to_string(replaced_path(&path))?, "1\n");
    authority.replaced().await;
    drop(authority);

    let restarted = block_in_place(|| Authority::isolated(&path));
    assert!(
        matches!(&restarted, Err(error) if error.to_string().contains("join-controller --replace")),
        "{:?}",
        restarted.err()
    );
    Ok(())
}
