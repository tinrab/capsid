use std::{collections::BTreeSet, time::Duration};

use tokio::time;

use crate::{
    BasicNode, Error, Timing, propose, read_index,
    testing::{Cluster, MAIN, Result, TIMING, items},
};

const STALE_WRITE_TIMEOUT: Duration = Duration::from_secs(2);

const LAGGING_READ_TIMEOUT: Duration = Duration::from_millis(500);

const CAUGHT_UP_READ_TIMEOUT: Duration = Duration::from_secs(10);

#[tokio::test(flavor = "multi_thread")]
async fn test_three_members_replicate_and_survive_leader_loss() -> Result {
    let cluster = Cluster::create(TIMING)?;
    cluster.start_all(&[1, 2, 3]).await?;
    let leader = cluster.leader(&[1, 2, 3]).await?;
    cluster.insert(leader, &items(0..5)).await?;
    cluster.converge(&[1, 2, 3], &items(0..5)).await?;

    cluster.stop(leader).await?;
    let rest: Vec<_> = (1..=3).filter(|id| *id != leader).collect();
    let next = cluster.leader(&rest).await?;
    assert_ne!(next, leader);
    cluster.insert(next, &items(5..8)).await?;
    cluster.converge(&rest, &items(0..8)).await?;

    // The old leader restarts from its database and catches up.
    cluster.start(leader).await?;
    cluster.converge(&[1, 2, 3], &items(0..8)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_follower_refuses_a_proposal_and_names_the_leader() -> Result {
    let cluster = Cluster::create(TIMING)?;
    cluster.start_all(&[1, 2, 3]).await?;
    let leader = cluster.leader(&[1, 2, 3]).await?;
    cluster.insert(leader, &items(0..1)).await?;
    let follower = (1..=3).find(|id| *id != leader).ok_or("no follower")?;
    let command = cluster.changeset(MAIN, follower, "DELETE FROM items")?;
    let refused = propose(&cluster.raft(follower)?, command).await;
    let expected = format!("member-{leader}");
    assert!(
        matches!(&refused, Err(Error::NotLeader { leader: Some(address) }) if *address == expected),
        "{refused:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_follower_far_behind_catches_up_over_a_slow_connection() -> Result {
    let cluster = Cluster::create(Timing {
        heartbeat: Duration::from_millis(100),
        ..TIMING
    })?;
    cluster.start_all(&[1, 2, 3]).await?;
    let leader = cluster.leader(&[1, 2, 3]).await?;
    let lagging = (1..=3).find(|id| *id != leader).ok_or("no follower")?;
    cluster.lag(lagging, true);
    let expected = items(0..200);
    cluster.insert(leader, &expected).await?;

    cluster.delay_entries(Duration::from_millis(1));
    cluster.lag(lagging, false);
    cluster.converge(&[lagging], &expected).await
}

// A follower that has not applied the leader's latest change, such as a token
// revocation, waits for it before a read instead of answering from its replica.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_lagging_follower_reads_after_the_leaders_latest_change() -> Result {
    let cluster = Cluster::create(TIMING)?;
    cluster.start_all(&[1, 2, 3]).await?;
    let leader = cluster.leader(&[1, 2, 3]).await?;
    cluster.insert(leader, &items(0..1)).await?;
    cluster.converge(&[1, 2, 3], &items(0..1)).await?;
    let follower = (1..=3).find(|id| *id != leader).ok_or("no follower")?;
    let (raft, transport) = (cluster.raft(follower)?, cluster.transport(follower));

    cluster.lag(follower, true);
    cluster.insert(leader, &items(1..2)).await?;
    let waited = time::timeout(LAGGING_READ_TIMEOUT, read_index(&raft, &transport)).await;
    assert!(waited.is_err(), "a lagging follower answered a read index");
    assert_eq!(cluster.names(MAIN, follower), items(0..1));

    cluster.lag(follower, false);
    time::timeout(CAUGHT_UP_READ_TIMEOUT, read_index(&raft, &transport)).await??;
    assert_eq!(cluster.names(MAIN, follower), items(0..2));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_partitioned_leader_cannot_commit_and_rejoins_without_its_stale_write() -> Result {
    let cluster = Cluster::create(TIMING)?;
    cluster.start_all(&[1, 2, 3]).await?;
    let old = cluster.leader(&[1, 2, 3]).await?;
    cluster.insert(old, &items(0..2)).await?;
    cluster.isolate(old, true);
    let command = cluster.changeset(MAIN, old, "INSERT INTO items(name) VALUES('stale')")?;
    let stale = time::timeout(STALE_WRITE_TIMEOUT, propose(&cluster.raft(old)?, command)).await;
    assert!(!matches!(stale, Ok(Ok(_))), "an isolated leader committed");

    let majority: Vec<_> = (1..=3).filter(|id| *id != old).collect();
    let new = cluster.leader(&majority).await?;
    cluster.insert(new, &items(2..4)).await?;
    cluster.isolate(old, false);
    cluster.converge(&[1, 2, 3], &items(0..4)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_group_grows_to_five_through_learners_and_shrinks_again() -> Result {
    let cluster = Cluster::create(TIMING)?;
    cluster.start_all(&[1]).await?;
    cluster.leader(&[1]).await?;
    let first = cluster.raft(1)?;
    cluster.insert(1, &items(0..3)).await?;
    for id in 2..=5 {
        cluster.start(id).await?;
        first
            .add_learner(id, BasicNode::new(format!("member-{id}")), true)
            .await?;
    }
    first
        .change_membership(BTreeSet::from([1, 2, 3, 4, 5]), false)
        .await?;
    cluster.insert(1, &items(3..6)).await?;
    cluster.converge(&[1, 2, 3, 4, 5], &items(0..6)).await?;

    first
        .change_membership(BTreeSet::from([1, 2, 3]), false)
        .await?;
    cluster.stop(4).await?;
    cluster.stop(5).await?;
    // Three voters remain, so losing one more still leaves a majority.
    let leader = cluster.leader(&[1, 2, 3]).await?;
    let survivor = (1..=3).find(|id| *id != leader).ok_or("no follower")?;
    let lost = (1..=3)
        .find(|id| *id != leader && *id != survivor)
        .ok_or("no follower")?;
    cluster.stop(lost).await?;
    cluster.insert(leader, &items(6..7)).await?;
    cluster.converge(&[leader, survivor], &items(0..7)).await
}
