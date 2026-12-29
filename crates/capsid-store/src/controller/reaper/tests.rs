use capsid_core::testing::Result;
use capsid_database::records;
use capsid_model::ProjectId;

use super::*;
use crate::testing;

const START: u64 = 1_000_000;

fn at(ms: u64) -> UnixMillis {
    UnixMillis::from_ms(START + ms)
}

#[test]
fn test_a_live_workload_keeps_its_newest_revisions_and_any_still_named() -> Result {
    let mut store = testing::store()?;
    let tx = store.connection.write()?;
    tx.execute(
        "INSERT INTO workloads (id, project, name, state, revision, record)
        VALUES ('w', ?1, 'api', 'running', 'rev-20', '{\"pinned\":\"rev-01\"}')",
        [ProjectId::DEFAULT],
    )?;
    for number in 1..=20 {
        let id = format!("rev-{number:02}");
        tx.execute(
            "INSERT INTO workload_revisions (id, workload, number, record) VALUES (?1, 'w', ?2, '{}')",
            params![id, number],
        )?;
    }
    tx.execute(
        "INSERT INTO workload_launches (request, workload, revision) VALUES ('l', 'w', 'rev-02')",
        [],
    )?;
    tx.execute(
        "INSERT INTO job_runs (id, workload, state, record)
        VALUES ('j', 'w', 'running', '{\"revision\":\"rev-03\"}')",
        [],
    )?;
    tx.commit()?;
    store.reap_removed(at(0))?;
    let kept: Vec<String> = records::values(
        &store.connection,
        "SELECT id FROM workload_revisions ORDER BY number",
        [],
    )?;
    let expected: Vec<String> = [1, 2, 3]
        .into_iter()
        .chain(5..=20)
        .map(|number| format!("rev-{number:02}"))
        .collect();
    assert_eq!(kept, expected);
    Ok(())
}
