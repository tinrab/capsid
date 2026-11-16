use super::*;

use crate::host::StateLayout;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn spec(name: &str) -> Result<job_group::Spec> {
    Ok(job_group::Spec {
        name: name.into(),
        concurrency: 4.try_into()?,
    })
}

fn job(name: &str) -> Result<Spec> {
    Ok(serde_json::from_value(
        serde_json::json!({"name":name,"kind":"job","image":"local","egress":"none"}),
    )?)
}

fn observations(store: &ControllerStore, terminated: bool) -> Result<Vec<Observation>> {
    store
        .group_memberships()?
        .into_iter()
        .map(|member| {
            let workload = store.workload(&member.workload.to_string())?;
            let run =
                store.job_run(&workload.id.to_string(), workload.job.ok_or("missing run")?)?;
            let instance = store
                .creation(workload.job_replica().ok_or("missing replica")?.run_request)?
                .map(|creation| creation.instance);
            Ok(Observation {
                member,
                run,
                instance,
                terminated,
            })
        })
        .collect()
}

fn submit(store: &mut ControllerStore, group: &Group, count: usize) -> Result {
    for index in 0..count {
        store.submit_group_job(
            &group.id.to_string(),
            RequestId::new(),
            job(&format!("{}-{index}", group.spec.name))?,
        )?;
    }
    Ok(())
}

#[test]
fn test_per_group_limits_and_stale_dispatch_snapshots_preserve_one_owner() -> Result {
    let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
    let mut first = spec("first")?;
    first.concurrency = 2.try_into()?;
    let first = store.create_job_group(RequestId::new(), first)?;
    let mut second = spec("second")?;
    second.concurrency = 3.try_into()?;
    let second = store.create_job_group(RequestId::new(), second)?;
    submit(&mut store, &first, 8)?;
    submit(&mut store, &second, 8)?;
    let snapshot = observations(&store, true)?;
    let now = crate::host::boot_time()?;
    store.reconcile_job_groups(&snapshot, &now)?;
    store.reconcile_job_groups(&snapshot, &now)?;
    assert_eq!(store.inspect_job_group("first")?.occupied, 2);
    assert_eq!(store.inspect_job_group("second")?.occupied, 3);
    for group in [first, second] {
        let members = members(&store.connection, Some(group.id))?;
        for (index, member) in members.iter().enumerate() {
            assert_eq!(
                member.slot.is_some(),
                index < usize::from(group.spec.concurrency.get())
            );
            assert_eq!(
                store.group_launch_admitted(member.workload)?,
                member.slot.is_some()
            );
        }
    }
    Ok(())
}

#[test]
fn test_dispatch_is_bounded_and_round_robin_across_groups() -> Result {
    let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
    for name in ["first", "second"] {
        let mut configuration = spec(name)?;
        configuration.concurrency = 16.try_into()?;
        let group = store.create_job_group(RequestId::new(), configuration)?;
        submit(&mut store, &group, 8)?;
    }
    store.reconcile_job_groups(&observations(&store, true)?, &crate::host::boot_time()?)?;
    assert_eq!(store.inspect_job_group("first")?.occupied, 4);
    assert_eq!(store.inspect_job_group("second")?.occupied, 4);
    Ok(())
}

#[test]
fn test_release_requires_fresh_termination_evidence() -> Result {
    let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
    let group = store.create_job_group(RequestId::new(), spec("batch")?)?;
    submit(&mut store, &group, 6)?;
    let now = crate::host::boot_time()?;
    store.reconcile_job_groups(&observations(&store, true)?, &now)?;
    let stale = observations(&store, true)?;
    let first = &stale[0];
    let mut finished = first.run.clone();
    finished.state = crate::job::State::Finished {
        result: crate::job::Outcome::Failed {
            code: None,
            attempt: None,
            reason: "image acquisition failed before VM creation".into(),
        },
    };
    assert!(store.observe_job(&first.run, &finished)?);
    store.reconcile_job_groups(&stale, &now)?;
    assert!(
        membership(&store.connection, first.member.workload)?
            .ok_or("missing member")?
            .slot
            .is_some()
    );
    store.reconcile_job_groups(&observations(&store, false)?, &now)?;
    assert!(
        membership(&store.connection, first.member.workload)?
            .ok_or("missing member")?
            .slot
            .is_some()
    );
    store.reconcile_job_groups(&observations(&store, true)?, &now)?;
    assert!(
        membership(&store.connection, first.member.workload)?
            .ok_or("missing member")?
            .slot
            .is_none()
    );
    assert_eq!(store.inspect_job_group("batch")?.occupied, 4);
    assert!(
        membership(&store.connection, stale[4].member.workload)?
            .ok_or("missing member")?
            .slot
            .is_some()
    );
    store.reconcile_job_groups(&stale, &now)?;
    assert_eq!(store.inspect_job_group("batch")?.occupied, 4);
    Ok(())
}

#[test]
fn test_queued_cancel_converges_and_old_receipts_cannot_target_a_reused_name() -> Result {
    let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
    let group = store.create_job_group(RequestId::new(), spec("batch")?)?;
    submit(&mut store, &group, 6)?;
    let now = crate::host::boot_time()?;
    store.reconcile_job_groups(&observations(&store, true)?, &now)?;
    assert!(store.remove_job_group("batch", RequestId::new()).is_err());
    let cancel = RequestId::new();
    store.cancel_job_group("batch", cancel)?;
    assert!(
        store
            .submit_group_job("batch", RequestId::new(), job("late")?)
            .is_err()
    );
    for member in store.inspect_job_group("batch")?.members {
        assert!(member.instance.is_none());
        assert!(matches!(
            member.run.state,
            crate::job::State::Finished {
                result: crate::job::Outcome::Cancelled { attempt: None }
            }
        ));
        assert!(!store.group_launch_admitted(member.workload)?);
    }
    store.reconcile_job_groups(&observations(&store, true)?, &now)?;
    assert_eq!(store.job_group("batch")?.state, State::Cancelled);
    let remove = RequestId::new();
    store.remove_job_group("batch", remove)?;
    for member in members(&store.connection, Some(group.id))? {
        let workload = store.remove_workload(&member.workload.to_string(), member.remove)?;
        let replica = workload.job_replica().ok_or("missing replica")?;
        store.observe_replica(
            workload.id,
            replica.id,
            &replica.state,
            crate::workload::State::Removed,
        )?;
        store.finish_workload_removal(workload.id)?;
    }
    store.reconcile_job_groups(&observations(&store, true)?, &now)?;
    let replacement = store.create_job_group(RequestId::new(), spec("batch")?)?;
    assert_ne!(replacement.id, group.id);
    assert_eq!(store.cancel_job_group("batch", cancel)?.id, group.id);
    assert_eq!(store.remove_job_group("batch", remove)?.id, group.id);
    assert_eq!(store.job_group("batch")?, replacement);
    Ok(())
}

#[test]
fn test_replay_and_reopen_keep_membership_and_launch_denied_without_a_slot() -> Result {
    let directory = tempfile::tempdir()?;
    let path = directory.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let create = RequestId::new();
    let group = store.create_job_group(create, spec("batch")?)?;
    assert_eq!(store.create_job_group(create, spec("batch")?)?, group);
    assert!(store.create_job_group(create, spec("different")?).is_err());
    let submit = RequestId::new();
    let workload = store.submit_group_job("batch", submit, job("member")?)?;
    assert_eq!(
        store.submit_group_job("batch", submit, job("member")?)?,
        workload
    );
    assert!(
        store
            .submit_group_job("batch", submit, job("different")?)
            .is_err()
    );
    let launch = workload
        .job_replica()
        .ok_or("missing member replica")?
        .run_request;
    assert!(!workloads::launch_allowed(&store.connection, launch)?);
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    assert_eq!(store.create_job_group(create, spec("batch")?)?, group);
    assert_eq!(
        store.submit_group_job(&group.id.to_string(), submit, job("member")?)?,
        workload
    );
    let membership = membership(&store.connection, workload.id)?.ok_or("missing membership")?;
    assert_eq!(membership.group, group.id);
    assert_eq!(membership.submission, submit);
    assert_eq!(membership.slot, None);
    assert_eq!(store.workloads()?.len(), 1);
    assert!(!workloads::launch_allowed(&store.connection, launch)?);
    Ok(())
}

#[test]
fn test_full_receipt_history_preserves_cancellation_removal_and_original_replays() -> Result {
    let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
    store.create_job_group(RequestId::new(), spec("batch")?)?;
    store.submit_group_job("batch", RequestId::new(), job("member")?)?;
    let now = crate::host::boot_time()?;
    store.reconcile_job_groups(&observations(&store, true)?, &now)?;
    let retired = store.create_job_group(RequestId::new(), spec("retired")?)?;
    store.remove_job_group("retired", RequestId::new())?;
    store.reconcile_job_groups(&[], &now)?;
    assert_eq!(
        store.job_group(&retired.id.to_string())?.state,
        State::Removed
    );
    let tx = store
        .connection
        .transaction_with_behavior(TransactionBehavior::Immediate)?;
    let count: i64 = tx.query_row(
        "SELECT COUNT(*) FROM requests WHERE kind='job_group'",
        [],
        |row| row.get(0),
    )?;
    for _ in count..job_group::MAX_REQUESTS as i64 - 2 {
        receipt(
            &tx,
            RequestId::new(),
            &Request::Remove {
                target: retired.id.to_string(),
                group: retired.id,
            },
        )?;
    }
    tx.commit()?;
    let rejected = RequestId::new();
    assert!(
        store
            .submit_group_job("batch", rejected, job("excess")?)
            .is_err()
    );
    assert!(request(&store.connection, rejected)?.is_none());
    assert!(
        store
            .create_job_group(RequestId::new(), spec("excess")?)
            .is_err()
    );
    assert_eq!(store.workloads()?.len(), 1);
    assert_eq!(store.inspect_job_group("batch")?.occupied, 1);
    let cancel = RequestId::new();
    store.cancel_job_group("batch", cancel)?;
    store.reconcile_job_groups(&observations(&store, true)?, &now)?;
    assert_eq!(store.job_group("batch")?.state, State::Cancelled);
    assert!(store.cancel_job_group("batch", RequestId::new()).is_err());
    let remove = RequestId::new();
    let group = store.remove_job_group("batch", remove)?;
    for member in members(&store.connection, Some(group.id))? {
        let workload = store.remove_workload(&member.workload.to_string(), member.remove)?;
        let replica = workload.job_replica().ok_or("missing replica")?;
        store.observe_replica(
            workload.id,
            replica.id,
            &replica.state,
            crate::workload::State::Removed,
        )?;
        store.finish_workload_removal(workload.id)?;
    }
    store.reconcile_job_groups(&observations(&store, true)?, &now)?;
    assert_eq!(
        store.job_group(&group.id.to_string())?.state,
        State::Removed
    );
    assert_eq!(store.cancel_job_group("batch", cancel)?.id, group.id);
    assert_eq!(store.remove_job_group("batch", remove)?.id, group.id);
    let count: i64 = store.connection.query_row(
        "SELECT COUNT(*) FROM requests WHERE kind='job_group'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(count, job_group::MAX_REQUESTS as i64);
    Ok(())
}

#[test]
fn test_member_reapply_and_removal_receipts_cannot_grow_without_bound() -> Result {
    let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
    let group = store.create_job_group(RequestId::new(), spec("batch")?)?;
    let original = RequestId::new();
    let workload = store.submit_group_job("batch", original, job("member")?)?;
    assert_eq!(store.deploy_workload(original, job("member")?)?, workload);
    let refused = RequestId::new();
    assert!(store.deploy_workload(refused, job("member")?).is_err());
    assert!(workloads::request(&store.connection, refused)?.is_none());
    let first = RequestId::new();
    store.remove_workload(&workload.id.to_string(), first)?;
    for _ in 2..job_group::MAX_MEMBER_REQUESTS {
        store.remove_workload(&workload.id.to_string(), RequestId::new())?;
    }
    assert!(
        store
            .remove_workload(&workload.id.to_string(), RequestId::new())
            .is_err()
    );
    let deleting = store.remove_workload(&workload.id.to_string(), first)?;
    let replica = deleting.job_replica().ok_or("missing replica")?;
    store.observe_replica(
        deleting.id,
        replica.id,
        &replica.state,
        crate::workload::State::Removed,
    )?;
    store.finish_workload_removal(deleting.id)?;
    store.remove_job_group("batch", RequestId::new())?;
    store.reconcile_job_groups(&observations(&store, true)?, &crate::host::boot_time()?)?;
    assert_eq!(
        store.job_group(&group.id.to_string())?.state,
        State::Removed
    );
    let count: i64 = store.connection.query_row(
        "SELECT COUNT(*) FROM requests WHERE kind='workload' AND
            json_extract(record,'$.workload')=?1",
        [workload.id.to_string()],
        |row| row.get(0),
    )?;
    assert_eq!(count, job_group::MAX_MEMBER_REQUESTS as i64);
    Ok(())
}

#[test]
fn test_member_limit_rejects_new_work_atomically_but_keeps_replay_available() -> Result {
    let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
    store.create_job_group(RequestId::new(), spec("batch")?)?;
    let first = RequestId::new();
    let original = store.submit_group_job("batch", first, job("first")?)?;
    for index in 1..job_group::MAX_MEMBERS {
        store.submit_group_job("batch", RequestId::new(), job(&format!("member-{index}"))?)?;
    }
    let excess = RequestId::new();
    assert!(
        store
            .submit_group_job("batch", excess, job("excess")?)
            .is_err()
    );
    assert!(request(&store.connection, excess)?.is_none());
    assert_eq!(store.workloads()?.len(), job_group::MAX_MEMBERS);
    assert_eq!(
        store.inspect_job_group("batch")?.members.len(),
        job_group::MAX_MEMBERS
    );
    assert_eq!(
        store.submit_group_job("batch", first, job("first")?)?,
        original
    );
    assert!(store.list()?.is_empty());
    Ok(())
}

#[test]
fn test_cancelling_a_reserved_member_rejects_delayed_creation() -> Result {
    let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
    store.create_job_group(RequestId::new(), spec("batch")?)?;
    let workload = store.submit_group_job("batch", RequestId::new(), job("member")?)?;
    let now = crate::host::boot_time()?;
    store.reconcile_job_groups(&observations(&store, true)?, &now)?;
    let delayed = observations(&store, true)?;
    assert_eq!(store.inspect_job_group("batch")?.occupied, 1);
    let revision = store.workload_revision(workload.revision)?;
    let run = revision.spec.run(revision.id);
    let launch = workload.job_replica().ok_or("missing replica")?.run_request;
    store.cancel_job_group("batch", RequestId::new())?;
    let resolved = serde_json::from_value(
        serde_json::json!({"name":run.name,"image":"a".repeat(64),"argv":["/bin/true"],"env":{},"resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}}),
    )?;
    assert!(
        store
            .create_run(
                launch,
                crate::domain::NamedCreation {
                    run,
                    manifest: cell_protocol::ContentDigest::read(b"manifest".as_slice())?,
                },
                resolved
            )
            .is_err()
    );
    assert!(store.list()?.is_empty());
    store.reconcile_job_groups(&delayed, &now)?;
    assert_eq!(store.inspect_job_group("batch")?.occupied, 1);
    store.reconcile_job_groups(&observations(&store, true)?, &now)?;
    assert_eq!(
        store.inspect_job_group("batch")?.group.state,
        State::Cancelled
    );
    assert_eq!(store.inspect_job_group("batch")?.occupied, 0);
    Ok(())
}

#[test]
fn test_invalid_and_already_owned_jobs_leave_no_partial_membership_or_receipt() -> Result {
    let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
    let group = store.create_job_group(RequestId::new(), spec("batch")?)?;
    let mut service = job("service")?;
    service.kind = Kind::Service;
    let id = RequestId::new();
    assert!(store.submit_group_job("batch", id, service).is_err());
    assert!(request(&store.connection, id)?.is_none());
    assert!(store.workloads()?.is_empty());
    let original = RequestId::new();
    let workload = store.deploy_workload(original, job("existing")?)?;
    assert!(
        store
            .submit_group_job("batch", id, job("existing")?)
            .is_err()
    );
    assert!(members(&store.connection, Some(group.id))?.is_empty());
    assert!(
        store
            .submit_group_job("batch", original, job("another")?)
            .is_err()
    );
    assert_eq!(store.workloads()?, vec![workload]);
    assert!(members(&store.connection, Some(group.id))?.is_empty());
    Ok(())
}
