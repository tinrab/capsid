use capsid_authority::Authority;
use capsid_core::{len_u64, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    Valid, job,
    project::Limit,
    time::UnixMillis,
    workload::{self, Kind},
};

use crate::{
    controller::{job_groups::*, projects::usage},
    scope::Scope,
    testing::{self, new_instance, valid_name},
};

fn spec(name: &str) -> Result<group::Spec> {
    Ok(group::Spec {
        name: valid_name(name),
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
        .list_group_memberships()?
        .into_iter()
        .map(|member| {
            let workload = store.find_workload(member.workload)?;
            let run =
                store.find_job_run(workload.id.to_string(), workload.job.ok_or("missing run")?)?;
            let instance = store
                .get_creation(workload.job_replica().ok_or("missing replica")?.run_request)?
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
            group.id.to_string(),
            RequestId::new(),
            Valid::create(job(&format!("{}-{index}", group.spec.name))?)?,
            UnixMillis::now(),
        )?;
    }
    Ok(())
}

#[test]
fn test_per_group_limits_and_stale_dispatch_snapshots_preserve_one_owner() -> Result {
    let mut store = testing::store()?;
    let mut first = spec("first")?;
    first.concurrency = 2.try_into()?;
    let first =
        store.create_job_group(RequestId::new(), Valid::create(first)?, UnixMillis::now())?;
    let mut second = spec("second")?;
    second.concurrency = 3.try_into()?;
    let second =
        store.create_job_group(RequestId::new(), Valid::create(second)?, UnixMillis::now())?;
    submit(&mut store, &first, 8)?;
    submit(&mut store, &second, 8)?;
    let snapshot = observations(&store, true)?;
    let now = UnixMillis::now();
    store.reconcile_job_groups(&snapshot, now)?;
    store.reconcile_job_groups(&snapshot, now)?;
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
    let mut store = testing::store()?;
    for name in ["first", "second"] {
        let mut configuration = spec(name)?;
        configuration.concurrency = 16.try_into()?;
        let group = store.create_job_group(
            RequestId::new(),
            Valid::create(configuration)?,
            UnixMillis::now(),
        )?;
        submit(&mut store, &group, 8)?;
    }
    store.reconcile_job_groups(&observations(&store, true)?, UnixMillis::now())?;
    assert_eq!(store.inspect_job_group("first")?.occupied, 4);
    assert_eq!(store.inspect_job_group("second")?.occupied, 4);
    Ok(())
}

#[test]
fn test_release_requires_fresh_termination_evidence() -> Result {
    let mut store = testing::store()?;
    let group = store.create_job_group(
        RequestId::new(),
        Valid::create(spec("batch")?)?,
        UnixMillis::now(),
    )?;
    submit(&mut store, &group, 6)?;
    let now = UnixMillis::now();
    store.reconcile_job_groups(&observations(&store, true)?, now)?;
    let stale = observations(&store, true)?;
    let first = &stale[0];
    let mut finished = first.run.clone();
    finished.state = job::State::Finished {
        result: job::Outcome::Failed {
            category: None,
            attempt: None,
            reason: "image acquisition failed before VM creation".into(),
        },
    };
    assert!(store.observe_job(&first.run, &finished, UnixMillis::now())?);
    store.reconcile_job_groups(&stale, now)?;
    assert!(
        membership(&store.connection, first.member.workload)?
            .ok_or("missing member")?
            .slot
            .is_some()
    );
    store.reconcile_job_groups(&observations(&store, false)?, now)?;
    assert!(
        membership(&store.connection, first.member.workload)?
            .ok_or("missing member")?
            .slot
            .is_some()
    );
    store.reconcile_job_groups(&observations(&store, true)?, now)?;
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
    store.reconcile_job_groups(&stale, now)?;
    assert_eq!(store.inspect_job_group("batch")?.occupied, 4);
    Ok(())
}

#[test]
fn test_queued_cancel_converges_and_old_receipts_cannot_target_a_reused_name() -> Result {
    let mut store = testing::store()?;
    let group = store.create_job_group(
        RequestId::new(),
        Valid::create(spec("batch")?)?,
        UnixMillis::now(),
    )?;
    submit(&mut store, &group, 6)?;
    let now = UnixMillis::now();
    store.reconcile_job_groups(&observations(&store, true)?, now)?;
    assert!(
        store
            .remove_job_group("batch", RequestId::new(), UnixMillis::now())
            .is_err()
    );
    let cancel = RequestId::new();
    store.cancel_job_group("batch", cancel, UnixMillis::now())?;
    assert!(
        store
            .submit_group_job(
                "batch",
                RequestId::new(),
                Valid::create(job("late")?)?,
                UnixMillis::now()
            )
            .is_err()
    );
    for member in store.inspect_job_group("batch")?.members {
        assert!(member.instance.is_none());
        assert!(matches!(
            member.run.state,
            job::State::Finished {
                result: job::Outcome::Cancelled { attempt: None }
            }
        ));
        assert!(!store.group_launch_admitted(member.workload)?);
    }
    store.reconcile_job_groups(&observations(&store, true)?, now)?;
    assert_eq!(store.find_job_group("batch")?.state, State::Cancelled);
    let remove = RequestId::new();
    store.remove_job_group("batch", remove, UnixMillis::now())?;
    for member in members(&store.connection, Some(group.id))? {
        let workload = store.remove_workload(
            member.workload.to_string(),
            member.remove,
            false,
            UnixMillis::now(),
        )?;
        let replica = workload.job_replica().ok_or("missing replica")?;
        store.observe_replica(
            workload.id,
            replica.id,
            &replica.state,
            workload::State::Removed,
            UnixMillis::now(),
        )?;
        store.finish_workload_removal(workload.id, UnixMillis::now())?;
    }
    store.reconcile_job_groups(&observations(&store, true)?, now)?;
    let replacement = store.create_job_group(
        RequestId::new(),
        Valid::create(spec("batch")?)?,
        UnixMillis::now(),
    )?;
    assert_ne!(replacement.id, group.id);
    assert_eq!(
        store
            .cancel_job_group("batch", cancel, UnixMillis::now())?
            .id,
        group.id
    );
    assert_eq!(
        store
            .remove_job_group("batch", remove, UnixMillis::now())?
            .id,
        group.id
    );
    assert_eq!(store.find_job_group("batch")?, replacement);
    Ok(())
}

#[test]
fn test_replay_and_reopen_keep_membership_and_launch_denied_without_a_slot() -> Result {
    let directory = tempfile::tempdir()?;
    let path = StateRoot::new(directory.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let create = RequestId::new();
    let group =
        store.create_job_group(create, Valid::create(spec("batch")?)?, UnixMillis::now())?;
    assert_eq!(
        store.create_job_group(create, Valid::create(spec("batch")?)?, UnixMillis::now())?,
        group
    );
    assert!(
        store
            .create_job_group(
                create,
                Valid::create(spec("different")?)?,
                UnixMillis::now()
            )
            .is_err()
    );
    let submit = RequestId::new();
    let workload = store.submit_group_job(
        "batch",
        submit,
        Valid::create(job("member")?)?,
        UnixMillis::now(),
    )?;
    assert_eq!(
        store.submit_group_job(
            "batch",
            submit,
            Valid::create(job("member")?)?,
            UnixMillis::now()
        )?,
        workload
    );
    assert!(
        store
            .submit_group_job(
                "batch",
                submit,
                Valid::create(job("different")?)?,
                UnixMillis::now()
            )
            .is_err()
    );
    let launch = workload
        .job_replica()
        .ok_or("missing member replica")?
        .run_request;
    assert!(!workloads::launch_allowed(&store.connection, launch)?);
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store.create_job_group(create, Valid::create(spec("batch")?)?, UnixMillis::now())?,
        group
    );
    assert_eq!(
        store.submit_group_job(
            group.id.to_string(),
            submit,
            Valid::create(job("member")?)?,
            UnixMillis::now()
        )?,
        workload
    );
    let membership = membership(&store.connection, workload.id)?.ok_or("missing membership")?;
    assert_eq!(membership.group, group.id);
    assert_eq!(membership.submission, submit);
    assert_eq!(membership.slot, None);
    assert_eq!(store.list_workloads()?.len(), 1);
    assert!(!workloads::launch_allowed(&store.connection, launch)?);
    Ok(())
}

#[test]
fn test_full_receipt_history_preserves_cancellation_removal_and_original_replays() -> Result {
    let mut store = testing::store()?;
    store.create_job_group(
        RequestId::new(),
        Valid::create(spec("batch")?)?,
        UnixMillis::now(),
    )?;
    store.submit_group_job(
        "batch",
        RequestId::new(),
        Valid::create(job("member")?)?,
        UnixMillis::now(),
    )?;
    let now = UnixMillis::now();
    store.reconcile_job_groups(&observations(&store, true)?, now)?;
    let retired = store.create_job_group(
        RequestId::new(),
        Valid::create(spec("retired")?)?,
        UnixMillis::now(),
    )?;
    store.remove_job_group("retired", RequestId::new(), UnixMillis::now())?;
    store.reconcile_job_groups(&[], now)?;
    assert_eq!(store.find_job_group(retired.id)?.state, State::Removed);
    let tx = store.connection.write()?;
    let count = receipts::count(&tx, RequestKind::JobGroup, Scope::All, UnixMillis::now())?;
    for _ in count..group::MAX_REQUESTS - 2 {
        insert_receipt(
            &tx,
            Scope::All,
            RequestId::new(),
            &Request::Remove {
                target: retired.id.to_string(),
                group: retired.id,
            },
            UnixMillis::now(),
        )?;
    }
    tx.commit()?;
    let rejected = RequestId::new();
    assert!(
        store
            .submit_group_job(
                "batch",
                rejected,
                Valid::create(job("excess")?)?,
                UnixMillis::now()
            )
            .is_err()
    );
    assert!(
        receipts::get::<Request>(
            &store.connection,
            Scope::All,
            RequestKind::JobGroup,
            rejected
        )?
        .is_none()
    );
    assert!(
        store
            .create_job_group(
                RequestId::new(),
                Valid::create(spec("excess")?)?,
                UnixMillis::now()
            )
            .is_err()
    );
    assert_eq!(store.list_workloads()?.len(), 1);
    assert_eq!(store.inspect_job_group("batch")?.occupied, 1);
    let cancel = RequestId::new();
    store.cancel_job_group("batch", cancel, UnixMillis::now())?;
    store.reconcile_job_groups(&observations(&store, true)?, now)?;
    assert_eq!(store.find_job_group("batch")?.state, State::Cancelled);
    assert!(
        store
            .cancel_job_group("batch", RequestId::new(), UnixMillis::now())
            .is_err()
    );
    let remove = RequestId::new();
    let group = store.remove_job_group("batch", remove, UnixMillis::now())?;
    for member in members(&store.connection, Some(group.id))? {
        let workload = store.remove_workload(
            member.workload.to_string(),
            member.remove,
            false,
            UnixMillis::now(),
        )?;
        let replica = workload.job_replica().ok_or("missing replica")?;
        store.observe_replica(
            workload.id,
            replica.id,
            &replica.state,
            workload::State::Removed,
            UnixMillis::now(),
        )?;
        store.finish_workload_removal(workload.id, UnixMillis::now())?;
    }
    store.reconcile_job_groups(&observations(&store, true)?, now)?;
    assert_eq!(store.find_job_group(group.id)?.state, State::Removed);
    assert_eq!(
        store
            .cancel_job_group("batch", cancel, UnixMillis::now())?
            .id,
        group.id
    );
    assert_eq!(
        store
            .remove_job_group("batch", remove, UnixMillis::now())?
            .id,
        group.id
    );
    assert_eq!(
        receipts::count(
            &store.connection,
            RequestKind::JobGroup,
            Scope::All,
            UnixMillis::now()
        )?,
        group::MAX_REQUESTS
    );
    Ok(())
}

#[test]
fn test_member_reapply_and_removal_receipts_cannot_grow_without_bound() -> Result {
    let mut store = testing::store()?;
    let group = store.create_job_group(
        RequestId::new(),
        Valid::create(spec("batch")?)?,
        UnixMillis::now(),
    )?;
    let original = RequestId::new();
    let workload = store.submit_group_job(
        "batch",
        original,
        Valid::create(job("member")?)?,
        UnixMillis::now(),
    )?;
    assert_eq!(
        store.deploy_workload(original, Valid::create(job("member")?)?, UnixMillis::now())?,
        workload
    );
    let refused = RequestId::new();
    assert!(
        store
            .deploy_workload(refused, Valid::create(job("member")?)?, UnixMillis::now())
            .is_err()
    );
    assert!(
        receipts::get::<workloads::Request>(
            &store.connection,
            Scope::All,
            RequestKind::Workload,
            refused
        )?
        .is_none()
    );
    let first = RequestId::new();
    store.remove_workload(workload.id.to_string(), first, false, UnixMillis::now())?;
    for _ in 2..group::MAX_MEMBER_REQUESTS {
        store.remove_workload(
            workload.id.to_string(),
            RequestId::new(),
            false,
            UnixMillis::now(),
        )?;
    }
    assert!(
        store
            .remove_workload(
                workload.id.to_string(),
                RequestId::new(),
                false,
                UnixMillis::now()
            )
            .is_err()
    );
    let deleting =
        store.remove_workload(workload.id.to_string(), first, false, UnixMillis::now())?;
    let replica = deleting.job_replica().ok_or("missing replica")?;
    store.observe_replica(
        deleting.id,
        replica.id,
        &replica.state,
        workload::State::Removed,
        UnixMillis::now(),
    )?;
    store.finish_workload_removal(deleting.id, UnixMillis::now())?;
    store.remove_job_group("batch", RequestId::new(), UnixMillis::now())?;
    store.reconcile_job_groups(&observations(&store, true)?, UnixMillis::now())?;
    assert_eq!(store.find_job_group(group.id)?.state, State::Removed);
    assert_eq!(
        records::count(
            &store.connection,
            COUNT_MEMBER_RECEIPTS,
            params![
                RequestKind::Workload,
                workload.id,
                receipts::horizon(UnixMillis::now())
            ]
        )?,
        group::MAX_MEMBER_REQUESTS
    );
    Ok(())
}

#[test]
fn test_member_limit_rejects_new_work_atomically_but_keeps_replay_available() -> Result {
    let mut store = testing::store()?;
    store.create_job_group(
        RequestId::new(),
        Valid::create(spec("batch")?)?,
        UnixMillis::now(),
    )?;
    let first = RequestId::new();
    let original = store.submit_group_job(
        "batch",
        first,
        Valid::create(job("first")?)?,
        UnixMillis::now(),
    )?;
    for index in 1..group::MAX_UNFINISHED {
        store.submit_group_job(
            "batch",
            RequestId::new(),
            Valid::create(job(&format!("member-{index}"))?)?,
            UnixMillis::now(),
        )?;
    }
    let excess = RequestId::new();
    assert!(
        store
            .submit_group_job(
                "batch",
                excess,
                Valid::create(job("excess")?)?,
                UnixMillis::now()
            )
            .is_err()
    );
    assert!(
        receipts::get::<Request>(&store.connection, Scope::All, RequestKind::JobGroup, excess)?
            .is_none()
    );
    assert_eq!(
        len_u64(store.list_workloads()?.len()),
        group::MAX_UNFINISHED
    );
    assert_eq!(
        len_u64(store.inspect_job_group("batch")?.members.len()),
        group::MAX_UNFINISHED
    );
    assert_eq!(
        store.submit_group_job(
            "batch",
            first,
            Valid::create(job("first")?)?,
            UnixMillis::now()
        )?,
        original
    );
    assert_eq!(store.list_instances()?, []);
    Ok(())
}

#[test]
fn test_finished_members_leave_room_and_no_member_counts_as_a_workload() -> Result {
    let mut store = testing::store()?;
    let group = store.create_job_group(
        RequestId::new(),
        Valid::create(spec("batch")?)?,
        UnixMillis::now(),
    )?;
    submit(&mut store, &group, usize::try_from(group::MAX_UNFINISHED)?)?;
    let spec = Valid::create(job("more")?)?;
    let more = |store: &mut ControllerStore| {
        store.submit_group_job("batch", RequestId::new(), spec.clone(), UnixMillis::now())
    };
    let full = more(&mut store).err().ok_or("the group took another job")?;
    assert!(full.to_string().contains("unfinished jobs"), "{full}");

    let member = &store.list_group_memberships()?[0];
    let workload = store.find_workload(member.workload)?;
    let mut run = store.find_job_run(workload.id, workload.job.ok_or("missing run")?)?;
    run.state = job::State::Finished {
        result: job::Outcome::Cancelled { attempt: None },
    };
    let tx = store.connection.write()?;
    jobs::update_run(&tx, &run, UnixMillis::now())?;
    tx.commit()?;
    more(&mut store)?;

    let used = usage::count(&store.connection, Scope::All, Limit::Workloads)?;
    assert_eq!(used, 0);
    Ok(())
}

#[test]
fn test_cancelling_a_reserved_member_rejects_delayed_creation() -> Result {
    let mut store = testing::store()?;
    store.create_job_group(
        RequestId::new(),
        Valid::create(spec("batch")?)?,
        UnixMillis::now(),
    )?;
    let workload = store.submit_group_job(
        "batch",
        RequestId::new(),
        Valid::create(job("member")?)?,
        UnixMillis::now(),
    )?;
    let now = UnixMillis::now();
    store.reconcile_job_groups(&observations(&store, true)?, now)?;
    let delayed = observations(&store, true)?;
    assert_eq!(store.inspect_job_group("batch")?.occupied, 1);
    let revision = store.find_workload_revision(workload.revision)?;
    let run = revision.spec.run(revision.id);
    let launch = workload.job_replica().ok_or("missing replica")?.run_request;
    store.cancel_job_group("batch", RequestId::new(), UnixMillis::now())?;
    let resolved = testing::small_spec(run.name.as_str());
    assert!(
        store
            .create_instance(
                new_instance(launch, resolved).run(capsid_model::NamedCreation {
                    run,
                    manifest: capsid_protocol::ContentDigest::read(b"manifest".as_slice())?,
                })
            )
            .is_err()
    );
    assert_eq!(store.list_instances()?, []);
    store.reconcile_job_groups(&delayed, now)?;
    assert_eq!(store.inspect_job_group("batch")?.occupied, 1);
    store.reconcile_job_groups(&observations(&store, true)?, now)?;
    assert_eq!(
        store.inspect_job_group("batch")?.group.state,
        State::Cancelled
    );
    assert_eq!(store.inspect_job_group("batch")?.occupied, 0);
    Ok(())
}

#[test]
fn test_invalid_and_already_owned_jobs_leave_no_partial_membership_or_receipt() -> Result {
    let mut store = testing::store()?;
    let group = store.create_job_group(
        RequestId::new(),
        Valid::create(spec("batch")?)?,
        UnixMillis::now(),
    )?;
    let mut service = job("service")?;
    service.template.kind = Kind::Service;
    let id = RequestId::new();
    assert!(
        store
            .submit_group_job("batch", id, Valid::create(service)?, UnixMillis::now())
            .is_err()
    );
    assert!(
        receipts::get::<Request>(&store.connection, Scope::All, RequestKind::JobGroup, id)?
            .is_none()
    );
    assert_eq!(store.list_workloads()?, []);
    let original = RequestId::new();
    let workload = store.deploy_workload(
        original,
        Valid::create(job("existing")?)?,
        UnixMillis::now(),
    )?;
    assert!(
        store
            .submit_group_job(
                "batch",
                id,
                Valid::create(job("existing")?)?,
                UnixMillis::now()
            )
            .is_err()
    );
    assert!(members(&store.connection, Some(group.id))?.is_empty());
    assert!(
        store
            .submit_group_job(
                "batch",
                original,
                Valid::create(job("another")?)?,
                UnixMillis::now()
            )
            .is_err()
    );
    assert_eq!(store.list_workloads()?, vec![workload]);
    assert!(members(&store.connection, Some(group.id))?.is_empty());
    Ok(())
}
