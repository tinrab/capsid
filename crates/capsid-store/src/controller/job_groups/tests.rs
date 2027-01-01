use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    Valid, job,
    time::UnixMillis,
    workload::{self},
};

use crate::{
    controller::job_groups::*,
    testing::{self, valid_name},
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
        let members = members(&store.connection, group.id)?;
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
    for member in members(&store.connection, group.id)? {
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
