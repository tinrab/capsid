//! Reconcile disposable pool members through ordinary local launches and removal.

use std::{io, path::Path};

use super::{ClaimState, Deadline, End, MemberState, State};
use crate::{
    domain::{DesiredState, Instance, ObservedState, RunState},
    host,
    runs::RunError,
    store::ControllerStore,
    supervisor::{Snapshot, SupervisorConfig, VmmState},
    worker::Worker,
};

pub(crate) const DEADLINE_FILE: &str = "pool-lease.json";

pub(crate) fn ready(root: &Path, instance: &Instance) -> io::Result<bool> {
    if instance.desired != DesiredState::Running {
        return Ok(false);
    }
    let status = root
        .join("attempts")
        .join(instance.attempt.to_string())
        .join("status.json");
    let snapshot: Snapshot = match host::read_json(&status) {
        Ok(value) => value,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let VmmState::Running { process } = &snapshot.vmm else {
        return Ok(false);
    };
    Ok(
        snapshot.schema_version == crate::supervisor::SNAPSHOT_VERSION
            && snapshot.attempt == instance.attempt
            && snapshot.host_boot_id == host::boot_id()?
            && host::process_is_live(&snapshot.supervisor)?
            && host::process_is_live(process)?
            && matches!(snapshot.observed, ObservedState::Running { application_ready, .. }
            if application_ready || instance.spec.process.readiness.is_none()),
    )
}

fn arm(root: &Path, claim: &super::Claim, selection: &super::Selection) -> io::Result<()> {
    let directory = root.join("attempts").join(selection.attempt.to_string());
    let config: SupervisorConfig = host::read_json(&directory.join("supervisor.json"))?;
    if config.attempt != selection.attempt || config.instance != selection.instance {
        return Err(io::Error::other(
            "pool deadline owner does not match supervisor",
        ));
    }
    let deadline = Deadline {
        version: super::VERSION,
        lease: claim.id,
        selection: selection.clone(),
    };
    let path = directory.join(DEADLINE_FILE);
    match host::read_json::<Deadline>(&path) {
        Ok(old) if old == deadline => Ok(()),
        Ok(_) => Err(io::Error::other(
            "supervisor already owns another pool lease deadline",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            host::atomic_json(&path, &deadline)
        }
        Err(error) => Err(error),
    }
}

/// Arm a reserved claim before publishing it as usable. Retries preserve its deadline.
pub(crate) fn commit_claim(
    root: &Path,
    store: &mut ControllerStore,
    claim: super::Claim,
) -> Result<super::Claim, RunError> {
    if let ClaimState::Reserved { ref selection } = claim.state {
        let now = host::boot_time()?;
        if selection.deadline.boot_id != now.boot_id || selection.deadline.reached_by(&now) {
            return Ok(store.end_pool_claim(&claim.id.to_string(), End::Expired, None)?);
        }
        let instance = store.get(&selection.instance.to_string())?;
        if instance.attempt != selection.attempt || !ready(root, &instance)? {
            return Ok(store.end_pool_claim(&claim.id.to_string(), End::Exited, None)?);
        }
        if crate::fault::run_blocked(root, "pool_claim_reserved", claim.request.request_id)? {
            return Ok(claim);
        }
        arm(root, &claim, selection)?;
        return Ok(store.activate_pool_claim(claim.request.request_id)?);
    }
    Ok(claim)
}

pub(crate) fn poll(
    root: &Path,
    worker: &Worker,
    store: &mut ControllerStore,
) -> Result<(), RunError> {
    for record in store
        .pools()?
        .into_iter()
        .filter(|record| record.state != State::Removed)
    {
        let mut owned = store.pool_members(record.id)?;
        let mut available = owned
            .iter()
            .filter(|member| matches!(member.state, MemberState::Ready | MemberState::Starting))
            .count();
        let mut total = owned
            .iter()
            .filter(|member| member.state != MemberState::Removed)
            .count();
        for member in owned.iter_mut().rev() {
            let unclaimed = matches!(member.state, MemberState::Ready | MemberState::Starting);
            let retire = record.state == State::Removing
                || (unclaimed
                    && (available > usize::from(record.spec.ready)
                        || total > usize::from(record.spec.max_total)
                        || (record.state == State::Paused
                            && member.state == MemberState::Starting)));
            if unclaimed && retire {
                store.observe_pool_member(member, MemberState::Retiring)?;
                member.state = MemberState::Retiring;
                available = available.saturating_sub(1);
                total = total.saturating_sub(1);
            }
            match member.state {
                MemberState::Starting | MemberState::Ready => {
                    if let Some(creation) = store.creation(member.run_request)? {
                        let instance = creation.instance;
                        if ready(root, &instance)? {
                            if member.state != MemberState::Ready {
                                store.observe_pool_member(member, MemberState::Ready)?;
                            }
                            let current = store.pool(&record.id.to_string())?;
                            if member.state != MemberState::Ready
                                && (current.failures != 0
                                    || current.blocked.is_some()
                                    || current.retry_at.is_some())
                            {
                                let mut next = current.clone();
                                next.failures = 0;
                                next.blocked = None;
                                next.retry_at = None;
                                store.observe_pool(&current, &next)?;
                            }
                            continue;
                        }
                        let now = host::boot_time()?;
                        if member.ready_deadline.is_none() {
                            *member = store.pool_readiness_deadline(
                                member,
                                now.after(record.spec.ready_timeout_ms),
                            )?;
                        }
                        let expired = member.ready_deadline.as_ref().is_some_and(|deadline| {
                            deadline.boot_id != now.boot_id || deadline.reached_by(&now)
                        });
                        if expired
                            || member.state == MemberState::Ready
                            || !matches!(
                                instance.observed,
                                ObservedState::Pending { .. } | ObservedState::Running { .. }
                            )
                        {
                            fail_member(store, &record.id.to_string(), member)?;
                        }
                    } else if let Some(intent) = store.run_intent(member.run_request)? {
                        if !matches!(intent.state, RunState::Pending { .. }) {
                            fail_member(store, &record.id.to_string(), member)?;
                        }
                    } else if record.state == State::Active {
                        store.begin_pool_member(member)?;
                    }
                }
                MemberState::Retiring => {
                    if crate::fault::run_blocked(root, "pool_cleanup", member.run_request)? {
                        continue;
                    }
                    if crate::workload::updates::remove_launch(
                        root,
                        worker,
                        store,
                        member.run_request,
                        member.stop_request,
                        member.remove_request,
                    )? {
                        store.observe_pool_member(member, MemberState::Removed)?;
                    }
                }
                MemberState::Assigned { .. } | MemberState::Removed => {}
            }
        }
        for claim in store.pool_claims(record.id)? {
            let now = host::boot_time()?;
            match claim.state.clone() {
                ClaimState::Waiting { .. } if record.state != State::Active => {
                    store.end_pool_claim(&claim.id.to_string(), End::Unavailable, None)?;
                }
                ClaimState::Waiting { .. } => {
                    let assigned = store.assign_pool_claim(
                        claim.request.request_id,
                        &now,
                        host::unix_millis()?,
                    )?;
                    commit_claim(root, store, assigned)?;
                }
                ClaimState::Reserved { .. } if record.state != State::Active => {
                    store.end_pool_claim(&claim.id.to_string(), End::Unavailable, None)?;
                }
                ClaimState::Reserved { .. } => {
                    commit_claim(root, store, claim)?;
                }
                ClaimState::Active { selection } => {
                    let current = store.get(&selection.instance.to_string())?;
                    let reason = if record.state == State::Removing && record.force {
                        Some(End::Removed)
                    } else if current.attempt != selection.attempt
                        || matches!(current.observed, ObservedState::Unknown { .. })
                    {
                        Some(End::Uncertain)
                    } else if selection.deadline.boot_id != now.boot_id
                        || selection.deadline.reached_by(&now)
                    {
                        Some(End::Expired)
                    } else {
                        matches!(
                            current.observed,
                            ObservedState::Stopped { .. }
                                | ObservedState::Failed { .. }
                                | ObservedState::Removed
                        )
                        .then_some(End::Exited)
                    };
                    if let Some(reason) = reason {
                        store.end_pool_claim(&claim.id.to_string(), reason, None)?;
                    }
                }
                ClaimState::Retiring { .. } => {
                    store.finish_pool_claim_if_removed(claim.request.request_id)?;
                }
                ClaimState::Ended { .. } => {}
            }
        }
        let current = store.pool(&record.id.to_string())?;
        if current.state == State::Removing
            && store
                .pool_members(record.id)?
                .iter()
                .all(|member| member.state == MemberState::Removed)
        {
            let mut next = current.clone();
            next.state = State::Removed;
            next.blocked = None;
            store.observe_pool(&current, &next)?;
        } else if current.state == State::Active {
            store.allocate_pool_member(record.id, &host::boot_time()?)?;
        }
    }
    Ok(())
}

fn fail_member(
    store: &mut ControllerStore,
    target: &str,
    member: &super::Member,
) -> Result<(), RunError> {
    store.observe_pool_member(member, MemberState::Retiring)?;
    let current = store.pool(target)?;
    let mut next = current.clone();
    next.failures = next.failures.saturating_add(1);
    let delay = 1000_u64
        .saturating_mul(1_u64 << next.failures.min(5))
        .min(30_000);
    next.retry_at = Some(host::boot_time()?.after(delay));
    next.blocked = Some(
        if next.failures >= 5 {
            "replenishment stopped after five failures; resume to retry"
        } else {
            "member launch or readiness failed; replenishment backing off"
        }
        .into(),
    );
    store.observe_pool(&current, &next)?;
    Ok(())
}
